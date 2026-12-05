"""Bounded, event-driven observation of HA's existing state machine."""

import logging
from collections import Counter, OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP, EVENT_STATE_REPORTED
from homeassistant.core import Event, HomeAssistant, callback
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.event import (
    async_track_entity_registry_updated_event,
    async_track_point_in_utc_time,
    async_track_state_change_event,
    async_track_state_report_event,
    async_track_time_interval,
)
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator
from homeassistant.util import dt as dt_util

from .airflow import AIRFLOW_ROLES, OPTION_ROLES
from .const import (
    CONF_CLIMATE,
    CONF_POWER,
    CONF_REFERENCE,
    CONF_ROOM,
    CONF_SOURCE_MAX_AGES,
    DOMAIN,
)
from .delivery_guard import DeliveryGuard
from .event_budget import (
    MAX_CACHE_BYTES,
    MAX_EVENT_BYTES,
    MAX_EVENT_NODES,
    REJECTION_REASONS,
    admission_rejection,
    delivery_entity_id,
    delivery_key,
    exact_write,
    receipt_bytes,
)
from .ha_adapter import (
    ROLE_FIELDS,
    capabilities,
    delivery_attributes,
    discovered_airflow,
    is_restored,
    measurement_unit,
    resolve_sources,
    role_value,
    sample_source,
    source_identity,
    stable_sources,
)
from .heaters import CONF_HEATERS, HEATER_FIELDS, heater_bindings
from .meter_ownership import meter_conflicts
from .models import OutdoorGroup, Split, ThermalSource, ThermalZone, Topology
from .observation import Sample, SourceIdentity, source_max_ages

_LOGGER = logging.getLogger(__name__)
HISTORY_EVENT_LIMIT = 2048
HEATER_EVENT_LIMIT = 128

type SITConfigEntry = ConfigEntry[ObservationCoordinator]


@dataclass(frozen=True, slots=True)
class RelevantReport:
    """One runtime HA proof and the value it actually described."""

    at: datetime
    signature: tuple
    unit: str | None
    kind: str
    state_updated: datetime


class ObservationCoordinator(DataUpdateCoordinator[dict[str, Sample]]):
    """Keep only the latest view; never request device refresh or actuation."""

    def __init__(self, hass: HomeAssistant, entry: SITConfigEntry) -> None:
        """Initialize a fixed-size observation, with stable topology IDs."""
        super().__init__(hass, _LOGGER, config_entry=entry, name=DOMAIN)
        self.entry = entry
        # Pin UUIDs already available for legacy name-based configurations too.
        # These references never change during this runtime, unlike entity_ids.
        self.heaters = heater_bindings(entry.options)
        self.role_fields = {
            **ROLE_FIELDS,
            **dict.fromkeys(AIRFLOW_ROLES, CONF_CLIMATE),
            **{key: key for key in self.heaters},
        }
        self.airflow_seen: set[str] = set()
        self._airflow_last_current: tuple | None = None
        self._source_references = {
            **stable_sources(hass, entry.data),
            **{key: binding.reference for key, binding in self.heaters.items()},
        }
        self.sources = resolve_sources(hass, self._source_references)
        self.meter_references = {
            key: self._source_references[key]
            for key in self.sources
            if key == CONF_POWER or HEATER_FIELDS.get(key) == "heater_power"
        }
        self.conflicted_meters = set()
        self._bound_sources = dict(self.sources)
        self._subscriptions: list[Callable[[], None]] = []
        self._unsub_stop: Callable[[], None] | None = None
        self._state_subscriptions: list[Callable[[], None]] = []
        self._active = False
        self.subscription_error = False
        self.max_ages = source_max_ages(entry.data, entry.options)
        self.max_ages.update(
            {key: binding.age for key, binding in self.heaters.items()}
        )
        self.policy_since: dict[str, datetime] = {}
        self._configuration = self._reload_settings(entry)
        self._instance_title = entry.title
        self._reports: dict[str, RelevantReport] = {}
        self._future_view_exclusions: dict[str, datetime] = {}
        self.last_reports: dict[str, RelevantReport] = {}
        self.last_values: dict[str, tuple] = {}
        self._age_deadline: datetime | None = None
        self._unsub_age: Callable[[], None] | None = None
        self.capabilities: dict[str, Any] = {}
        self.history = None
        self._identities: dict[str, SourceIdentity] = {}
        self._identity_epochs = {}
        self._binding_report_floors: dict[str, datetime] = {}
        self._binding_witnesses: dict[str, tuple[int, datetime, datetime] | None] = {}
        self._history_events = OrderedDict()
        self._event_rejections = dict.fromkeys(REJECTION_REASONS, 0)
        self._event_rejections_by_field = {}
        self.source_deliveries = Counter()
        self.runtime_reports = {}
        self._heater_events = OrderedDict()
        self._history_cache_bytes = 0
        self.delivery_guard = DeliveryGuard(
            [
                {key: self._source_references[key] for key in self.sources},
                self.sources,
                *(
                    [{key: b.heater_id for key, b in self.heaters.items()}]
                    if self.heaters
                    else []
                ),
            ]
        )
        self._binding_generations = {}
        prefix = entry.entry_id
        split_id, group_id, zone_id = (
            f"{prefix}_{kind}" for kind in ("split", "group", "zone")
        )
        self.topology = Topology(
            Split(split_id, self.sources[CONF_CLIMATE], group_id, zone_id),
            OutdoorGroup(group_id, (split_id,), self.sources.get(CONF_POWER)),
            ThermalZone(zone_id, (split_id,), self.sources[CONF_ROOM]),
            tuple(
                ThermalSource(identifier, (heater["zone_id"],), heater["type"])
                for identifier, heater in entry.options.get(CONF_HEATERS, {}).items()
            ),
        )
        if any(source.zone_ids != (zone_id,) for source in self.topology.sources):
            raise ValueError("invalid_heater_zone")

    def field_for_role(self, role: str) -> str:
        return self.role_fields[role]

    def report_evidence(self, role: str, sample: Sample) -> str:
        """Only describe the applicable proof, never a former value's proof."""
        proof = self._reports.get(role)
        return proof.kind if proof and proof.at == sample.reported_at else "none"

    def meter_owner(self, field):
        return (
            self.entry.entry_id,
            self.heaters[field].heater_id if field in self.heaters else None,
        )

    def current_meter_conflicts(self):
        return meter_conflicts(
            self.hass,
            {
                field: (self.meter_owner(field), reference)
                for field, reference in self.meter_references.items()
            },
        )

    @staticmethod
    def _reload_settings(entry):
        return (
            dict(entry.data),
            {
                key: value
                for key, value in entry.options.items()
                if key not in (CONF_SOURCE_MAX_AGES, CONF_HEATERS)
            },
            tuple(
                (
                    identifier,
                    heater["name"],
                    heater["type"],
                    heater["zone_id"],
                    {
                        role: observation[0]
                        for role, observation in heater["observations"].items()
                    },
                )
                for identifier, heater in entry.options.get(CONF_HEATERS, {}).items()
            ),
        )

    async def async_entry_updated(self, hass, entry) -> None:
        """Change labels and policy in place; source and storage retain reload."""
        if self._configuration != self._reload_settings(entry):
            hass.config_entries.async_schedule_reload(entry.entry_id)
            return
        if not self.active:
            return
        if self._instance_title != entry.title:
            self._instance_title = entry.title
            registry = dr.async_get(hass)
            device = registry.async_get_device_by_identifier(
                (DOMAIN, entry.entry_id), entry.entry_id
            )
            if device is not None:
                # Change the integration's default only, not name_by_user or IDs.
                registry.async_update_device(device.id, name=entry.title)
        ages = source_max_ages(entry.data, entry.options)
        ages.update(
            {
                key: binding.age
                for key, binding in heater_bindings(entry.options).items()
            }
        )
        changed = {field for field, age in ages.items() if age != self.max_ages[field]}
        if changed:
            now = dt_util.utcnow()
            self.max_ages = ages
            self.policy_since.update(dict.fromkeys(changed, now))
            self.async_snapshot(now, policy_fields=changed)

    @callback
    def async_start(self) -> None:
        """Subscribe only to configured sources; start passive age checking."""
        if self._active:
            return
        self._active = True
        self._bind_states()
        self._subscriptions.append(
            async_track_time_interval(
                self.hass,
                self.async_snapshot,
                timedelta(seconds=60),
                name=DOMAIN,
                cancel_on_shutdown=True,
            )
        )
        self._unsub_stop = self.hass.bus.async_listen_once(
            EVENT_HOMEASSISTANT_STOP, self._stopping
        )
        self.async_snapshot()

    @callback
    def _bind_states(self, sources: dict[str, str] | None = None) -> None:
        """Acquire transactionally; record each cancellation immediately."""
        entities = tuple(set((sources or self.sources).values()))
        pending: list[Callable[[], None]] = []
        try:
            pending.append(
                async_track_state_change_event(self.hass, entities, self._state_changed)
            )
            pending.append(
                async_track_state_report_event(self.hass, entities, self._state_changed)
            )
            pending.append(
                async_track_entity_registry_updated_event(
                    self.hass, entities, self._registry_changed
                )
            )
        except Exception:
            while pending:
                pending.pop()()
            raise
        while self._state_subscriptions:
            self._state_subscriptions.pop()()
        self._state_subscriptions = pending

    @callback
    def _registry_changed(self, event: Event) -> None:
        """Rebind on rename; missing/deleted entities remain explicit."""
        if self._active:
            self.async_snapshot()

    @callback
    def _resolve_and_bind(self) -> None:
        """Resolve independently; retained listeners never authorize a read."""
        self.sources = resolve_sources(self.hass, self._source_references)
        if self.sources != self._bound_sources:
            try:
                self._bind_states(self.sources)
            except Exception:
                if not self.subscription_error:
                    _LOGGER.exception("Cannot replace observation subscriptions")
                self.subscription_error = True
                return
            self._bound_sources = dict(self.sources)
            self.topology = replace(
                self.topology,
                split=replace(
                    self.topology.split, climate_entity_id=self.sources[CONF_CLIMATE]
                ),
                group=replace(
                    self.topology.group, power_entity_id=self.sources.get(CONF_POWER)
                ),
                zone=replace(
                    self.topology.zone, room_entity_id=self.sources[CONF_ROOM]
                ),
            )
        self.subscription_error = False

    @property
    def active(self) -> bool:
        """Whether the observer is running (not device availability)."""
        return self._active

    def configured_source_reference(self, field: str, stored: str) -> str:
        """Return the live pin only if this runtime still observes that setting."""
        if self.active and self._configuration[0].get(field) == stored:
            return self._source_references[field]
        return stored

    @property
    def event_cache_statistics(self):
        """Runtime recognition only; admission is independent of persistence."""
        return {
            "retained_events": len(self._history_events),
            "retained_heater_events": len(self._heater_events),
            "accounted_bytes": self._history_cache_bytes,
            "limits": {
                "events": HISTORY_EVENT_LIMIT,
                "heater_events": HEATER_EVENT_LIMIT,
                "accounted_bytes": MAX_CACHE_BYTES,
                "event_bytes": MAX_EVENT_BYTES,
                "event_nodes": MAX_EVENT_NODES,
            },
            "admission_rejections": self.history.status.get(
                "event_cache_rejections", 0
            ),
            "admission_rejections_by_reason": dict(self._event_rejections),
            "admission_rejections_by_role": {
                field: dict(counts)
                for field, counts in self._event_rejections_by_field.items()
            },
            "accounting": "receipt_payload_excludes_index_overhead",
            "capacity_evictions": self.history.status.get("event_cache_evictions", 0),
            "recognized_deliveries": self.history.status.get("event_cache_hits", 0),
            "recognized_events_retired": self.history.status.get(
                "event_cache_recheck_retirements", 0
            ),
            "quarantined_deliveries": self.history.status.get(
                "event_cache_quarantines", 0
            ),
            "blocked_pending_guard": self.history.status.get(
                "blocked_pending_delivery_guard", 0
            ),
            "scope": "runtime_delivery_recognition_not_storage_drops",
        }

    @property
    def health_status(self) -> str:
        """Assess selected sources, not unsupported optional climate attributes."""
        return self.health_status_for(self.data)

    def health_status_for(self, samples: dict[str, Sample]) -> str:
        """Evaluate the same policy for a view computed at a different time."""
        if self.subscription_error or not self.last_update_success:
            return "subscription_error"
        required = {
            "state",
            "room",
            "group_power",
            "outdoor",
            "reference",
        } & samples.keys()
        if any(
            not samples[key].displayable or samples[key].assumed_state is True
            for key in required
        ):
            return "degraded"
        if (
            self.capabilities.get("features_state") != "declared"
            or self.capabilities.get("modes_state") != "declared"
        ):
            return "degraded"
        return "ok"

    @callback
    def _state_changed(self, event: Event) -> None:
        """Current view stays current; history also consumes each event payload."""
        if not self._active:
            return
        now = dt_util.utcnow()
        states = self._read_states(now)
        history = self.history
        guard = self.delivery_guard
        entity_id = delivery_entity_id(event)
        fields = tuple(
            key for key, resolved in self.sources.items() if resolved == entity_id
        )
        if history is not None and guard.state == "restoring":
            # Until the durable quarantine is known, even an unverified row
            # could record a forbidden replay. Don't queue or qualify it.
            guard.reject(event.time_fired)
            self.source_deliveries.update(fields)
            history.status["blocked_pending_delivery_guard"] = (
                history.status.get("blocked_pending_delivery_guard", 0) + 1
            )
            current = self._current_samples(states, now)
            self._ingest_event_snapshot(current)
            self._publish(current, now)
            return
        domain = entity_id.partition(".")[0] if entity_id else ""
        rejection = admission_rejection(
            event, set().union(*(delivery_attributes(key, domain) for key in fields))
        )
        receipt = delivery_key(event) if history else None
        recognized = receipt in self._history_events
        if not recognized:
            self.source_deliveries.update(fields)
        if history is None or history.closed:
            if rejection is not None:
                guard.reject(event.time_fired)
            elif not recognized and not guard.quarantines(event.time_fired):
                self._event_samples(event, states, now)
            self._publish(self._current_samples(states, now), now)
            return
        # Consume a recognized delivery exactly once, before consulting the
        # current binding or clock. Even an initially unprocessable delivery
        # must not gain evidence on replay. The cache is runtime-local/bounded.
        if recognized:
            history.status["event_cache_hits"] = (
                history.status.get("event_cache_hits", 0) + 1
            )
            if rejection is not None:
                occurrence = self._history_events.pop(receipt)
                self._heater_events.pop(receipt, None)
                self._history_cache_bytes -= receipt_bytes(receipt, occurrence)
                history.status["event_cache_recheck_retirements"] = (
                    history.status.get("event_cache_recheck_retirements", 0) + 1
                )
                guard.reject(event.time_fired)
            history.status["event_cache_accounted_bytes"] = self._history_cache_bytes
            current = self._current_samples(states, now)
            self._ingest_event_snapshot(current)
            self._publish(current, now)
            return
        if rejection is None and not guard.quarantines(event.time_fired):
            from .history import digest, direct_times_valid

            occurrence = digest([history.session, history.next_occurrence()])
            # Read the exclusion before this delivery can evict another.
            airflow_preexcluded = guard.excludes(CONF_CLIMATE, event.time_fired)
            size = receipt_bytes(receipt, occurrence)
            heater_event = any(key in self.heaters for key in fields)
            # Make room among *previous* deliveries. Retirement cannot exclude
            # the incoming occurrence merely because it needs a cache slot.
            while self._history_events and (
                len(self._history_events) >= HISTORY_EVENT_LIMIT
                or self._history_cache_bytes + size > MAX_CACHE_BYTES
                or (heater_event and len(self._heater_events) >= HEATER_EVENT_LIMIT)
            ):
                if self._heater_events and (
                    not heater_event or len(self._heater_events) >= HEATER_EVENT_LIMIT
                ):
                    retired, _ = self._heater_events.popitem(last=False)
                    retired_occurrence = self._history_events.pop(retired)
                else:
                    retired, retired_occurrence = self._history_events.popitem(
                        last=False
                    )
                    self._heater_events.pop(retired, None)
                self._history_cache_bytes -= receipt_bytes(retired, retired_occurrence)
                history.status["event_cache_evictions"] = (
                    history.status.get("event_cache_evictions", 0) + 1
                )
                self.delivery_guard.retire()
            self._history_events[receipt] = occurrence
            self._history_cache_bytes += size
            if heater_event:
                self._heater_events[receipt] = None
        else:
            if rejection is not None:
                self._event_rejections[rejection] += 1
                for field in fields or ("unscoped",):
                    counts = self._event_rejections_by_field.setdefault(field, {})
                    counts[rejection] = counts.get(rejection, 0) + 1
                history.status["event_cache_rejections"] = (
                    history.status.get("event_cache_rejections", 0) + 1
                )
                guard.reject(event.time_fired)
            else:
                history.status["event_cache_quarantines"] = (
                    history.status.get("event_cache_quarantines", 0) + 1
                )
            current = self._current_samples(states, now)
            self._ingest_event_snapshot(current)
            self._publish(current, now)
            return
        event_samples, boundary_writes = self._event_samples(
            event, states, now, airflow_preexcluded
        )
        current = self._current_samples(states, now)
        self.history.status["event_cache_accounted_bytes"] = self._history_cache_bytes
        state = event.data.get("new_state")
        old = event.data.get("old_state")
        unchanged = event.event_type == EVENT_STATE_REPORTED or exact_write(old, state)
        if not fields:
            self.delivery_guard.remember("unscoped", event.time_fired)
        for key in fields:
            self.delivery_guard.remember(key, event.time_fired)
            identity = self._identities[key]
            if identity not in (
                SourceIdentity.REGISTRY_VERIFIED,
                SourceIdentity.ENTITY_ID_ONLY,
            ):
                continue
            epoch = self._identity_epochs[key]
            boundary_write = key in boundary_writes
            samples = event_samples.get(key, {})
            if not samples:
                continue
            verified_delivery = (
                state is not None
                and states[key] is state
                and (boundary_write or event.time_fired > epoch[1])
                and self.history.status["state"] == "ok"
                and self.delivery_guard.allows(key, event.time_fired)
            )
            for role, sample in samples.items():
                report = sample.reported_at
                effective = report or (
                    state.last_updated
                    if state is not None and role in AIRFLOW_ROLES
                    else event.time_fired
                )
                policy_since = self.policy_since.get(key)
                prior_policy = policy_since is not None and effective <= policy_since
                if prior_policy and report is not None:
                    # An unrecognized late payload must not acquire the new policy.
                    sample = sample.with_report(report, 0)
                boundary_proof = (
                    boundary_write
                    and verified_delivery
                    and not prior_policy
                    and identity == SourceIdentity.REGISTRY_VERIFIED
                    and report == effective == epoch[1]
                )
                if not boundary_proof and not (
                    verified_delivery
                    and direct_times_valid(effective, report, now, epoch[1])
                    and report > self._binding_report_floors[key]
                    and not prior_policy
                    and effective <= event.time_fired <= now
                ):
                    sample = replace(sample, source_identity=SourceIdentity.NOT_CHECKED)
                self.history.ingest(
                    {role: sample},
                    "direct",
                    event_at=effective,
                    occurrence_id=occurrence,
                    unchanged_report=unchanged,
                    boundary_proof=boundary_proof,
                    producer_verified=(
                        key in self.heaters
                        and state is not None
                        and states[key] is state
                        and identity == SourceIdentity.REGISTRY_VERIFIED
                    )
                    or (
                        role in AIRFLOW_ROLES
                        and verified_delivery
                        and identity == SourceIdentity.REGISTRY_VERIFIED
                    ),
                )
        self._ingest_event_snapshot(current)
        self._publish(current, now)

    def _ingest_event_snapshot(self, data):
        # The state machine can already contain a later write. Its cached
        # setting must not create a second transition at the earlier callback.
        self.history.ingest(
            {
                role: sample
                for role, sample in data.items()
                if role not in AIRFLOW_ROLES
            },
            "snapshot",
        )

    @staticmethod
    def _signature(state, sample, role):
        """Relevant normalized value and metadata only, never a heartbeat."""
        return (
            sample.value,
            measurement_unit(state) if state and role not in AIRFLOW_ROLES else None,
            sample.numeric_valid,
            sample.metadata_valid,
            sample.assumed_state,
            sample.attribute_status,
            sample.setting_support,
        )

    def _heater_delivery_belongs(self, field, state, current, fired, report, now):
        """Attribution is a prerequisite, not a weaker quality classification."""
        floor = self._binding_report_floors[field]
        if state is None or state is not current or fired <= floor:
            return False
        if report is not None and report <= floor:
            return False
        guard = self.delivery_guard
        if guard.excludes(field, fired):
            return False
        if not self.history or guard.state == "ready":
            return True
        if guard.state == "restoring":
            return False
        # Durable coverage is unknown. Only a State changed since binding
        # witnesses a new producer delivery; it still cannot certify the time.
        return floor < state.last_updated <= now

    @staticmethod
    def _state_witness(state):
        # HA allocates a new last_updated object for each new native State.
        # Keep that date alive, not the State or its graph, for address reuse.
        return (id(state), state.last_updated, state.last_reported) if state else None

    def _new_boundary_write(self, field, event, old, state, report):
        """Check the native write against the State observed when binding."""
        predecessor = self._binding_witnesses[field]
        if predecessor is None:
            return False
        state_id, updated, previous_report = predecessor
        if event.event_type == EVENT_STATE_REPORTED:
            advances = (
                id(state) == state_id
                and state.last_updated is updated
                and event.data.get("old_last_reported") is previous_report
                and report is state.last_reported
                and report is not previous_report
            )
        else:
            advances = (
                old is not None
                and id(old) == state_id
                and old.last_updated is updated
                and old.last_reported is previous_report
                and state is not old
                and report is state.last_updated is state.last_reported
                and state.context is event.context
            )
        if advances:
            self._binding_witnesses[field] = self._state_witness(state)
        return advances

    def _event_samples(
        self, event, states, now, airflow_preexcluded=False
    ) -> tuple[dict[str, dict[str, Sample]], set[str]]:
        """Separate relevant HA reports from unrelated writes and quality changes."""
        entity_id = event.data["entity_id"]
        state = event.data.get("new_state")
        old = event.data.get("old_state")
        repeated = event.event_type == EVENT_STATE_REPORTED
        exact = repeated or exact_write(old, state)
        # State.last_reported mutates; the HA event supplies the immutable date.
        report = (
            event.data.get("last_reported")
            if repeated
            else (state.last_updated if state else None)
        )
        result = {}
        boundary_writes = set()
        for field, resolved in self.sources.items():
            identity = self._identities[field]
            if (
                resolved != entity_id
                or field in self.conflicted_meters
                or identity
                not in (
                    SourceIdentity.REGISTRY_VERIFIED,
                    SourceIdentity.ENTITY_ID_ONLY,
                )
            ):
                continue
            if field in self.heaters and not self._heater_delivery_belongs(
                field, state, states[field], event.time_fired, report, now
            ):
                self._count_report(field, "heater_attribution_excluded")
                continue
            age = self.max_ages[field]
            current = state is not None and state is states[field]
            latest = current and report == state.last_reported
            if latest and max(report, event.time_fired) > now:
                self._future_view_exclusions[field] = max(
                    report,
                    event.time_fired,
                    self._future_view_exclusions.get(field, now),
                )
            future_exclusion = self._future_view_exclusions.get(field)
            restored = state is not None and is_restored(state)
            old_restored = old is not None and is_restored(old)
            latest_current = False
            if field == CONF_CLIMATE and latest:
                # The native current write is an additional witness that two
                # distinct State objects at one instant are not the same
                # callback. No graph is retained, nor does it certify a UUID.
                witness = (id(state), report, event.time_fired)
                latest_current = witness != self._airflow_last_current
                self._airflow_last_current = witness
            elif (
                field == CONF_CLIMATE
                and not repeated
                and state is None
                and states[field] is None
                and old is not None
                and self._airflow_last_current is not None
                and id(old) == self._airflow_last_current[0]
                and self._airflow_last_current[2] <= event.time_fired
            ):
                # Removal consumes the previous current-State witness once.
                # Neither the removed object nor its event graph is retained.
                latest_current = True
                self._airflow_last_current = None
            floor = self._binding_report_floors[field]
            boundary_write = (
                field not in self.heaters
                and latest
                and report == floor == self._identity_epochs[field][1]
                and report == event.time_fired <= now
                and self._new_boundary_write(field, event, old, state, report)
            )
            if boundary_write:
                boundary_writes.add(field)
            ambiguous_boundary = not boundary_write and (
                event.time_fired == self._identity_epochs[field][1]
                and (
                    state is not None
                    or self.delivery_guard.excludes(field, event.time_fired)
                )
            )
            if not ambiguous_boundary and latest and report > floor:
                # Once the source advances, do not accept a later clock rollback
                # as a continuation of the opening instant.
                self._binding_witnesses[field] = None
            airflow = field == CONF_CLIMATE and (
                floor < event.time_fired <= now
                and (report is None or floor < report <= event.time_fired)
                and (not airflow_preexcluded or latest_current)
            )
            before = sample_source(old, field, identity, now, age, airflow=airflow)
            after = sample_source(state, field, identity, now, age, airflow=airflow)
            new_roles = set()
            if airflow:
                new_roles = set(discovered_airflow(after)) - self.airflow_seen
                self.airflow_seen.update(discovered_airflow(before))
                self.airflow_seen.update(new_roles)
            result[field] = selected = {}
            for role, sample in after.items():
                optional_setting = role in AIRFLOW_ROLES
                if optional_setting and role not in self.airflow_seen:
                    continue
                previous = before[role]
                signature = self._signature(state, sample, role)
                old_signature = self._signature(old, previous, role)
                proof = self._reports.get(role)
                if (
                    not repeated
                    and proof is not None
                    and old is not None
                    and old.last_updated is proof.state_updated
                    and floor <= event.time_fired <= now
                    and proof.at <= (report or event.time_fired) <= event.time_fired
                ):
                    if state is None or restored or signature != proof.signature:
                        self._reports.pop(role)
                    else:
                        # Follow native State ancestry across an unrelated
                        # write, even before a queued successor's callback.
                        # The proof date is unchanged and a replay does not
                        # move this witness backwards.
                        self._reports[role] = replace(
                            proof, state_updated=state.last_updated
                        )
                if ambiguous_boundary:
                    # A witnessed break can retire runtime evidence, but an
                    # ambiguous boundary must not produce an occurrence (even
                    # a secondary quality transition) in the history.
                    continue
                comparable = previous.value is not None and not old_restored
                last = self.last_values.get(role) if current else None
                has_value = sample.value is not None and not restored
                relevant = has_value and (
                    exact
                    or (
                        comparable
                        and previous.value != sample.value
                        and role_value(old, role) != role_value(state, role)
                    )
                    or (
                        optional_setting
                        and role in OPTION_ROLES
                        and previous.setting_support != sample.setting_support
                        and comparable
                    )
                    # Appearance alone is not proof, even when no previous
                    # State or valid cache was visible to this observer.
                    or (
                        not comparable
                        and (
                            (
                                optional_setting
                                and last is None
                                and not old_restored
                                and previous.availability == "available"
                            )
                            or (
                                last is not None
                                and not old_restored
                                and (
                                    old is None
                                    or role_value(old, role) != role_value(state, role)
                                )
                                and last[2] == signature[1]
                                and last[0] != sample.value
                            )
                        )
                    )
                )
                if relevant and report is not None:
                    selected[role] = sample.with_report(report, age)
                    prior_report = self.last_reports.get(role)
                    if not latest or report is not state.last_reported:
                        decision = "not_current"
                    elif not (
                        boundary_write or floor < report <= event.time_fired <= now
                    ) or (future_exclusion is not None and report <= future_exclusion):
                        decision = "time_excluded"
                    elif (
                        field in self.policy_since
                        and report <= self.policy_since[field]
                    ):
                        decision = "policy_excluded"
                    elif self.delivery_guard.excludes(field, event.time_fired):
                        decision = "guard_excluded"
                    elif prior_report is not None and report < prior_report.at:
                        decision = "out_of_order"
                    else:
                        decision = "applied"
                        proof = RelevantReport(
                            report,
                            signature,
                            sample.unit,
                            "ha_identical_write" if exact else "ha_relevant_change",
                            state.last_updated,
                        )
                        self._reports[role] = self.last_reports[role] = proof
                    self._count_report(role, decision)
                elif not repeated and (
                    role in new_roles
                    or previous.availability != sample.availability
                    or old_restored != restored
                    or old_signature != signature
                ):
                    selected[role] = sample
        return result, boundary_writes

    def _count_report(self, role, decision):
        if role not in self.runtime_reports:
            self.runtime_reports[role] = Counter()
        self.runtime_reports[role][decision] += 1

    @callback
    def _stopping(self, event: Event) -> None:
        """Release all external subscriptions when HA stops."""
        # HA's one-time listener has already removed itself before this call.
        self._unsub_stop = None
        self.async_stop()
        if self.history:
            self.hass.async_create_task(self.history.close())

    @callback
    def async_stop(self) -> None:
        """Idempotently remove subscriptions and timer, including setup failure."""
        self._active = False
        self._cancel_age_timer()
        self._history_events.clear()
        self._heater_events.clear()
        self._history_cache_bytes = 0
        if self.history:
            self.history.stop_accepting()
        while self._state_subscriptions:
            self._state_subscriptions.pop()()
        while self._subscriptions:
            self._subscriptions.pop()()
        if self._unsub_stop is not None:
            self._unsub_stop()
            self._unsub_stop = None

    @callback
    def async_snapshot(
        self, now: datetime | None = None, *, policy_fields: set[str] | None = None
    ) -> None:
        """Sample cached HA states only; never treat this as a new measurement."""
        if not self._active:
            return
        now = now or dt_util.utcnow()
        data = self._current_samples(self._read_states(now), now)
        if self.history:
            self.history.ingest(data, "snapshot", policy_fields=policy_fields)
        self._publish(data, now)

    def _cancel_age_timer(self) -> None:
        if self._unsub_age is not None:
            self._unsub_age()
            self._unsub_age = None
        self._age_deadline = None

    @callback
    def _age_expired(self, scheduled: datetime) -> None:
        self._unsub_age = None
        self._age_deadline = None
        self.async_snapshot(max(scheduled, dt_util.utcnow()))

    def _schedule_age(self, data: dict[str, Sample], now: datetime) -> None:
        """One bounded timer; a rapid report need not postpone an existing wake."""
        deadline = min(
            (
                sample.reported_at
                + timedelta(
                    seconds=self.max_ages[self.field_for_role(role)], microseconds=1
                )
                for role, sample in data.items()
                if sample.usable and sample.reported_at
            ),
            default=None,
        )
        if deadline is None:
            self._cancel_age_timer()
        elif deadline > now and (
            self._age_deadline is None or deadline < self._age_deadline
        ):
            self._cancel_age_timer()
            self._age_deadline = deadline
            self._unsub_age = async_track_point_in_utc_time(
                self.hass, self._age_expired, deadline
            )

    def _publish(self, data: dict[str, Sample], now: datetime) -> None:
        self._schedule_age(data, now)
        self.async_set_updated_data(data)

    @callback
    def _read_states(self, now: datetime):
        """Resolve guarded bindings before reading any source."""
        self._resolve_and_bind()
        self.conflicted_meters = self.current_meter_conflicts()
        identities = {}
        states = {}
        for key, entity_id in self.sources.items():
            identity = source_identity(
                self.hass, self._source_references[key], entity_id
            )
            if (
                identity == SourceIdentity.REGISTRY_VERIFIED
                and self.subscription_error
                and entity_id != self._bound_sources.get(key)
            ):
                identity = SourceIdentity.REBIND_PENDING
            identities[key] = identity
            epoch = self._identity_epochs.get(key)
            signature = (entity_id, identity, key in self.conflicted_meters)
            if epoch is None or epoch[0] != signature:
                if epoch is not None:
                    self.delivery_guard.unscoped()
                    for role, field in self.role_fields.items():
                        if field == key:
                            self._reports.pop(role, None)
                            self.last_reports.pop(role, None)
                            self.last_values.pop(role, None)
                self._identity_epochs[key] = (signature, now)
                self._binding_generations[key] = (
                    self._binding_generations.get(key, 0) + 1
                )
            # Block before reading; name-only observations remain provisional.
            states[key] = (
                self.hass.states.get(entity_id)
                if identity
                in (SourceIdentity.REGISTRY_VERIFIED, SourceIdentity.ENTITY_ID_ONLY)
                and key not in self.conflicted_meters
                else None
            )
            if epoch is None or epoch[0] != signature:
                # Equality requires object-lineage evidence captured before the
                # callback, not equal clocks or today's registry entry alone.
                self._binding_report_floors[key] = (
                    max(now, states[key].last_reported) if states[key] else now
                )
                self._binding_witnesses[key] = self._state_witness(states[key])
                if key == CONF_CLIMATE:
                    self._airflow_last_current = None
        self.capabilities = capabilities(states[CONF_CLIMATE])
        self._identities = identities
        return states

    def _current_samples(self, states, now: datetime) -> dict[str, Sample]:
        """Evaluate cache without converting a cached value into report evidence."""
        data = {}
        for key, state in states.items():
            age = self.max_ages[key]
            restored = state is not None and is_restored(state)
            samples = sample_source(
                state, key, self._identities[key], now, age, airflow=True
            )
            if key == CONF_CLIMATE:
                self.airflow_seen.update(discovered_airflow(samples))
            for role, sample in samples.items():
                known = self._reports.get(role)
                signature = self._signature(state, sample, role)
                if (
                    state is None
                    or restored
                    or sample.value is None
                    or (known is not None and known.signature != signature)
                ):
                    self._reports.pop(role, None)
                elif known is not None and known.state_updated is state.last_updated:
                    # Equality of value and clock is insufficient after an
                    # unwitnessed State replacement. In-order unrelated writes
                    # can advance the lineage without advancing the proof.
                    sample = sample.with_report(known.at, age)
                if sample.value is not None and not restored:
                    self.last_values[role] = (
                        sample.value,
                        sample.unit,
                        signature[1],
                    )
                if key == CONF_REFERENCE:
                    # A missing state still has a known kind while its name is
                    # resolved. Never infer persistence for a sensor source.
                    domain = self.sources[key].partition(".")[0]
                    if domain in ("climate", "input_number", "number"):
                        sample = replace(sample, persistent_setpoint=True)
                data[role] = sample
        return data

    async def _async_update_data(self) -> dict[str, Sample]:
        """Manual refresh is also only a cached-state snapshot."""
        if not self._active:
            return self.data
        now = dt_util.utcnow()
        data = self._current_samples(self._read_states(now), now)
        self._schedule_age(data, now)
        if self.history:
            self.history.ingest(data, "snapshot")
        return data
