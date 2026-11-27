"""Bounded, event-driven observation of HA's existing state machine."""

import logging
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP
from homeassistant.core import Event, HomeAssistant, callback
from homeassistant.helpers.event import (
    async_track_entity_registry_updated_event,
    async_track_state_change_event,
    async_track_state_report_event,
    async_track_time_interval,
)
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator
from homeassistant.util import dt as dt_util

from .const import (
    CONF_CLIMATE,
    CONF_MAX_AGE,
    CONF_POWER,
    CONF_ROOM,
    DEFAULT_MAX_AGE,
    DOMAIN,
)
from .delivery_guard import DeliveryGuard
from .ha_adapter import (
    ROLE_FIELDS,
    capabilities,
    resolve_sources,
    sample_source,
    source_identity,
    stable_sources,
)
from .models import OutdoorGroup, Split, ThermalZone, Topology
from .observation import Sample, SourceIdentity, effective_max_age

_LOGGER = logging.getLogger(__name__)
HISTORY_EVENT_LIMIT = 2048

type SITConfigEntry = ConfigEntry[ObservationCoordinator]


class ObservationCoordinator(DataUpdateCoordinator[dict[str, Sample]]):
    """Keep only the latest view; never request device refresh or actuation."""

    def __init__(self, hass: HomeAssistant, entry: SITConfigEntry) -> None:
        """Initialize a fixed-size observation, with stable topology IDs."""
        super().__init__(hass, _LOGGER, config_entry=entry, name=DOMAIN)
        self.entry = entry
        # Pin UUIDs already available for legacy name-based configurations too.
        # These references never change during this runtime, unlike entity_ids.
        self._source_references = stable_sources(hass, entry.data)
        self.sources = resolve_sources(hass, self._source_references)
        self._bound_sources = dict(self.sources)
        self._subscriptions: list[Callable[[], None]] = []
        self._unsub_stop: Callable[[], None] | None = None
        self._state_subscriptions: list[Callable[[], None]] = []
        self._active = False
        self.subscription_error = False
        self.max_age = effective_max_age(entry.data.get(CONF_MAX_AGE, DEFAULT_MAX_AGE))
        self.capabilities: dict[str, Any] = {}
        self.history = None
        self._identities: dict[str, SourceIdentity] = {}
        self._identity_epochs = {}
        self._history_events = OrderedDict()
        self._history_event_sizes = {}
        self._history_cache_bytes = 0
        self.delivery_guard = DeliveryGuard(
            [
                {key: self._source_references[key] for key in self.sources},
                self.sources,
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
        )

    @staticmethod
    def field_for_role(role: str) -> str:
        return ROLE_FIELDS[role]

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

    @property
    def health_status(self) -> str:
        """Assess selected sources, not unsupported optional climate attributes."""
        if self.subscription_error or not self.last_update_success:
            return "subscription_error"
        required = {
            "state",
            "room",
            "group_power",
            "outdoor",
            "reference",
        } & self.data.keys()
        if any(
            not self.data[key].usable or self.data[key].assumed_state is True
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
        if self.history is None or self.history.closed:
            self.async_snapshot()
            return
        now = dt_util.utcnow()
        current = self._collect(now)
        # Consume a recognized delivery exactly once, before consulting the
        # current binding or clock. Even an initially unprocessable delivery
        # must not gain evidence on replay. The cache is runtime-local/bounded.
        if event in self._history_events:
            from .event_budget import retained_size

            size = retained_size(event)
            if size is None:
                self._history_events.pop(event)
                self._history_cache_bytes -= self._history_event_sizes.pop(event)
                self.delivery_guard.retire()
            self.history.ingest(current, "snapshot")
            self.async_set_updated_data(current)
            return
        from .event_budget import MAX_CACHE_BYTES, retained_size
        from .history import digest, direct_times_valid

        occurrence = digest([self.history.session, self.history.next_occurrence()])
        size = retained_size(event)
        if size is not None:
            self._history_events[event] = occurrence
            self._history_event_sizes[event] = size
            self._history_cache_bytes += size
        else:
            self.history.status["event_cache_rejections"] = (
                self.history.status.get("event_cache_rejections", 0) + 1
            )
            self.delivery_guard.remember("unscoped", event.time_fired)
            self.delivery_guard.retire()
        while (
            len(self._history_events) > HISTORY_EVENT_LIMIT
            or self._history_cache_bytes > MAX_CACHE_BYTES
        ):
            retired, _ = self._history_events.popitem(last=False)
            self._history_cache_bytes -= self._history_event_sizes.pop(retired)
            self.delivery_guard.retire()
        self.history.status["event_cache_accounted_bytes"] = self._history_cache_bytes
        entity_id = event.data["entity_id"]
        state = event.data.get("new_state")
        if entity_id not in self.sources.values():
            self.delivery_guard.remember("unscoped", event.time_fired)
        for key, resolved in self.sources.items():
            if resolved != entity_id:
                continue
            self.delivery_guard.remember(key, event.time_fired)
            identity = self._identities[key]
            if identity not in (
                SourceIdentity.REGISTRY_VERIFIED,
                SourceIdentity.ENTITY_ID_ONLY,
            ):
                continue
            # State.last_reported may mutate after a state_changed event.
            # state_reported carries its immutable date in the event data.
            report = event.data.get("last_reported") or (
                state.last_updated if state else None
            )
            effective = report if state else event.time_fired
            epoch = self._identity_epochs[key]
            if (
                state is None
                or self.hass.states.get(entity_id) is not state
                or not direct_times_valid(effective, report, now, epoch[1])
                or event.time_fired <= epoch[1]
                or not effective <= event.time_fired <= now
                or self.history.status["state"] != "ok"
                or not self.delivery_guard.allows(key, event.time_fired)
            ):
                identity = SourceIdentity.NOT_CHECKED
            samples = sample_source(state, key, identity, now, self.max_age, report)
            self.history.ingest(
                samples,
                "direct",
                event_at=effective,
                occurrence_id=occurrence,
            )
        self.history.ingest(current, "snapshot")
        self.async_set_updated_data(current)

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
        self._history_events.clear()
        self._history_event_sizes.clear()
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
    def async_snapshot(self, now: datetime | None = None) -> None:
        """Sample cached HA states only; never treat this as a new measurement."""
        if not self._active:
            return
        data = self._collect(now)
        if self.history:
            self.history.ingest(data, "snapshot")
        self.async_set_updated_data(data)

    @callback
    def _collect(self, now: datetime | None = None) -> dict[str, Sample]:
        """Read a latest-state view without publishing or renewing source time."""
        self._resolve_and_bind()
        now = now or dt_util.utcnow()
        data = {}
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
            signature = (entity_id, identity)
            if epoch is None or epoch[0] != signature:
                if epoch is not None:
                    self.delivery_guard.unscoped()
                self._identity_epochs[key] = (signature, now)
                self._binding_generations[key] = (
                    self._binding_generations.get(key, 0) + 1
                )
            # Block before reading; name-only observations remain provisional.
            states[key] = (
                self.hass.states.get(entity_id)
                if identity
                in (SourceIdentity.REGISTRY_VERIFIED, SourceIdentity.ENTITY_ID_ONLY)
                else None
            )
        climate = states[CONF_CLIMATE]
        self.capabilities = capabilities(climate)
        self._identities = identities
        for key, state in states.items():
            data.update(sample_source(state, key, identities[key], now, self.max_age))
        return data

    async def _async_update_data(self) -> dict[str, Sample]:
        """Manual refresh is also only a cached-state snapshot."""
        data = self._collect() if self._active else self.data
        if self._active and self.history:
            self.history.ingest(data, "snapshot")
        return data
