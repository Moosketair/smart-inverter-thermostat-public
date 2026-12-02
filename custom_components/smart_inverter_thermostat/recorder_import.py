"""Read-only Recorder adapter: bounded pages, uncertain historical identity."""

import asyncio
import json
import logging
from dataclasses import replace
from datetime import datetime, timedelta

from homeassistant.util import dt as dt_util

from .const import CONF_POWER, SOURCE_FIELDS
from .ha_adapter import sample_source
from .history import digest, historical, utc
from .history_store import MAX_BATCH, StorageError, failure_category
from .import_coverage import (
    CHECKPOINT_VERSION,
    RECEIPTS,
    CoverageLimit,
    acknowledge_batch,
    classified_intervals,
    convert_legacy,
    coverage_marker,
    encode_source_checkpoint,
    mark_interval,
    next_interval,
    validate_coverage,
)
from .observation import Availability, Freshness, Quality, SourceIdentity

EPSILON = timedelta(microseconds=1)
MAX_WINDOWS = 4096
_LOGGER = logging.getLogger(__name__)


class RecorderImport:
    def __init__(self, runtime):
        self.runtime = runtime
        self.hass = runtime.hass
        self.task = None
        self.cancelled = False
        self._running = False
        self.status = {
            "state": "idle",
            "pages": 0,
            "rows_seen": 0,
            "rows_examined": 0,
            "coverage": "state_changes_only_attribute_only_reports_not_available",
            "identity": "historical_name_unverified",
        }

    @property
    def running(self):
        return self._running or self.pending

    @property
    def pending(self):
        return not self._running and self.task is not None and not self.task.done()

    def start(self, days: int = 7):
        if type(days) is not int or not 1 <= days <= 365:
            raise ValueError("invalid_import_days")
        if self.running:
            raise ValueError("import_already_running")
        self.cancelled = False
        self.task = self.hass.async_create_background_task(
            self.run(days), "SIT bounded Recorder import"
        )

    def cancel(self):
        # Cooperative: an executor query/transaction must finish before close.
        self.cancelled = True

    async def wait(self):
        if self.task:
            await self.task

    async def query(self, entity_id, start, end):
        from homeassistant.components.recorder import get_instance, history

        if "recorder" not in self.hass.config.components:
            self.status["state"] = "recorder_absent"
            return None
        instance = get_instance(self.hass)
        return await instance.async_add_executor_job(
            lambda: history.state_changes_during_period(
                self.hass,
                start - EPSILON,
                end + EPSILON,
                entity_id=entity_id,
                no_attributes=False,
                limit=MAX_BATCH + 1,
                include_start_time_state=False,
            ).get(entity_id, [])
        )

    async def run(self, days):
        if type(days) is not int or not 1 <= days <= 365:
            raise ValueError("invalid_import_days")
        # Also protect direct callers, not only the UI's start()/task check.
        if self._running:
            raise ValueError("import_already_running")
        self._running = True
        try:
            await self._run(days)
        finally:
            self._running = False

    def _meter_blocked(self, field):
        if (
            field == CONF_POWER
            and field in self.runtime.coordinator.current_meter_conflicts()
        ):
            self.status["state"] = "meter_ownership_conflict"
            return True
        return False

    async def _run(self, days):
        r = self.runtime
        self.status.pop("failure", None)
        self.status.update(
            requested_days=days,
            window_ready=False,
            resuming=False,
            rows_examined=0,
        )
        if r.closed or r.status["state"] != "ok":
            self._failure("storage_unavailable", "entry_gate", None, None)
            return
        self.status.update(state="running", pages=0, rows_seen=0)
        end = dt_util.utcnow()
        requested_end = end
        requested_begin = end - timedelta(days=days)
        begin = end - timedelta(days=min(days, r.store.retention_days))
        # Capture names once. Never reinterpret their past as a current UUID era.
        sources = {k: v for k, v in r.coordinator.sources.items() if k in SOURCE_FIELDS}
        ages = dict(r.coordinator.max_ages)
        stage, field = "run_checkpoint", None
        try:
            # A completed request is re-read on the next explicit request:
            # Recorder can expose old rows late. This is bounded revalidation,
            # not a claim that a high-water cursor proves complete coverage.
            async with r.lock:
                r.require_writable()
                saved_run = await r.read_metadata("import_run")
                run = json.loads(saved_run) if saved_run else None
                signature = digest(sources)
                resuming = bool(
                    run
                    and not run["complete"]
                    and run["days"] == days
                    and run["sources"] == signature
                )
                if resuming:
                    begin = datetime.fromisoformat(run["start"])
                    end = datetime.fromisoformat(run["end"])
                    if "checkpoint_version" not in run:
                        run["checkpoint_version"] = CHECKPOINT_VERSION
                        run["legacy_coverage"] = True
                        await r.transaction([], ("import_run", json.dumps(run)))
                else:
                    run = {
                        "checkpoint_version": CHECKPOINT_VERSION,
                        "start": utc(begin),
                        "end": utc(end),
                        "days": days,
                        "complete": False,
                        "sources": signature,
                        "generation": digest([r.session, r.next_occurrence()]),
                        "requested_start": utc(requested_begin),
                        "requested_end": utc(requested_end),
                    }
                    await r.transaction([], ("import_run", json.dumps(run)))
            self.status.update(
                window_ready=True,
                resuming=resuming,
                requested_bounds_known=(
                    "requested_start" in run and "requested_end" in run
                ),
                requested_start=run.get("requested_start", run["start"]),
                requested_end=run.get("requested_end", run["end"]),
                latest_request_start=utc(requested_begin),
                latest_request_end=utc(requested_end),
                effective_start=utc(begin),
                effective_end=utc(end),
                traversed={
                    field: {"start": utc(begin), "end": utc(begin)} for field in sources
                },
                queried={
                    field: {"start": utc(begin), "end": utc(begin)} for field in sources
                },
                remaining={
                    field: {"start": utc(begin), "end": utc(end)} for field in sources
                },
                expired_unqueried={},
                expired_uncommitted={},
                expired_committed={},
                expired_unknown={},
                intervals={},
                retention_cutoff=utc(
                    requested_end - timedelta(days=r.store.retention_days)
                ),
                observation_survival="not_guaranteed_retention_and_capacity_evictions",
                capacity_evictions=r.status.get("capacity_evictions", 0),
                reasons=["attribute_only_changes_not_available"],
            )
            if begin > requested_begin:
                self.status["reasons"].append("retention_window")
            if end < requested_end:
                self.status["reasons"].append(
                    "resumed_fixed_window_recent_tail_not_scanned"
                )
            for field, entity_id in sources.items():
                if self._meter_blocked(field):
                    return
                if "." not in entity_id:
                    self.status["state"] = "source_unresolved"
                    self.status["reasons"].append("source_name_unavailable")
                    return
                key = "import:" + field
                stage = "source_checkpoint"
                async with r.lock:
                    r.require_writable()
                    saved = await r.read_metadata(key)
                marker = coverage_marker(run, digest(entity_id))
                if run.get("legacy_coverage"):
                    # An interrupted old run may have queried a source without
                    # ever committing its marker. Absence is not negative proof.
                    marker = convert_legacy(marker, {"cursor": run["start"]})
                if saved:
                    previous = json.loads(saved)
                    if (
                        previous["name"] == digest(entity_id)
                        and previous.get("start") == run["start"]
                        and previous.get("end") == run["end"]
                        and previous.get("generation") == run["generation"]
                    ):
                        if previous.get("checkpoint_version") == CHECKPOINT_VERSION:
                            validate_coverage(previous)
                            marker = previous
                        else:
                            marker = convert_legacy(marker, previous)
                            self.status["reasons"].append("legacy_coverage_requery")
                # Persist the explicitly qualified partition before any work.
                async with r.lock:
                    await r.transaction([], (key, encode_source_checkpoint(marker)))
                cutoff = utc(dt_util.utcnow() - timedelta(days=r.store.retention_days))
                revalidate = (
                    marker["cursor"] < run["end"]
                    and cutoff < run["end"]
                    and next_interval(marker, cutoff) is None
                )
                if revalidate:
                    self.status["reasons"].append("revalidate_retained_suffix")
                scan_start = run["start"]
                previous_end = None
                previous_absences = {}
                while True:
                    stage = "source_checkpoint"
                    # One explicit clock reference for this page's admissible
                    # bounds. A tiny expired prefix cannot cancel the suffix.
                    cutoff = utc(
                        dt_util.utcnow() - timedelta(days=r.store.retention_days)
                    )
                    self._coverage_status(field, marker, cutoff)
                    page = next_interval(
                        marker, max(cutoff, scan_start), include_committed=revalidate
                    )
                    if page is None:
                        if marker["cursor"] < min(run["end"], cutoff):
                            marker = {
                                **marker,
                                "expired_until": min(run["end"], cutoff),
                            }
                            async with r.lock:
                                await r.transaction(
                                    [], (key, encode_source_checkpoint(marker))
                                )
                        break
                    cursor, until = page
                    if self.cancelled or r.closed:
                        self.status["state"] = "cancelled"
                        return
                    if self.status["pages"] >= MAX_WINDOWS:
                        self.status["state"] = "paused_budget"
                        self.status["reasons"].append("query_budget")
                        return
                    while True:
                        if self.cancelled or r.closed:
                            self.status["state"] = "cancelled"
                            return
                        if self.status["pages"] >= MAX_WINDOWS:
                            self.status["state"] = "paused_budget"
                            self.status["reasons"].append("query_budget")
                            return
                        # Reserve representability before interrogating a page.
                        mark_interval(marker, utc(cursor), utc(until), "queried")
                        stage = "recorder_query"
                        if self._meter_blocked(field):
                            return
                        states = await self.query(entity_id, cursor, until)
                        if states is None:
                            self.status["reasons"].append(self.status["state"])
                            return
                        self.status["pages"] += 1
                        self.status["rows_examined"] += len(states)
                        if len(states) <= MAX_BATCH:
                            break
                        if until - cursor <= EPSILON:
                            self.status["state"] = "paused_dense_timestamp"
                            self.status["reasons"].append("dense_timestamp")
                            return
                        until = cursor + (until - cursor) / 2
                    # Do not forget a conflict seen on return if it clears
                    # while the query evidence is being persisted.
                    blocked_on_return = self._meter_blocked(field)
                    records = []
                    stage = "queried_checkpoint"
                    queried_marker = mark_interval(
                        marker, utc(cursor), utc(until), "queried"
                    )
                    async with r.lock:
                        await r.transaction(
                            [], (key, encode_source_checkpoint(queried_marker))
                        )
                        # The store may have removed receipts atomically with
                        # retention. Use its committed view at the next batch.
                        if RECEIPTS in queried_marker:
                            queried_marker = json.loads(await r.read_metadata(key))
                    marker = queried_marker
                    self._coverage_status(field, marker, cutoff)
                    if self.cancelled or r.closed:
                        self.status["state"] = "cancelled"
                        return
                    # Keep the durable query evidence even when its attribution
                    # cannot be accepted, regardless of how many rows returned.
                    if blocked_on_return or self._meter_blocked(field):
                        return
                    timestamp_occurrences = {}
                    redundant = set()
                    if cursor != previous_end:
                        previous_absences.clear()
                    stage = "normalize_page"
                    for state in states:
                        if not cursor <= state.last_updated < until:
                            continue
                        # LazyState.last_reported falls back to last_updated.
                        # Mark that provenance explicitly; never call it physical.
                        from homeassistant.components.recorder.models.state import (
                            LazyState,
                        )

                        known_report = (
                            not isinstance(state, LazyState)
                            or state._last_reported_ts is not None
                        )
                        samples = sample_source(
                            None if state.state == "" else state,
                            field,
                            SourceIdentity.NOT_CHECKED,
                            dt_util.utcnow(),
                            ages[field],
                            state.last_reported,
                        )
                        for role, sample in samples.items():
                            # Validity at a historical change is distinct from
                            # freshness now. Missing report dates remain unknown.
                            if not known_report or state.state == "":
                                sample = replace(
                                    sample,
                                    reported_at=None,
                                    freshness=Freshness.UNKNOWN,
                                )
                            if (
                                sample.value is not None
                                and sample.metadata_valid
                                and sample.availability == Availability.AVAILABLE
                                and (
                                    sample.numeric_valid is True
                                    or isinstance(sample.value, str)
                                )
                            ):
                                sample = replace(sample, quality=Quality.VALID)
                            ordinal_key = (role, state.last_updated)
                            ordinal = timestamp_occurrences.get(ordinal_key, 0)
                            timestamp_occurrences[ordinal_key] = ordinal + 1
                            # Recorder supplies a climate State for every returned
                            # change. Its timestamp is not a report of a missing
                            # attribute. Start fresh after any skipped interval.
                            repeated_absence = False
                            if sample.attribute_status:
                                evidence = (
                                    sample.attribute_status,
                                    sample.quality,
                                    sample.availability,
                                    sample.unit,
                                    sample.restored,
                                    sample.assumed_state,
                                    sample.metadata_valid,
                                    sample.numeric_valid,
                                    sample.freshness,
                                    known_report,
                                )
                                prior = previous_absences.get(role)
                                previous_absences[role] = (state.last_updated, evidence)
                                repeated_absence = (
                                    prior
                                    and prior[0] < state.last_updated
                                    and prior[1] == evidence
                                )
                            else:
                                previous_absences.pop(role, None)
                            record = historical(
                                sample,
                                source=digest(["recorder_name", entity_id]),
                                entity_key=digest(entity_id),
                                role="desired_temperature"
                                if role == "reference"
                                else role,
                                zone=digest(r.coordinator.topology.zone.id),
                                group=digest(r.coordinator.topology.group.id),
                                origin="recorder",
                                recorded_at=state.last_updated,
                                report_known=known_report,
                                collected_at=dt_util.utcnow(),
                                acquisition_order=r.next_order(),
                                occurrence_id=digest(
                                    [
                                        "recorder_order",
                                        entity_id,
                                        role,
                                        utc(state.last_updated),
                                        ordinal,
                                    ]
                                ),
                            )
                            # A climate state produces up to six observations.
                            records.append(record)
                            if repeated_absence:
                                redundant.add(record.observation_id)
                    for offset in range(0, len(records), MAX_BATCH):
                        stage = "write_batch"
                        if self.cancelled or r.closed:
                            self.status["state"] = "cancelled"
                            return
                        async with r.lock:
                            if self.cancelled or r.closed:
                                self.status["state"] = "cancelled"
                                return
                            if self._meter_blocked(field):
                                return
                            batch = records[offset : offset + MAX_BATCH]
                            repeats = redundant.intersection(
                                row.observation_id for row in batch
                            )
                            acknowledged = acknowledge_batch(marker, batch)
                            stats = await r.transaction(
                                batch,
                                (key, encode_source_checkpoint(acknowledged)),
                                **({"redundant_absences": repeats} if repeats else {}),
                            )
                            marker = acknowledged
                            r.status.update(stats)
                            r.status["last_write"] = utc(dt_util.utcnow())
                        await asyncio.sleep(0)
                    # Checkpoint only after all page chunks commit. Replaying a
                    # partially committed page is safe through deterministic IDs.
                    stage = "commit_checkpoint"
                    previous_end = until
                    committed_marker = mark_interval(
                        marker, utc(cursor), utc(until), "committed"
                    )
                    # A previous expiry view is not a permanent loss: a wider
                    # retention may allow the missing prefix to be queried.
                    committed_marker.pop("expired_until", None)
                    async with r.lock:
                        if self.cancelled or r.closed:
                            self.status["state"] = "cancelled"
                            return
                        # Waiting for the lock or writing a batch may have
                        # changed ownership. Recheck at checkpoint submission.
                        if self._meter_blocked(field):
                            return
                        await r.transaction(
                            [], (key, encode_source_checkpoint(committed_marker))
                        )
                    marker = committed_marker
                    scan_start = utc(until)
                    self.status.update(
                        rows_seen=self.status["rows_seen"] + len(states),
                        cursor=marker["cursor"],
                    )
                    await asyncio.sleep(0)
            async with r.lock:
                if self.cancelled or r.closed:
                    self.status["state"] = "cancelled"
                    return
                complete = True
                cutoff = utc(dt_util.utcnow() - timedelta(days=r.store.retention_days))
                for field, entity_id in sources.items():
                    stage = "verify_checkpoint"
                    saved = await r.read_metadata("import:" + field)
                    marker = json.loads(saved) if saved else {}
                    if (
                        marker.get("generation") != run["generation"]
                        or marker.get("name") != digest(entity_id)
                        or marker.get("start") != run["start"]
                        or marker.get("end") != run["end"]
                        or marker.get("checkpoint_version") != CHECKPOINT_VERSION
                    ):
                        raise StorageError("incomplete_import_checkpoint")
                    validate_coverage(marker)
                    self._coverage_status(field, marker, cutoff)
                    complete &= marker["cursor"] == run["end"]
                if self.cancelled or r.closed:
                    self.status["state"] = "cancelled"
                    return
                run["complete"] = complete
                stage, field = "finish_run", None
                await r.transaction([], ("import_run", json.dumps(run)))
            self.status["state"] = (
                "completed_partial"
                if complete
                else "expired_unqueried"
                if self.status["expired_unqueried"]
                else "expired_unknown"
                if self.status["expired_unknown"]
                else "expired_uncommitted"
            )
        except CoverageLimit as error:
            self.status["state"] = "paused_coverage_limit"
            self.status["reasons"].append(str(error))
        except Exception as error:
            if r.closed:
                self.status["state"] = "cancelled"
                return
            state = (
                "recorder_error"
                if stage == "recorder_query"
                else "storage_unavailable"
                if r.status["state"] != "ok"
                else "error"
            )
            self._failure(state, stage, field, error)

    def _failure(self, state, stage, field, error):
        storage = self.runtime.status
        if error is None or (
            isinstance(error, StorageError) and str(error) == "storage_unavailable"
        ):
            category = storage.get("failure_category", "storage_gate_closed")
        else:
            category = failure_category(error)
        failure = {
            "stage": stage,
            "source_field": field if field in SOURCE_FIELDS else None,
            "storage_state": storage["state"],
            "category": category,
        }
        self.status.update(state=state, failure=failure)
        reasons = self.status.setdefault("reasons", [])
        if state not in reasons:
            reasons.append(state)
        _LOGGER.warning("Recorder import stopped: %s", failure)

    def _coverage_status(self, field, marker, cutoff):
        """Publish exact partitions; prefix views never imply suffix coverage."""
        self.status["capacity_evictions"] = self.runtime.status.get(
            "capacity_evictions", 0
        )
        self.status["retention_cutoff"] = cutoff
        self.status["traversed"][field] = {
            "start": marker["start"],
            "end": marker["cursor"],
        }
        self.status["queried"][field] = {
            "start": marker["start"],
            "end": marker["queried_until"],
        }
        self.status["remaining"][field] = {
            "start": marker["cursor"],
            "end": marker["end"],
        }
        intervals = classified_intervals(marker, cutoff)
        self.status["intervals"][field] = intervals
        if any(state == "unknown" for _, _, state in marker["intervals"]):
            reason = "legacy_coverage_unknown"
            if reason not in self.status["reasons"]:
                self.status["reasons"].append(reason)
        for state in (
            "expired_unqueried",
            "expired_uncommitted",
            "expired_committed",
            "expired_unknown",
        ):
            selected = [
                {"start": left, "end": right}
                for left, right, kind in intervals
                if kind == state
            ]
            self.status[state].pop(field, None)
            if selected:
                self.status[state][field] = selected
