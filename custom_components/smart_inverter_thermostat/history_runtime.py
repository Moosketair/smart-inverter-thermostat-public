"""Bounded async ingestion; all SQLite and export work runs off the HA loop."""

import asyncio
import json
import logging
import sqlite3
import uuid
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from functools import partial
from pathlib import Path
from time import monotonic

from homeassistant.core import callback, valid_entity_id
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.util import dt as dt_util

from .airflow import AIRFLOW_ROLES, QUEUE_PER_ROLE
from .heaters import HEATER_FIELDS, HEATER_QUEUE_LIMIT
from .history import (
    BOUNDARY_TIME_BASIS,
    MAX_EXPORT_ROWS,
    digest,
    export_records,
    historical,
    utc,
)
from .history_store import (
    MAX_BATCH,
    ExportSnapshot,
    HistoryStore,
    StorageError,
    failure_category,
)
from .observation import Sample, SourceIdentity

QUEUE_LIMIT = 2048
EXPORT_COPY_SECONDS = 2
_LOGGER = logging.getLogger(__name__)


class HistoryRuntime:
    """One queue/lock per entry, no per-report task or unbounded retry backlog."""

    def __init__(self, coordinator) -> None:
        self.coordinator = coordinator
        self.hass = coordinator.hass
        self.session = uuid.uuid4().hex
        entry = coordinator.entry
        filename = digest(entry.entry_id)
        days = entry.options.get("retention_days", 90)
        if isinstance(days, bool) or not isinstance(days, int) or not 7 <= days <= 365:
            days = 90
        self.store = HistoryStore(
            Path(
                self.hass.config.path(
                    ".storage", "smart_inverter_thermostat", filename + ".sqlite3"
                )
            ),
            retention_days=days,
            owner=filename,
        )
        self.queue = deque()
        self._heater_queued = 0
        self._heater_counts = {}
        self._airflow_counts: dict[str, int] = {}
        self._heater_keys = {
            field: (digest(binding.heater_id), HEATER_FIELDS[field])
            for field, binding in coordinator.heaters.items()
        }
        self._validities: dict[str, float] = {}
        self.lock = asyncio.Lock()
        self.previous: dict[str, Sample] = {}
        self.latest: dict[str, datetime] = {}
        self.status = {
            "state": "opening",
            "queue_drops": 0,
            "late_reports": 0,
            "write_batches": 0,
            "delivery_guard": "restoring",
        }
        self.closed = False
        self.exporting = False
        self.export_session = None
        self._timer = None
        self._flush_task = None
        self.importer = None
        self.pending_gaps = {}
        self._inflight_gaps = []
        self._checkpoint_restored = False
        self._order = 0
        self._order_initialized = False
        self._occurrence = 0
        self._last_maintenance = None

    async def _job(self, function, *args):
        """Do not release a lock while a cancelled executor job still runs."""
        future = self.hass.async_add_executor_job(function, *args)
        cancelled = False
        while True:
            try:
                result = await asyncio.shield(future)
                break
            except asyncio.CancelledError:
                cancelled = True
                if future.cancelled():
                    raise
        if cancelled:
            raise asyncio.CancelledError
        return result

    async def start(self) -> None:
        from datetime import timedelta

        try:
            async with self.lock:
                await self._open()
        except (StorageError, OSError, ValueError, TypeError, KeyError) as error:
            self._storage_failure("open_error", error)
            if isinstance(error, StorageError):
                self.status["error"] = str(error)
        self._timer = async_track_time_interval(
            self.hass,
            self._tick,
            timedelta(seconds=5),
            cancel_on_shutdown=True,
        )

    async def _open(self):
        """Common locked opening/recovery, restore evidence before replacing it."""
        self.status.update(await self._job(self.store.initialize))
        high = int(await self._job(self.store.metadata, "acquisition_high_water") or 0)
        if not self._order_initialized:
            # Acquisition may continue while initial opening is unavailable.
            # Allocate that session's queued order strictly after durable history.
            self.queue = deque(
                replace(record, acquisition_order=record.acquisition_order + high)
                for record in self.queue
            )
            self._order += high
            self._order_initialized = True
        self._order = max(self._order, high)
        if not self._checkpoint_restored:
            saved = await self._job(self.store.metadata, "collection_state")
            previous = json.loads(saved) if saved else None
            self.coordinator.delivery_guard.restore(
                previous, has_history=not self.store.created_on_initialize
            )
            self.status["delivery_guard"] = self.coordinator.delivery_guard.state
            self.status["previous_shutdown_clean"] = (
                previous["clean"] if previous else None
            )
            if previous:
                self.status["queue_drops"] += previous["queue_drops"]
                self.status["previous_last_flush"] = previous["last_flush"]
                for role, field in self.coordinator.role_fields.items():
                    if field in self.coordinator.sources and (
                        role not in AIRFLOW_ROLES
                        or role in self.status.get("raw_by_role", ())
                        or role in self.status.get("airflow_transitions_by_role", ())
                    ):
                        self._gap(
                            role,
                            datetime.fromisoformat(
                                min(
                                    previous["last_flush"],
                                    previous.get("uncommitted_start")
                                    or previous["last_flush"],
                                )
                            ),
                            dt_util.utcnow(),
                            "session_boundary"
                            if previous["clean"]
                            else "collection_interruption",
                            0,
                        )
            self._checkpoint_restored = True
        self.status["state"] = "ok"
        self._take_gaps()
        await self.transaction(
            [], self._checkpoint(False), self._inflight_gaps, draining=True
        )
        self._inflight_gaps = []
        self.status.setdefault("collection_started", utc(dt_util.utcnow()))

    def _take_gaps(self):
        """Detach once; new callbacks accumulate separately during the executor."""
        if not self._inflight_gaps:
            self._inflight_gaps = [
                (digest([self.session, self.next_occurrence(), key]), *gap)
                for key, gap in self.pending_gaps.items()
            ]
            self.pending_gaps = {}

    @callback
    def _tick(self, now) -> None:
        if not self.closed and (self._flush_task is None or self._flush_task.done()):
            self._flush_task = self.hass.async_create_task(self.flush())

    def ingest(
        self,
        samples: dict[str, Sample],
        origin: str,
        *,
        entity_ids=None,
        event_at=None,
        occurrence_id=None,
        policy_fields=None,
        producer_verified=False,
        unchanged_report=False,
        boundary_proof=False,
    ) -> None:
        """Synchronous bounded enqueue, including event payloads before snapshots."""
        if self.closed:
            return
        c = self.coordinator
        for role, sample in samples.items():
            if sample.persistent_setpoint:
                # Presentation axis only: do not change stored evidence,
                # deduplication or eligibility of the report/transition.
                sample = replace(sample, persistent_setpoint=False)
            airflow = role in AIRFLOW_ROLES
            if airflow and role not in c.airflow_seen:
                continue
            source_key = c.field_for_role(role)
            policy_changed = policy_fields is not None and source_key in policy_fields
            policy_since = c.policy_since.get(source_key)
            prior = self.previous.get(role)
            heater = c.heaters.get(role)
            if (
                airflow
                and prior is not None
                and not policy_changed
                and (origin == "snapshot" or unchanged_report)
                # Duplicate value/qualification, not a new setting. For a
                # snapshot, compare before downgrading its report evidence.
                and replace(prior, reported_at=sample.reported_at) == sample
            ):
                continue
            current_producer = (
                (heater or airflow)
                and origin == "snapshot"
                and sample.source_identity == SourceIdentity.REGISTRY_VERIFIED
            )
            if (
                origin == "snapshot"
                and sample.source_identity == SourceIdentity.REGISTRY_VERIFIED
                and not (
                    prior
                    and prior.reported_at == sample.reported_at
                    and prior.source_identity == SourceIdentity.REGISTRY_VERIFIED
                )
            ):
                # A current UUID association cannot certify an older report,
                # even when that report is first seen in a startup snapshot.
                sample = replace(sample, source_identity=SourceIdentity.NOT_CHECKED)
            if prior == sample and origin == "snapshot" and not policy_changed:
                continue
            reference = c._source_references[source_key]
            scoped_source = (
                ["uuid", reference]
                if not valid_entity_id(reference)
                and (
                    sample.source_identity != SourceIdentity.NOT_CHECKED
                    or producer_verified
                    or current_producer
                )
                else ["unverified", self.session, reference]
            )
            if heater:
                scoped_source = [heater.heater_id, scoped_source]
            entity_id = (entity_ids or c.sources).get(source_key, "")
            kind = "report" if origin == "direct" and sample.reported_at else "quality"
            effective = min(
                event_at
                or (
                    sample.observed_at
                    if kind == "quality"
                    else sample.reported_at or sample.observed_at
                ),
                sample.observed_at,
            )
            late = effective < self.latest.get(role, effective)
            record = historical(
                sample,
                source=digest(scoped_source),
                entity_key=digest(entity_id),
                role=HEATER_FIELDS.get(
                    role, "desired_temperature" if role == "reference" else role
                ),
                zone=digest(c.topology.zone.id),
                group=None if heater else digest(c.topology.group.id),
                heater_id=digest(heater.heater_id) if heater else None,
                origin=origin,
                kind=kind,
                late=late,
                event_at=event_at,
                binding_id=digest(
                    [
                        self.session,
                        source_key,
                        c._binding_generations.get(source_key, 0),
                    ]
                ),
                binding_started_at=c._identity_epochs[source_key][1],
                occurrence_id=occurrence_id,
                cache_key=digest(
                    [
                        reference
                        if not valid_entity_id(reference)
                        else [reference, self.session],
                        role,
                        *([heater.heater_id] if heater else []),
                        sample.reported_at.isoformat() if sample.reported_at else None,
                        sample.value,
                        sample.unit,
                        sample.quality.value,
                        sample.availability.value,
                        sample.freshness.value,
                        sample.assumed_state,
                        sample.numeric_valid,
                        sample.metadata_valid,
                        *([sample.attribute_status] if sample.attribute_status else []),
                        *([sample.setting_support] if airflow else []),
                        "cached_or_verified"
                        if sample.source_identity
                        in (
                            SourceIdentity.NOT_CHECKED,
                            SourceIdentity.REGISTRY_VERIFIED,
                        )
                        else sample.source_identity.value,
                        *([utc(policy_since), policy_changed] if policy_since else []),
                    ]
                ),
                acquisition_order=self.next_order(),
            )
            if origin == "snapshot":
                record = replace(record, reference_eligible=False)
            if boundary_proof:
                record = replace(record, timestamp_basis=BOUNDARY_TIME_BASIS)
            if (
                self._heater_queued
                >= HEATER_QUEUE_LIMIT
                - sum(
                    max(0, 4 - self._heater_counts.get(other, 0))
                    for field, other in self._heater_keys.items()
                    if field != role
                )
                if heater
                else self._airflow_counts.get(role, 0) >= QUEUE_PER_ROLE
                if airflow
                else len(self.queue)
                - self._heater_queued
                - sum(self._airflow_counts.values())
                >= QUEUE_LIMIT
            ):
                self.status["queue_drops"] += 1
                if airflow:
                    self.status["airflow_queue_drops_session"] = (
                        self.status.get("airflow_queue_drops_session", 0) + 1
                    )
                self._gap(
                    role,
                    effective,
                    sample.observed_at,
                    "queue_overflow",
                    1,
                    source=record.source_id,
                )
                continue  # Never silently pretend an overflow was persisted.
            self.queue.append(record)
            self._heater_queued += int(heater is not None)
            if airflow:
                self._airflow_counts[role] = self._airflow_counts.get(role, 0) + 1
            if heater:
                key = (record.heater_id, record.role)
                self._heater_counts[key] = self._heater_counts.get(key, 0) + 1
            if origin == "direct" and kind == "report":
                self._validities[record.observation_id] = (
                    c.max_ages[source_key]
                    if policy_since is None
                    or (event_at is not None and event_at > policy_since)
                    else 0
                )
            if not late:
                self.previous[role] = sample
                self.latest[role] = effective
            else:
                self.status["late_reports"] += 1

    def next_order(self):
        self._order += 1
        return self._order

    def next_occurrence(self):
        self._occurrence += 1
        return self._occurrence

    def _gap(self, role, start, end, reason, count, *, source=None):
        c = self.coordinator
        field = c.field_for_role(role)
        reference = c._source_references[field]
        scoped_source = (
            ["uuid", reference]
            if not valid_entity_id(reference)
            else ["unverified", self.session, reference]
        )
        heater = c.heaters.get(role)
        source = source or digest(
            [heater.heater_id, scoped_source] if heater else scoped_source
        )
        role = HEATER_FIELDS.get(
            role, "desired_temperature" if role == "reference" else role
        )
        key = (source, role, reason)
        start, end = sorted((utc(start), utc(end)))
        prior = self.pending_gaps.get(key)
        self.pending_gaps[key] = (
            source,
            role,
            min(start, prior[2]) if prior else start,
            max(end, prior[3]) if prior else end,
            reason,
            count + (prior[5] if prior else 0),
        )

    def _storage_failure(self, state, error):
        self.status.update(state=state, failure_category=failure_category(error))

    def require_writable(self):
        """Call only under the common lock, immediately before a transaction."""
        if self.status["state"] != "ok":
            raise StorageError("storage_unavailable")

    async def transaction(
        self, rows, checkpoint=None, gaps=(), *, draining=False, redundant_absences=None
    ):
        """Caller holds lock; all producers share the same failure gate."""
        self.require_writable()
        if self.closed and not draining:
            raise StorageError("storage_unavailable")
        try:
            args = (rows, dt_util.utcnow(), checkpoint, gaps)
            if any(record.origin == "direct" for record in rows):
                # Freeze the acquisition policy even when flush retries or settings change.
                args += (
                    {
                        record.observation_id: self._validities.get(
                            record.observation_id, 0
                        )
                        for record in rows
                    },
                )
            if redundant_absences:
                args += (
                    (redundant_absences,)
                    if len(args) == 5
                    else (None, redundant_absences)
                )
            stats = await self._job(self.store.append, *args)
        except (StorageError, OSError) as error:
            self._storage_failure("write_error", error)
            raise
        self.status.update(stats)
        return stats

    async def read_metadata(self, key):
        """Caller holds lock; failed metadata reads close the same write gate."""
        self.require_writable()
        try:
            return await self._job(self.store.metadata, key)
        except (StorageError, OSError) as error:
            self._storage_failure("read_error", error)
            raise

    async def statistics(self):
        """Detailed period/coverage scans only on explicit diagnostic demand."""
        async with self.lock:
            if self.status["state"] == "ok":
                try:
                    self.status.update(await self._job(self.store.status))
                    self.status["detailed_statistics_at"] = utc(dt_util.utcnow())
                except (StorageError, OSError) as error:
                    self._storage_failure("read_error", error)
            return dict(self.status)

    async def recover(self, *, migrate_legacy=False):
        """Explicit verification for read/open errors; never deletes a file."""
        async with self.lock:
            try:
                if migrate_legacy:
                    await self._job(lambda: self.store.migrate_legacy(confirmed=True))
                await self._open()
                self.status.pop("error", None)
                self.status.pop("failure_category", None)
            except (StorageError, OSError, ValueError, TypeError, KeyError) as error:
                self._storage_failure("open_error", error)
                raise

    def _checkpoint(self, clean):
        from .delivery_guard import REJECTED_DELIVERY_THROUGH

        guard = self.coordinator.delivery_guard
        return (
            "collection_state",
            json.dumps(
                {
                    "clean": clean,
                    "queue_drops": self.status["queue_drops"],
                    "last_flush": utc(dt_util.utcnow()),
                    "uncommitted_start": min(
                        (record.effective_at for record in self.queue), default=None
                    ),
                    "uncommitted_count": len(self.queue),
                    "delivery_guard": guard.checkpoint(),
                    **(
                        {REJECTED_DELIVERY_THROUGH: utc(guard.rejected_through)}
                        if guard.rejected_through is not None
                        else {}
                    ),
                }
            ),
        )

    async def flush(self) -> None:
        async with self.lock:
            if self.status["state"] in ("open_error", "read_error"):
                return
            if self.status["state"] == "write_error":
                try:
                    self.status.update(await self._job(self.store.initialize))
                    self.status["state"] = "ok"
                    self.status.pop("failure_category", None)
                except (StorageError, OSError) as error:
                    self.status["failure_category"] = failure_category(error)
                    return
            # Bounded periodic maintenance, including when no reports arrive.
            maintenance = (
                self._last_maintenance is None
                or (dt_util.utcnow() - self._last_maintenance).total_seconds() >= 60
            )
            remaining = len(self.queue)
            gap_rounds = int(bool(self._inflight_gaps)) + int(bool(self.pending_gaps))
            while remaining or gap_rounds or maintenance:
                batch = list(self.queue)[:MAX_BATCH]
                batch = batch[:remaining]
                self._take_gaps()
                gaps = self._inflight_gaps
                try:
                    stats = await self.transaction(
                        batch,
                        self._checkpoint(False),
                        gaps,
                        draining=True,
                    )
                except (StorageError, OSError):
                    self.status["state"] = "write_error"
                    return  # Keep the failed batch for retry, bounded by QUEUE_LIMIT.
                for _ in batch:
                    record = self.queue.popleft()
                    self._heater_queued -= int(record.heater_id is not None)
                    if record.heater_id:
                        self._heater_counts[(record.heater_id, record.role)] -= 1
                    if record.role in AIRFLOW_ROLES:
                        self._airflow_counts[record.role] -= 1
                    self._validities.pop(record.observation_id, None)
                remaining -= len(batch)
                self._inflight_gaps = []
                maintenance = False
                gap_rounds = max(0, gap_rounds - 1)
                self._last_maintenance = dt_util.utcnow()
                self.status.update(stats)
                self.status.update(state="ok", last_write=utc(dt_util.utcnow()))
                self.status["write_batches"] += 1
                await asyncio.sleep(0)

    async def export(
        self, start, end, format="json", anonymize=True, relative_time=True
    ):
        if self.closed or self.status["state"] != "ok" or self.exporting:
            raise StorageError("storage_unavailable")
        self.exporting = True
        try:
            await self.flush()
            if self.status["state"] != "ok":
                raise StorageError("storage_unavailable")
            async with self.lock:
                self.require_writable()
                if self.closed:
                    raise StorageError("storage_unavailable")
                await self.transaction([], self._checkpoint(False))
                reference_time = dt_util.utcnow()
                rows = await self._job(
                    self.store.read,
                    utc(start),
                    utc(end),
                    MAX_EXPORT_ROWS + 1,
                    reference_time,
                )
                gaps = await self._job(
                    self.store.gaps, utc(start), utc(end), reference_time
                )
                # The lock spans acquisition and encoding. Reset cannot confirm
                # until this export has acquired its immutable response bytes.
                return await self._job(
                    lambda: export_records(
                        rows,
                        format=format,
                        anonymize=anonymize,
                        relative_time=relative_time,
                        discontinuities=gaps,
                    )
                )
        except StorageError as error:
            if self.status["state"] == "ok":
                self._storage_failure("read_error", error)
            raise
        finally:
            self.exporting = False

    def stop_accepting(self) -> None:
        self.closed = True
        self.export_session = None
        self.coordinator._history_events.clear()
        self.coordinator._heater_events.clear()
        self.coordinator._history_cache_bytes = 0
        self.status["event_cache_accounted_bytes"] = 0
        if self._timer:
            self._timer()
            self._timer = None
        if self.importer:
            self.importer.cancel()

    async def close(self) -> None:
        self.stop_accepting()
        if self.importer:
            await self.importer.wait()
        if self._flush_task:
            await self._flush_task
        await self.flush()
        if (
            self.status["state"] == "ok"
            and not self.queue
            and not self.pending_gaps
            and not self._inflight_gaps
        ):
            async with self.lock:
                try:
                    await self.transaction([], self._checkpoint(True), draining=True)
                except (StorageError, OSError):
                    self.status["state"] = "write_error"
        self.status["uncommitted_on_close"] = len(self.queue)
        self.status["uncommitted_rejections_on_close"] = sum(
            gap[5] for gap in self.pending_gaps.values()
        ) + sum(gap[6] for gap in self._inflight_gaps)
        if self.queue or self.status["uncommitted_rejections_on_close"]:
            _LOGGER.warning(
                "History shutdown incomplete: %s uncommitted observations; "
                "%s rejection details not confirmed committed; "
                "next session must treat the interval as interrupted",
                len(self.queue),
                self.status["uncommitted_rejections_on_close"],
            )

    async def reset(self) -> None:
        self.stop_accepting()
        if self.importer:
            await self.importer.wait()
        if self._flush_task:
            await self._flush_task
        async with self.lock:
            await self._job(self.store.delete_owned)
            self.queue.clear()
            self._heater_queued = 0
            self._heater_counts.clear()
            self._airflow_counts.clear()
            self._validities.clear()
            self.previous.clear()
            self.latest.clear()
            self.pending_gaps.clear()
            self._inflight_gaps = []
            stats = await self._job(self.store.initialize)
            self.status.clear()
            self.status.update(
                stats,
                state="ok",
                queue_drops=0,
                late_reports=0,
                write_batches=0,
            )
            self._order = 0
            # Deleting observations is not evidence that an old delivery is new.
            guard = self.coordinator.delivery_guard
            guard.restore(None, has_history=True)
            self.status["delivery_guard"] = guard.state
            await self.transaction([], self._checkpoint(True), draining=True)
            if self.importer:
                self.importer.status = {
                    key: value
                    for key, value in self.importer.status.items()
                    if key in ("coverage", "identity")
                }
                self.importer.status.update(state="idle", pages=0, rows_seen=0)
        # Explicit deletion stops collection until a reload, avoiding refill.

    async def export_page(
        self,
        start=None,
        end=None,
        *,
        roles=None,
        kinds=None,
        page_size=1000,
        format="json",
        anonymize=True,
        relative_time=True,
        cursor=None,
        single_file=False,
        all_history=False,
    ):
        from .history_export import (
            FILE_PAGE_SIZE,
            ExportContinuityError,
            ExportSession,
        )

        if single_file and cursor is not None:
            raise ValueError("invalid_export_filter")
        if self.closed or self.status["state"] != "ok" or self.exporting:
            raise StorageError("storage_unavailable")
        self.exporting = True
        try:
            await self.flush()
            async with self.lock:
                self.require_writable()
                if self.closed:
                    raise StorageError("storage_unavailable")
                await self.transaction([], self._checkpoint(False))
                if cursor is None:
                    if not all_history and (start is None or end is None):
                        raise ValueError("invalid_period")
                    snapshot = await self._job(
                        self.store.export_snapshot, dt_util.utcnow()
                    )
                    session = ExportSession.from_snapshot(
                        start,
                        end,
                        roles,
                        kinds,
                        FILE_PAGE_SIZE if single_file else page_size,
                        format,
                        anonymize,
                        relative_time,
                        snapshot,
                        all_history=all_history,
                    )
                    if single_file:
                        return (
                            await self._job(self.store.export_file, session),
                            None,
                            session.format,
                        )
                    self.export_session = session
                session = self.export_session
                if session is None:
                    raise ExportContinuityError("export_expired_or_reloaded")
                payload, following = await self._job(
                    self.store.export_page, session, cursor
                )
                return payload, following, session.format
        except ExportContinuityError:
            raise
        except StorageError as error:
            if self.status["state"] == "ok":
                self._storage_failure("read_error", error)
            raise
        finally:
            self.exporting = False

    @asynccontextmanager
    async def archive_download(
        self,
        start,
        end,
        *,
        roles,
        kinds,
        format,
        anonymize,
        relative_time,
        all_history,
        version,
        clock,
        abandoned,
        storage_entries=1,
    ):
        """Release the live writer gate before querying or compressing ZIP rows."""
        from . import history_archive as archive_module
        from .history_export import (
            ExportContinuityError,
            ExportLimitError,
            ExportSession,
        )

        if self.exporting:
            raise ExportLimitError("export_busy")

        def check_live():
            if self.closed or abandoned():
                raise ExportContinuityError("export_interrupted")
            self.require_writable()

        async def read_history(function, *args, capturing=False):
            try:
                return await self._job(function, *args)
            except (ExportContinuityError, ExportLimitError):
                raise
            except (StorageError, sqlite3.Error, OSError, ValueError) as error:
                if capturing:
                    self._storage_failure("read_error", error)
                else:
                    async with self.lock:
                        # The HTTP connection is not part of storage validity.
                        # Do not overwrite the state of a stopped runtime or
                        # a more recent failure on the live writer.
                        if not self.closed and self.status["state"] == "ok":
                            self._storage_failure("read_error", error)
                raise StorageError("read_error") from error

        archive = archive_module.HistoryArchive()
        copy = ExportSnapshot()
        try:
            self.exporting = True
            try:
                async with asyncio.timeout(archive_module.ARCHIVE_SECONDS):
                    async with self.lock:
                        check_live()
                        snapshot = await read_history(
                            self.store.copy_export_snapshot,
                            copy,
                            dt_util.utcnow(),
                            min(archive.deadline, monotonic() + EXPORT_COPY_SECONDS),
                            capturing=True,
                        )
                    session = ExportSession.from_snapshot(
                        start,
                        end,
                        roles,
                        kinds,
                        archive_module.ARCHIVE_PAGE_SIZE,
                        format,
                        anonymize,
                        relative_time,
                        snapshot,
                        all_history=all_history,
                    )
                    await self._job(
                        archive.open,
                        self.store.path.parent,
                        storage_entries,
                    )
                    cursor = None
                    for page in range(archive_module.ARCHIVE_PAGE_LIMIT):
                        check_live()
                        items, gaps, cursor = await read_history(
                            partial(
                                self.store.export_slice,
                                include_gaps=page == 0,
                                deadline=archive.deadline,
                                read_only=True,
                                archive_snapshot=copy,
                            ),
                            session,
                            cursor,
                        )
                        await self._job(archive.append, session, items, gaps)
                        if cursor is None:
                            break
                    else:
                        raise ExportLimitError("export_row_limit")
                    await self._job(copy.close)
                    size = await self._job(
                        partial(archive.finish, version=version, clock=clock), session
                    )
                    # Reset/reload cannot leave an old archive available for
                    # acquisition after the runtime has stopped accepting exports.
                    check_live()
            except TimeoutError as error:
                raise ExportLimitError("export_time_limit") from error
            finally:
                self.exporting = False
            yield size, partial(self._job, archive.read)
        finally:
            try:
                await self._job(copy.close)
            finally:
                await self._job(archive.close)
