"""Read-only Recorder adapter: bounded pages, uncertain historical identity."""

import asyncio
import json
from dataclasses import replace
from datetime import datetime, timedelta

from homeassistant.util import dt as dt_util

from .ha_adapter import sample_source
from .history import digest, historical, utc
from .history_store import MAX_BATCH, StorageError
from .import_coverage import (
    CHECKPOINT_VERSION,
    CoverageLimit,
    classified_intervals,
    convert_legacy,
    coverage_marker,
    mark_interval,
    next_interval,
    validate_coverage,
)
from .observation import Availability, Freshness, Quality, SourceIdentity

EPSILON = timedelta(microseconds=1)
MAX_WINDOWS = 4096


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
            "coverage": "state_changes_only_attribute_only_reports_not_available",
            "identity": "historical_name_unverified",
        }

    def start(self, days: int = 7):
        if type(days) is not int or not 1 <= days <= 365:
            raise ValueError("invalid_import_days")
        if self._running or (self.task and not self.task.done()):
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

    async def _run(self, days):
        r = self.runtime
        if r.closed or r.status["state"] != "ok":
            self.status["state"] = "storage_unavailable"
            return
        self.status.update(state="running", pages=0, rows_seen=0)
        end = dt_util.utcnow()
        requested_end = end
        requested_begin = end - timedelta(days=days)
        begin = end - timedelta(days=min(days, r.store.retention_days))
        # Capture names once. Never reinterpret their past as a current UUID era.
        sources = dict(r.coordinator.sources)
        try:
            # A completed request is re-read on the next explicit request:
            # Recorder can expose old rows late. This is bounded revalidation,
            # not a claim that a high-water cursor proves complete coverage.
            async with r.lock:
                r.require_writable()
                saved_run = await r.read_metadata("import_run")
                run = json.loads(saved_run) if saved_run else None
                signature = digest(sources)
                if (
                    run
                    and not run["complete"]
                    and run["days"] == days
                    and run["sources"] == signature
                ):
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
                if "." not in entity_id:
                    self.status["state"] = "source_unresolved"
                    self.status["reasons"].append("source_name_unavailable")
                    return
                key = "import:" + field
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
                    await r.transaction([], (key, json.dumps(marker)))
                cutoff = utc(dt_util.utcnow() - timedelta(days=r.store.retention_days))
                revalidate = (
                    marker["cursor"] < run["end"]
                    and cutoff < run["end"]
                    and next_interval(marker, cutoff) is None
                )
                if revalidate:
                    self.status["reasons"].append("revalidate_retained_suffix")
                scan_start = run["start"]
                while True:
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
                                await r.transaction([], (key, json.dumps(marker)))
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
                        states = await self.query(entity_id, cursor, until)
                        if states is None:
                            self.status["reasons"].append(self.status["state"])
                            return
                        self.status["pages"] += 1
                        if len(states) <= MAX_BATCH:
                            break
                        if until - cursor <= EPSILON:
                            self.status["state"] = "paused_dense_timestamp"
                            self.status["reasons"].append("dense_timestamp")
                            return
                        until = cursor + (until - cursor) / 2
                    records = []
                    queried_marker = mark_interval(
                        marker, utc(cursor), utc(until), "queried"
                    )
                    async with r.lock:
                        await r.transaction([], (key, json.dumps(queried_marker)))
                    marker = queried_marker
                    self._coverage_status(field, marker, cutoff)
                    if self.cancelled or r.closed:
                        self.status["state"] = "cancelled"
                        return
                    timestamp_occurrences = {}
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
                            r.coordinator.max_age,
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
                    for offset in range(0, len(records), MAX_BATCH):
                        if self.cancelled or r.closed:
                            self.status["state"] = "cancelled"
                            return
                        async with r.lock:
                            if r.closed:
                                self.status["state"] = "cancelled"
                                return
                            stats = await r.transaction(
                                records[offset : offset + MAX_BATCH],
                            )
                            r.status.update(stats)
                            r.status["last_write"] = utc(dt_util.utcnow())
                        await asyncio.sleep(0)
                    # Checkpoint only after all page chunks commit. Replaying a
                    # partially committed page is safe through deterministic IDs.
                    committed_marker = mark_interval(
                        marker, utc(cursor), utc(until), "committed"
                    )
                    # A previous expiry view is not a permanent loss: a wider
                    # retention may allow the missing prefix to be queried.
                    committed_marker.pop("expired_until", None)
                    async with r.lock:
                        if r.closed:
                            self.status["state"] = "cancelled"
                            return
                        await r.transaction([], (key, json.dumps(committed_marker)))
                    marker = committed_marker
                    scan_start = utc(until)
                    self.status.update(
                        rows_seen=self.status["rows_seen"] + len(states),
                        cursor=marker["cursor"],
                    )
                    await asyncio.sleep(0)
            async with r.lock:
                if r.closed:
                    self.status["state"] = "cancelled"
                    return
                complete = True
                cutoff = utc(dt_util.utcnow() - timedelta(days=r.store.retention_days))
                for field, entity_id in sources.items():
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
                run["complete"] = complete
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
        except CoverageLimit:
            self.status["state"] = "paused_coverage_limit"
            self.status["reasons"].append("coverage_interval_limit")
        except (StorageError, OSError, ValueError, KeyError):
            self.status["state"] = (
                "cancelled"
                if r.closed
                else "storage_unavailable"
                if r.status["state"] != "ok"
                else "error"
            )
            self.status.setdefault("reasons", []).append(self.status["state"])
        except Exception:
            # No raw backend exception/path in logs or diagnostic downloads.
            self.status["state"] = "recorder_error"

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
