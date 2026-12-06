"""Bounded, expiring logical exports; no retained pages, DB handle or lock."""

import base64
import csv
import hashlib
import hmac
import io
import json
import secrets
import time
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from .airflow import AIRFLOW_ROLES
from .history import (
    MAX_EXPORT_BYTES,
    ROLES,
    csv_value,
    digest,
    export_airflow_value,
    utc,
    validate_discontinuity,
    validate_record,
)
from .history_retention import NUMERIC_ROLES, HistoricalObservation, resolution, seconds

PAGE_LIMIT = 1000
SESSION_SECONDS = 600
FILE_PAGE_SIZE = 500
FILE_PAGE_LIMIT = 16
FILE_SECONDS = 15
PRESET_HOURS = {"1h": 1, "24h": 24, "7d": 168, "30d": 720}
KINDS = frozenset(("raw", "transition", "aggregate"))
ID_FIELDS = frozenset(
    (
        "source_id",
        "heater_id",
        "zone_id",
        "group_id",
        "observation_id",
        "binding_id",
        "occurrence_id",
    )
)
TIME_FIELDS = frozenset(
    (
        "reported_at",
        "collected_at",
        "source_recorded_at",
        "effective_at",
        "event_at",
        "binding_started_at",
        "recorder_confirmed_at",
        "confirmation_collected_at",
        "window_start",
        "window_end",
        "first_at",
        "last_at",
        "start",
        "end",
        "snapshot_at",
        "retention_cutoff",
    )
)


class ExportContinuityError(ValueError):
    """The caller must restart explicitly; never claim an exhaustive export."""


class ExportLimitError(ValueError):
    """The selected representation exceeds its explicit resource budget."""


class ExportPeriodError(ValueError):
    """A fixed translation key for an invalid or ambiguous period."""


def export_period(selection, start, end, clock, time_zone, now):
    """Resolve elapsed shortcuts and wall clocks without guessing DST folds."""
    if selection == "all":
        return None, None
    if isinstance(selection, str) and selection in PRESET_HOURS:
        return now - timedelta(hours=PRESET_HOURS[selection]), now
    if selection not in (None, "custom") or clock not in ("local", "utc"):
        raise ExportPeriodError("invalid_period")
    if selection is None and start is None and end is None:
        return now - timedelta(hours=24), now
    zone = UTC if clock == "utc" else ZoneInfo(time_zone)

    def endpoint(text):
        if not isinstance(text, str) or not any(sep in text for sep in ("T", " ")):
            raise ExportPeriodError("invalid_period")
        try:
            wall = datetime.fromisoformat(text)
            if wall.tzinfo is not None:
                return wall.astimezone(UTC)
            instants = {
                instant
                for fold in (0, 1)
                if (instant := wall.replace(tzinfo=zone, fold=fold).astimezone(UTC))
                .astimezone(zone)
                .replace(tzinfo=None)
                == wall
            }
        except (ValueError, OverflowError) as error:
            raise ExportPeriodError("invalid_period") from error
        if not instants:
            raise ExportPeriodError("nonexistent_time")
        if len(instants) != 1:
            raise ExportPeriodError("ambiguous_time")
        return instants.pop()

    start, end = endpoint(start), endpoint(end)
    if end < start:
        raise ExportPeriodError("invalid_period")
    return start, end


class _BoundedOutput:
    """A CSV-compatible text sink with a hard UTF-8 output limit."""

    def __init__(self):
        self.buffer = io.BytesIO()

    def write(self, text):
        chunk = text.encode("utf-8")
        if self.buffer.tell() + len(chunk) > MAX_EXPORT_BYTES:
            raise ExportLimitError("export_size_limit")
        return self.buffer.write(chunk)


class ExportSession:
    """One small immutable context per entry, authenticated opaque cursor."""

    def __init__(
        self,
        start,
        end,
        roles,
        kinds,
        page_size,
        format,
        anonymize,
        relative,
        snapshot,
        *,
        all_history=False,
    ):
        if (
            start > end
            or not roles
            or set(roles) - ROLES
            or not kinds
            or set(kinds) - KINDS
            or type(page_size) is not int
            or not 1 <= page_size <= PAGE_LIMIT
            or format not in ("csv", "json")
        ):
            raise ValueError("invalid_export_filter")
        self.start, self.end = start, end
        self.roles, self.kinds = sorted(set(roles)), sorted(set(kinds))
        self.page_size, self.format = page_size, format
        self.anonymize, self.relative = anonymize, relative
        self.snapshot = snapshot
        self.all_history = all_history
        self.salt = secrets.token_hex(32)
        self.key = secrets.token_bytes(32)
        self.expires = time.monotonic() + SESSION_SECONDS

    @classmethod
    def from_snapshot(
        cls,
        start,
        end,
        roles,
        kinds,
        page_size,
        format,
        anonymize,
        relative,
        snapshot,
        *,
        all_history=False,
    ):
        if all_history:
            start = snapshot["retention_cutoff"]
            end = utc(datetime.max.replace(tzinfo=UTC))
        else:
            if start is None or end is None:
                raise ValueError("invalid_period")
            start, end = utc(start), utc(end)
        return cls(
            start,
            end,
            ROLES if roles is None else roles,
            KINDS if kinds is None else kinds,
            page_size,
            format,
            anonymize,
            relative,
            snapshot,
            all_history=all_history,
        )

    def cursor(self, key):
        # Sign relative integer microseconds, not a base64-encoded UTC date:
        # cursors are returned inside pseudonymized/relative exports too.
        delta = datetime.fromisoformat(key[0]) - datetime.fromisoformat(self.start)
        micros = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
        data = json.dumps((micros, *key[1:]), separators=(",", ":")).encode()
        return (
            base64.urlsafe_b64encode(data + hmac.digest(self.key, data, hashlib.sha256))
            .decode()
            .rstrip("=")
        )

    def position(self, token):
        if time.monotonic() > self.expires:
            raise ExportContinuityError("export_expired")
        if token is None:
            return ("", -1, -1, -1)
        if not isinstance(token, str) or len(token) > 512:
            raise ExportContinuityError("invalid_export_cursor")
        try:
            decoded = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
            data, signature = decoded[:-32], decoded[-32:]
            if not hmac.compare_digest(
                signature, hmac.digest(self.key, data, hashlib.sha256)
            ):
                raise ValueError
            key = json.loads(data)
            if len(key) != 4 or any(type(n) is not int for n in key):
                raise ValueError
            stamp = utc(
                datetime.fromisoformat(self.start) + timedelta(microseconds=key[0])
            )
            return (stamp, *key[1:])
        except (ValueError, TypeError, IndexError, OverflowError) as error:
            raise ExportContinuityError("invalid_export_cursor") from error

    def transform(self, row):
        result = dict(row)
        for key, value in row.items():
            if value is None:
                continue
            if key in ID_FIELDS and self.anonymize:
                result[key] = digest([self.salt, key, value])[:24]
            elif key in TIME_FIELDS and self.relative:
                result[key] = seconds(value) - seconds(self.start)
        return result

    def records(self, items):
        for kind, row, details in items:
            if kind in ("raw", "transition"):
                validate_record(row)
                record = {
                    key: value
                    for key, value in row.items()
                    if key not in ("cache_key", "match_key")
                    and not (key == "setting_support" and value is None)
                }
                record["effective_at"] = HistoricalObservation(**row).effective_at
                record["value"] = export_airflow_value(
                    row["role"], row["value"], self.salt if self.anonymize else None
                )
                record.update(record_type=kind, **details)
            else:
                record = row
            yield self.transform(record)

    def gaps(self, gaps):
        for gap in gaps:
            validate_discontinuity(gap)
            yield self.transform(gap)

    def metadata(self, next_cursor):
        metadata = self.transform(
            {
                "start": self.start,
                "end": None if self.all_history else self.end,
                "snapshot_at": self.snapshot["snapshot_at"],
                "retention_cutoff": self.snapshot["retention_cutoff"],
            }
        )
        widths = {
            role: resolution(role) for role in self.roles if role in NUMERIC_ROLES
        }
        unique_widths = set(widths.values())
        with_airflow = any(role in AIRFLOW_ROLES for role in self.roles)
        metadata.update(
            format_revision=6 if with_airflow else 5,
            schema_version=1,
            time_basis="relative_seconds" if self.relative else "utc",
            relative_reference="requested_start" if self.relative else None,
            anonymized=self.anonymize,
            roles=self.roles,
            kinds=self.kinds,
            page_size=self.page_size,
            next_cursor=next_cursor,
            complete=next_cursor is None,
            resolution_seconds={
                "raw": None,
                "transition": None,
                "aggregate": next(iter(unique_widths))
                if len(unique_widths) == 1
                else None,
            },
            aggregate_resolution_by_role=widths,
            coverage="retained_rows_not_continuous_coverage",
            aggregate_windows="whole_windows_overlapping_period",
            raw_aggregate_overlap="do_not_sum_resolutions_or_provenances",
            gap_details_evicted=self.snapshot["gap_details_evicted"],
            privacy="thermal_patterns_may_identify_habits",
        )
        if self.all_history:
            metadata["relative_reference"] = (
                "retention_cutoff" if self.relative else None
            )
            metadata["period"] = "all"
        return metadata

    def encode(self, items, gaps, next_cursor):
        return self._encode(self.records(items), self.gaps(gaps), next_cursor).decode(
            "utf-8"
        )

    def encode_file(self, read_slice):
        """Walk one frozen snapshot, buffering only output and one SQL page."""
        deadline = time.monotonic() + FILE_SECONDS
        first, gaps, cursor = read_slice(self, None, deadline=deadline)

        def all_records():
            nonlocal first, cursor
            yield from self.records(first)
            first = None
            for _ in range(FILE_PAGE_LIMIT - 1):
                if cursor is None:
                    return
                if time.monotonic() >= deadline:
                    raise ExportLimitError("export_time_limit")
                items, _, cursor = read_slice(
                    self, cursor, include_gaps=False, deadline=deadline
                )
                yield from self.records(items)
            if cursor is not None:
                raise ExportLimitError("export_row_limit")

        payload = self._encode(all_records(), self.gaps(gaps), None)
        if time.monotonic() >= deadline:
            raise ExportLimitError("export_time_limit")
        return payload

    def _encode(self, records, gaps, next_cursor):
        stream = _BoundedOutput()
        self.write_rows(stream, self.metadata(next_cursor), records, gaps)
        return stream.buffer.getvalue()

    def write_rows(self, stream, metadata, records, gaps):
        """Serialize legacy envelopes to either a bounded buffer or a ZIP member."""

        def dumps(value):
            return json.dumps(value, separators=(",", ":"), allow_nan=False)

        if self.format == "json":
            stream.write(dumps(metadata)[:-1] + ',"records":[')
            for i, record in enumerate(records):
                stream.write(("," if i else "") + dumps(record))
            stream.write('],"discontinuities":[')
            for i, gap in enumerate(gaps):
                stream.write(("," if i else "") + dumps(gap))
            stream.write("]}")
        else:
            fields = sorted(
                (
                    set(HistoricalObservation.__dataclass_fields__)
                    - {"match_key", "cache_key"}
                )
                | {
                    "record_type",
                    "metadata",
                    "effective_at",
                    "aggregation_state",
                    "transition_reason",
                    "start",
                    "end",
                    "reason",
                    "count",
                    "resolution_seconds",
                    "window_start",
                    "window_end",
                    "report_count",
                    "valid_count",
                    "first_at",
                    "last_at",
                    "first_value",
                    "last_value",
                    "minimum",
                    "maximum",
                    "sample_mean",
                    "time_weighted_mean",
                    "covered_seconds",
                    "coverage_status",
                    "uncovered_seconds",
                    "interruptions",
                    "estimated_electric_energy_wh",
                    "energy_basis",
                    "aggregation_contract",
                    "sealed",
                }
            )
            if metadata["format_revision"] == 5:
                fields.remove("setting_support")
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerow({"record_type": "metadata", "metadata": dumps(metadata)})
            for row in records:
                writer.writerow({key: csv_value(value) for key, value in row.items()})
            for gap in gaps:
                writer.writerow(
                    {"record_type": "discontinuity"}
                    | {key: csv_value(value) for key, value in gap.items()}
                )
