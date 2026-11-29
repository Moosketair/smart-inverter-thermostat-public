"""Bounded, expiring logical exports; no retained pages, DB handle or lock."""

import base64
import csv
import hashlib
import hmac
import io
import json
import secrets
import time
from datetime import datetime, timedelta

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


class ExportSession:
    """One small immutable context per entry, authenticated opaque cursor."""

    def __init__(
        self, start, end, roles, kinds, page_size, format, anonymize, relative, snapshot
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
        self.salt = secrets.token_hex(32)
        self.key = secrets.token_bytes(32)
        self.expires = time.monotonic() + SESSION_SECONDS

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

    def encode(self, items, gaps, next_cursor):
        output = []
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
            output.append(self.transform(record))
        for gap in gaps:
            validate_discontinuity(gap)
        gaps = [self.transform(gap) for gap in gaps]
        metadata = self.transform(
            {
                "start": self.start,
                "end": self.end,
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
        if self.format == "json":
            result = json.dumps(
                {**metadata, "records": output, "discontinuities": gaps},
                separators=(",", ":"),
                allow_nan=False,
            )
        else:
            stream = io.StringIO(newline="")
            # Metadata is a typed row: CSV remains self-describing even when
            # downloaded without HTTP headers. Nested metadata is bounded JSON.
            rows = [
                {
                    "record_type": "metadata",
                    "metadata": json.dumps(metadata, separators=(",", ":")),
                }
            ]
            rows.extend(output)
            rows.extend({"record_type": "discontinuity", **gap} for gap in gaps)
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
            if not with_airflow:
                fields.remove("setting_support")
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            for row in rows:
                writer.writerow({key: csv_value(value) for key, value in row.items()})
            result = stream.getvalue()
        if len(result.encode()) > MAX_EXPORT_BYTES:
            raise ValueError("export_page_too_large")
        return result
