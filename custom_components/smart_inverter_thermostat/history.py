"""Versioned historical records and export, independent of the HA runtime."""

import csv
import hashlib
import io
import json
import math
import secrets
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Literal

from .airflow import (
    AIRFLOW_ROLES,
    OPTION_ROLES,
    SUPPORT_STATES,
    mode_options,
    private_mode,
    valid_mode,
)
from .heaters import HEATER_DOMAINS, HEATER_TEXT
from .observation import (
    Availability,
    Freshness,
    Quality,
    Sample,
    SourceIdentity,
    normalize,
)

SCHEMA_VERSION = 1
MAX_EXPORT_ROWS = 5000
MAX_EXPORT_BYTES = 8 * 1024 * 1024
MAX_DISCONTINUITIES = 1000
ROLES = frozenset(
    (
        "state",
        "hvac_action",
        "setpoint",
        "target_low",
        "target_high",
        "internal",
        "room",
        "outdoor",
        "desired_temperature",
        "group_power",
        *HEATER_DOMAINS,
        *AIRFLOW_ROLES,
    )
)
CONFIRMATION_FIELDS = {"recorder_confirmed_at", "confirmation_collected_at"}
BOUNDARY_TIME_BASIS = "ha_last_reported_binding_boundary"


def direct_times_valid(event, report, collection, binding_start):
    """Persistable direct-report proof; equality at the binding is ambiguous."""
    return (
        all(value is not None for value in (event, report, collection, binding_start))
        and binding_start < event <= report <= collection
    )


def record_defaults(row):
    """Only the two additive B.1.2 fields may be absent in older envelopes."""
    return {**dict.fromkeys(CONFIRMATION_FIELDS), **row}


def validate_discontinuity(row):
    """The same strict allowlist applies to coverage metadata and observations."""
    if set(row) != {"source_id", "role", "start", "end", "reason", "count"}:
        raise ValueError("invalid_gap_fields")
    source = row["source_id"]
    if (
        not isinstance(source, str)
        or len(source) != 64
        or set(source) - set("0123456789abcdef")
        or row["role"] not in ROLES
        or row["reason"]
        not in {
            "queue_overflow",
            "collection_interruption",
            "session_boundary",
            "uncommitted_shutdown",
            "storage_error",
            "late_not_integrated",
            "boundary_coverage_invalidated",
        }
        or type(row["count"]) is not int
        or row["count"] < 0
    ):
        raise ValueError("invalid_gap")
    for key in ("start", "end"):
        if (
            not isinstance(row[key], str)
            or len(row[key]) > 40
            or utc(datetime.fromisoformat(row[key])) != row[key]
        ):
            raise ValueError("invalid_gap_time")
    if row["start"] > row["end"]:
        raise ValueError("invalid_gap_interval")


def utc(value: datetime) -> str:
    """Never accept naive timestamps."""
    if value.utcoffset() is None:
        raise ValueError("UTC-aware time required")
    return value.astimezone(UTC).isoformat()


def digest(value: object) -> str:
    return hashlib.sha256(
        json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    ).hexdigest()


@dataclass(frozen=True, slots=True)
class HistoricalObservation:
    """One report or quality transition, not a synthetic physical measurement."""

    observation_id: str
    source_id: str
    role: str
    zone_id: str | None
    group_id: str | None
    value: float | str | None
    unit: str | None
    reported_at: str | None
    collected_at: str
    physical_measurement_at: None
    provenance: str
    quality: str
    availability: str
    freshness: str
    assumed_state: bool | None
    source_identity: str
    reference_eligible: bool
    numeric_valid: bool | None
    metadata_valid: bool
    origin: Literal["direct", "snapshot", "recorder"]
    kind: Literal["report", "quality"]
    late: bool
    match_key: str
    source_recorded_at: str | None = None
    timestamp_basis: str = "ha_last_reported"
    schema_version: int = SCHEMA_VERSION
    event_at: str | None = None
    binding_id: str | None = None
    binding_started_at: str | None = None
    occurrence_id: str | None = None
    cache_key: str | None = None
    acquisition_order: int = 0
    order_basis: str = "storage_commit"
    recorder_confirmed_at: str | None = None
    confirmation_collected_at: str | None = None
    heater_id: str | None = None
    attribute_status: str | None = None
    setting_support: str | None = None

    def payload(self) -> dict:
        row = asdict(self)
        if self.heater_id is None:
            del row["heater_id"]
        if self.attribute_status is None:
            del row["attribute_status"]
        if self.setting_support is None:
            del row["setting_support"]
        return row

    @property
    def effective_at(self) -> str:
        """Quality evaluations occur at collection, not at the old report."""
        if self.origin == "recorder" and self.source_recorded_at:
            return self.source_recorded_at
        if self.event_at:
            return min(self.event_at, self.collected_at)
        return (
            self.collected_at
            if self.kind == "quality" or self.freshness in ("future", "unknown")
            else self.reported_at or self.source_recorded_at or self.collected_at
        )


def validate_record(row: dict) -> None:
    """Reject corrupted/freeform payloads before any export."""
    if not isinstance(row, dict):
        raise ValueError("invalid_record_fields")
    row = record_defaults(row)
    row.setdefault("heater_id", None)
    support = row.setdefault("setting_support", None)
    reason = row.setdefault("attribute_status", None)
    role = row.get("role")
    setting = role in AIRFLOW_ROLES
    options = role in OPTION_ROLES
    if reason is not None and (
        (not setting and role not in ("target_low", "target_high", "hvac_action"))
        or reason not in ("unsupported", "attribute_absent", "attribute_null")
        or (reason == "unsupported" and role not in ("target_low", "target_high"))
        or row.get("value") is not None
        or row.get("availability") != "available"
    ):
        raise ValueError("invalid_attribute_status")
    if set(row) != set(HistoricalObservation.__dataclass_fields__):
        raise ValueError("invalid_record_fields")
    if (
        type(row["schema_version"]) is not int
        or row["schema_version"] != SCHEMA_VERSION
    ):
        raise ValueError("invalid_record_version")
    for key in (
        "observation_id",
        "source_id",
        "heater_id",
        "zone_id",
        "group_id",
        "match_key",
        "binding_id",
        "occurrence_id",
        "cache_key",
    ):
        value = row[key]
        if key in ("group_id", "heater_id") and value is None:
            continue
        if (
            key in ("zone_id", "binding_id", "occurrence_id", "cache_key")
            and value is None
        ):
            continue
        if (
            not isinstance(value, str)
            or len(value) != 64
            or set(value) - set("0123456789abcdef")
        ):
            raise ValueError("invalid_identifier")
    if row["role"] not in ROLES:
        raise ValueError("invalid_role")
    if (
        ((support is not None) != (options and row["availability"] == "available"))
        or (support is not None and support not in SUPPORT_STATES)
        or (
            setting
            and (
                row["origin"] == "recorder"
                or row["numeric_valid"] is not None
                or row["reference_eligible"]
                or row["zone_id"] is None
                or (row["origin"] == "direct" and row["event_at"] is None)
            )
        )
    ):
        raise ValueError("invalid_airflow_evidence")
    supplementary = row["role"] in HEATER_DOMAINS
    if (
        supplementary != (row["heater_id"] is not None)
        or supplementary != (row["group_id"] is None)
        or (
            supplementary
            and (
                not row["zone_id"]
                or row["reference_eligible"]
                or row["origin"] == "recorder"
            )
        )
    ):
        raise ValueError("invalid_heater_scope")
    value = row["value"]
    if value is not None:
        if setting:
            if options:
                normalized = mode_options(value)
                if normalized is None or tuple(value) != normalized:
                    raise ValueError("invalid_airflow_options")
            elif not valid_mode(value):
                raise ValueError("invalid_airflow_mode")
        elif isinstance(value, str):
            modes = {
                "off",
                "heat",
                "cool",
                "heat_cool",
                "auto",
                "dry",
                "fan_only",
            }
            actions = {
                "off",
                "heating",
                "cooling",
                "drying",
                "idle",
                "fan",
                "defrosting",
                "preheating",
            }
            if row["role"] not in {
                "state",
                "hvac_action",
                *HEATER_TEXT,
            } or value not in (
                {"on", "off"}
                if row["role"] == "heater_state"
                else modes
                if row["role"] in ("state", "heater_mode")
                else actions
            ):
                raise ValueError("invalid_state")
        elif (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            raise ValueError("invalid_number")
    for key in (
        "reported_at",
        "collected_at",
        "source_recorded_at",
        "event_at",
        "binding_started_at",
        "recorder_confirmed_at",
        "confirmation_collected_at",
    ):
        if row[key] is not None:
            if (
                not isinstance(row[key], str)
                or len(row[key]) > 40
                or utc(datetime.fromisoformat(row[key])) != row[key]
            ):
                raise ValueError("invalid_timestamp")
    if row["collected_at"] is None or row["physical_measurement_at"] is not None:
        raise ValueError("invalid_physical_time")
    if row["timestamp_basis"] not in (
        "ha_last_reported",
        "recorder_last_updated",
        BOUNDARY_TIME_BASIS,
    ):
        raise ValueError("invalid_time_basis")
    Quality(row["quality"])
    Availability(row["availability"])
    Freshness(row["freshness"])
    SourceIdentity(row["source_identity"])
    if row["origin"] not in ("direct", "snapshot", "recorder") or row["kind"] not in (
        "report",
        "quality",
    ):
        raise ValueError("invalid_origin")
    if row["unit"] not in (None, "W", "°C") or row["provenance"] not in (
        "ha_report",
        "recorder_state",
    ):
        raise ValueError("invalid_metadata")
    if (row["origin"] == "recorder") != (row["provenance"] == "recorder_state"):
        raise ValueError("invalid_provenance")
    report, collection = row["reported_at"], row["collected_at"]
    freshness = row["freshness"]
    if (
        (report is None) != (freshness == "unknown")
        or (report is not None and (report > collection) != (freshness == "future"))
        or (
            row["timestamp_basis"] == "recorder_last_updated"
            and (
                row["origin"] != "recorder"
                or report is not None
                or row["source_recorded_at"] is None
            )
        )
        or (
            row["origin"] != "recorder"
            and row["quality"] == "valid"
            and freshness != "fresh"
        )
        or (
            row["source_identity"]
            in ("registry_missing", "registry_unexpected", "rebind_pending")
            and (row["availability"] != "missing" or report is not None)
        )
        or ((row["binding_id"] is None) != (row["binding_started_at"] is None))
        or (row["origin"] != "recorder" and row["kind"] == "report" and report is None)
        or (
            row["origin"] == "recorder"
            and (
                row["source_recorded_at"] is None
                or row["source_identity"] != "not_checked"
            )
        )
    ):
        raise ValueError("invalid_evidence_axes")
    for key in ("assumed_state", "numeric_valid"):
        if row[key] is not None and not isinstance(row[key], bool):
            raise ValueError("invalid_flag")
    for key in ("reference_eligible", "metadata_valid", "late"):
        if not isinstance(row[key], bool):
            raise ValueError("invalid_flag")
    if row["reference_eligible"] and (
        row["source_identity"] != "registry_verified"
        or row["origin"] == "recorder"
        or row["quality"] != "valid"
        or row["assumed_state"] is True
        or row["availability"] != "available"
        or row["freshness"] != "fresh"
        or not row["metadata_valid"]
        or row["numeric_valid"] is not True
        or report is None
        or row["provenance"] != "ha_report"
    ):
        raise ValueError("invalid_eligibility")
    if row["timestamp_basis"] == BOUNDARY_TIME_BASIS:
        if not (
            row["origin"] == "direct"
            and row["kind"] == "report"
            and row["source_identity"] == "registry_verified"
            and row["role"] not in HEATER_DOMAINS
            and row["role"] not in AIRFLOW_ROLES
            and row["binding_id"]
            and row["occurrence_id"]
            and report is not None
            and row["binding_started_at"] == row["event_at"] == report <= collection
        ):
            raise ValueError("invalid_binding_boundary_proof")
    elif row["origin"] == "direct" and row["source_identity"] == "registry_verified":
        if not row["binding_id"] or not direct_times_valid(
            row["event_at"], report, collection, row["binding_started_at"]
        ):
            raise ValueError("invalid_direct_time_evidence")
    confirmation = row["recorder_confirmed_at"]
    if (confirmation is None) != (row["confirmation_collected_at"] is None) or (
        confirmation is not None
        and (
            row["origin"] != "recorder"
            or confirmation < row["source_recorded_at"]
            or (report is not None and confirmation < report)
        )
    ):
        raise ValueError("invalid_confirmation_evidence")
    if type(row["acquisition_order"]) is not int or row["acquisition_order"] < 0:
        raise ValueError("invalid_order")
    if row["order_basis"] not in ("received", "storage_commit", "legacy_storage"):
        raise ValueError("invalid_order_basis")
    if (
        row["quality"] != "valid"
        and value is not None
        and not (
            setting
            and row["origin"] == "direct"
            and row["quality"] == "unknown"
            and row["kind"] == "quality"
            and row["availability"] == "available"
            and row["metadata_valid"]
            and report is None
        )
    ):
        raise ValueError("invalid_quality_value")
    if row["quality"] == "valid" and (
        value is None or row["availability"] != "available" or not row["metadata_valid"]
    ):
        raise ValueError("invalid_validity")
    text = setting or row["role"] in {"state", "hvac_action", *HEATER_TEXT}
    power = row["role"] in ("group_power", "heater_power")
    if text and row["numeric_valid"] is not None:
        raise ValueError("invalid_text_numeric_flag")
    if row["unit"] != (None if text else "W" if power else "°C"):
        raise ValueError("invalid_role_unit")
    if (
        row["availability"] in ("missing", "unavailable", "unknown")
        and row["quality"] != row["availability"]
    ) or (row["quality"] == "stale" and row["freshness"] != "stale"):
        raise ValueError("invalid_quality_axes")
    if value is not None and (
        (text and not setting and not isinstance(value, str))
        or (
            not text
            and (
                isinstance(value, str)
                or row["numeric_valid"] is not True
                or row["unit"] != ("W" if power else "°C")
            )
        )
    ):
        raise ValueError("invalid_role_value")
    if row["role"] == "group_power" and (
        row["zone_id"] is not None or (value is not None and value < 0)
    ):
        raise ValueError("invalid_power")
    if not text and value is not None:
        kind = {
            "desired_temperature": "reference",
            "target_low": "setpoint",
            "target_high": "setpoint",
            "group_power": "power",
            "heater_power": "power",
        }.get(row["role"], row["role"])
        if normalize(value, kind, row["unit"]) is None:
            raise ValueError("implausible_value")


def historical(
    sample: Sample,
    *,
    source: str,
    entity_key: str,
    role: str,
    zone: str,
    group: str | None,
    heater_id: str | None = None,
    origin: str,
    kind: str = "report",
    late: bool = False,
    recorded_at: datetime | None = None,
    report_known: bool = True,
    collected_at: datetime | None = None,
    event_at: datetime | None = None,
    occurrence_id: str | None = None,
    binding_id: str | None = None,
    cache_key: str | None = None,
    acquisition_order: int = 0,
    binding_started_at: datetime | None = None,
) -> HistoricalObservation:
    """IDs ignore collection/origin for identical reports, not quality changes."""
    report = utc(sample.reported_at) if sample.reported_at else None
    collection = utc(collected_at or sample.observed_at)
    value = (
        sample.value
        if sample.usable
        or (
            role in AIRFLOW_ROLES
            and origin == "direct"
            and sample.quality == Quality.UNKNOWN
            and not sample.restored
        )
        else None
    )
    semantic = [
        value,
        sample.unit,
        sample.quality.value,
        sample.availability.value,
        sample.freshness.value,
        sample.assumed_state,
        sample.source_identity.value,
        sample.numeric_valid,
        sample.metadata_valid,
    ]
    if role in AIRFLOW_ROLES:
        semantic.extend((sample.attribute_status, sample.setting_support))
    observation_id = digest(
        [
            source,
            role,
            report,
            semantic,
            kind,
            collection if kind == "quality" or report is None else None,
            occurrence_id,
            utc(recorded_at) if recorded_at else None,
        ]
    )
    if origin == "direct" and occurrence_id is not None:
        # The occurrence is the identity, not its reevaluated semantic content.
        observation_id = digest(["direct_occurrence", occurrence_id, role])
    if origin == "recorder" and recorded_at is not None:
        observation_id = digest(
            [
                source,
                role,
                utc(recorded_at),
                occurrence_id,
                value,
                sample.unit,
                sample.availability.value,
                sample.assumed_state,
                sample.numeric_valid,
                sample.metadata_valid,
            ]
        )
    # Exact evidence only. Never join arbitrary old names to today's UUID.
    match_key = (
        digest(
            [
                entity_key,
                role,
                utc(recorded_at)
                if recorded_at
                else utc(event_at)
                if event_at
                else report,
                value,
                sample.unit,
                sample.availability.value,
                sample.assumed_state,
                sample.numeric_valid,
                sample.metadata_valid,
            ]
        )
        if report is not None and kind == "report"
        else observation_id
    )
    result = HistoricalObservation(
        observation_id,
        source,
        role,
        None if role == "group_power" else zone,
        group,
        value,
        sample.unit,
        report,
        collection,
        None,
        "recorder_state" if origin == "recorder" else sample.provenance,
        sample.quality.value,
        sample.availability.value,
        sample.freshness.value,
        sample.assumed_state,
        sample.source_identity.value,
        sample.reference_eligible and origin != "recorder",
        sample.numeric_valid,
        sample.metadata_valid,
        origin,
        kind,
        late,
        match_key,
        event_at=utc(event_at) if event_at else None,
        binding_id=binding_id,
        binding_started_at=utc(binding_started_at) if binding_started_at else None,
        occurrence_id=occurrence_id,
        cache_key=cache_key,
        acquisition_order=acquisition_order,
        order_basis="received" if acquisition_order else "storage_commit",
        heater_id=heater_id,
        attribute_status=sample.attribute_status,
        setting_support=sample.setting_support,
    )
    if recorded_at is not None:
        from dataclasses import replace

        result = replace(
            result,
            source_recorded_at=utc(recorded_at),
            reported_at=report if report_known else None,
            timestamp_basis="ha_last_reported"
            if report_known
            else "recorder_last_updated",
        )
    return result


def export_airflow_value(role, value, salt):
    """Opaque label aliases correlate both declarations and choices in one export."""
    if role not in AIRFLOW_ROLES or value is None or salt is None:
        return value

    def public(label):
        return (
            "mode:" + digest([salt, "airflow_label", label])[:24]
            if private_mode(label)
            else label
        )

    return [public(label) for label in value] if role in OPTION_ROLES else public(value)


def csv_value(value):
    """Encode bounded collections as JSON and defend all text cells."""
    if isinstance(value, (list, tuple)):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=True)
    if isinstance(value, str) and value.lstrip().startswith(
        ("=", "+", "-", "@", "\t", "\r")
    ):
        return "'" + value
    return value


def export_records(
    rows: list[dict],
    *,
    format: str = "json",
    anonymize: bool = True,
    relative_time: bool = True,
    discontinuities: list[dict] | None = None,
) -> str:
    """Bounded allowlist export; fresh pseudonyms cannot link separate exports."""
    if (
        format not in ("json", "csv")
        or len(rows) > MAX_EXPORT_ROWS
        or len(discontinuities or []) > MAX_DISCONTINUITIES
    ):
        raise ValueError("export_limit_or_format")
    for gap in discontinuities or []:
        validate_discontinuity(gap)
    salt = secrets.token_hex(32)
    allowed = set(HistoricalObservation.__dataclass_fields__) - {
        "match_key",
        "cache_key",
    }
    with_airflow = any(row.get("role") in AIRFLOW_ROLES for row in rows)
    if not with_airflow:
        allowed.discard("setting_support")
    base = min((row["collected_at"] for row in rows), default=None)
    if base is None:
        base = min((gap["start"] for gap in discontinuities or []), default=None)
    anchor = datetime.fromisoformat(base) if base else None
    gaps = []
    for gap in discontinuities or []:
        # Internal store validation precedes this pure serialization boundary.
        item = dict(gap)
        if anonymize:
            item["source_id"] = digest([salt, "source_id", item["source_id"]])[:24]
        if relative_time and anchor:
            for key in ("start", "end"):
                item[key] = (datetime.fromisoformat(item[key]) - anchor).total_seconds()
        gaps.append(item)
    output = []
    for row in rows:
        validate_record(row)
        row = record_defaults(row)
        record = {key: row[key] for key in sorted(allowed) if key in row}
        record["effective_at"] = HistoricalObservation(**row).effective_at
        record["value"] = export_airflow_value(
            row["role"], row["value"], salt if anonymize else None
        )
        if anonymize:
            for key in (
                "source_id",
                "heater_id",
                "zone_id",
                "group_id",
                "observation_id",
                "binding_id",
                "occurrence_id",
            ):
                if record.get(key) is not None:
                    record[key] = digest([salt, key, record[key]])[:24]
        if relative_time and anchor:
            for key in (
                "reported_at",
                "collected_at",
                "physical_measurement_at",
                "source_recorded_at",
                "effective_at",
                "event_at",
                "binding_started_at",
                "recorder_confirmed_at",
                "confirmation_collected_at",
            ):
                if record[key] is not None:
                    record[key] = (
                        datetime.fromisoformat(record[key]) - anchor
                    ).total_seconds()
        output.append(record)
    if format == "json":
        result = json.dumps(
            {
                "schema_version": SCHEMA_VERSION,
                "anonymized": anonymize,
                "time_basis": "relative_seconds" if relative_time else "utc",
                "privacy": "thermal_patterns_may_identify_habits",
                "format_revision": 3,
                "discontinuities": gaps,
                "observations": output,
            },
            allow_nan=False,
            separators=(",", ":"),
        )
    else:
        stream = io.StringIO(newline="")
        writer = csv.DictWriter(
            stream,
            fieldnames=sorted(
                allowed
                | {"effective_at", "record_type", "start", "end", "reason", "count"}
            ),
        )
        writer.writeheader()
        for row in output:
            row = {"record_type": "observation", **row}
            writer.writerow({key: csv_value(value) for key, value in row.items()})
        for gap in gaps:
            writer.writerow({"record_type": "discontinuity", **gap})
        result = stream.getvalue()
    if len(result.encode()) > MAX_EXPORT_BYTES:
        raise ValueError("export_too_large")
    return result
