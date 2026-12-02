"""Deterministic normalization and quality; no HA dependency or actuator."""

import math
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum

from .const import (
    CONF_MAX_AGE,
    CONF_SOURCE_MAX_AGES,
    DEFAULT_MAX_AGE,
    MAX_MAX_AGE,
    MIN_MAX_AGE,
    SOURCE_MAX_AGE_DEFAULTS,
)

# Auxiliary appliance sanity cap, not a claim about rated or thermal power.
MAX_HEATER_POWER_W = 1_000_000


class Quality(StrEnum):
    """Quality of a reported value, not proof of physical communication."""

    VALID = "valid"
    STALE = "stale"
    MISSING = "missing"
    UNAVAILABLE = "unavailable"
    UNKNOWN = "unknown"
    INVALID = "invalid"


class Availability(StrEnum):
    """Availability is independent of numeric validity and report age."""

    AVAILABLE = "available"
    MISSING = "missing"
    UNKNOWN = "unknown"
    UNAVAILABLE = "unavailable"


class Freshness(StrEnum):
    """Age of a HA report, never a physical measurement."""

    FRESH = "fresh"
    STALE = "stale"
    UNKNOWN = "unknown"
    FUTURE = "future"


class SourceIdentity(StrEnum):
    """Registry association, not proof of physical sensor identity."""

    NOT_CHECKED = "not_checked"
    REGISTRY_VERIFIED = "registry_verified"
    ENTITY_ID_ONLY = "entity_id_only"
    REGISTRY_MISSING = "registry_missing"
    REGISTRY_UNEXPECTED = "registry_unexpected"
    REBIND_PENDING = "rebind_pending"


@dataclass(frozen=True, slots=True)
class Sample:
    """A view of one HA report; snapshot time does not renew report time."""

    value: float | str | tuple[str, ...] | None
    unit: str | None
    quality: Quality
    reported_at: datetime | None
    # Evaluation time/age must not turn every clock tick into a new report.
    observed_at: datetime = field(compare=False)
    age_seconds: float | None = field(compare=False)
    provenance: str = "ha_report"
    physical_measurement_at: None = None
    availability: Availability = Availability.AVAILABLE
    freshness: Freshness = Freshness.UNKNOWN
    numeric_valid: bool | None = None
    metadata_valid: bool = True
    assumed_state: bool | None = None
    source_identity: SourceIdentity = SourceIdentity.NOT_CHECKED
    restored: bool = False
    supplementary: bool = False
    attribute_status: str | None = None
    setting_support: str | None = None
    persistent_setpoint: bool = False

    @property
    def usable(self) -> bool:
        """Usable for observation, not necessarily as a thermal reference."""
        return self.quality == Quality.VALID

    @property
    def declaration_status(self) -> str | None:
        """A current HA setting is not an independent observation or report."""
        if not self.persistent_setpoint:
            return None
        if self.availability != Availability.AVAILABLE:
            return self.availability.value
        if self.restored:
            return "restored"
        if self.assumed_state:
            return "assumed"
        if not self.metadata_valid or self.numeric_valid is not True:
            return "invalid"
        if self.source_identity == SourceIdentity.REGISTRY_VERIFIED:
            return "valid"
        if self.source_identity == SourceIdentity.ENTITY_ID_ONLY:
            return "provisional"
        return "identity_unverified"

    @property
    def displayable(self) -> bool:
        """Display a declared setting without granting physical report evidence."""
        if self.persistent_setpoint:
            return self.declaration_status in ("valid", "provisional")
        return self.usable

    @property
    def reference_eligible(self) -> bool:
        """A data gate only; this does NOT certify a physical measurement."""
        return (
            self.usable
            and not self.supplementary
            and self.numeric_valid is True
            and self.metadata_valid
            and self.assumed_state is not True
            and self.source_identity == SourceIdentity.REGISTRY_VERIFIED
        )

    def report_age(self, now: datetime) -> float | None:
        """Compute age on demand without publishing a changing state attribute."""
        return (now - self.reported_at).total_seconds() if self.reported_at else None

    def changes_from(self, previous: "Sample") -> frozenset[str]:
        """Describe a view change, not an exhaustive event/history stream."""
        changed = set()
        if (self.value, self.unit) != (previous.value, previous.unit):
            changed.add("value")
        if self.reported_at is not None and self.reported_at != previous.reported_at:
            changed.add("report")
        if (self.quality, self.freshness) != (previous.quality, previous.freshness):
            changed.add("quality")
        if self.availability != previous.availability:
            changed.add("availability")
        if (
            self.assumed_state,
            self.provenance,
            self.metadata_valid,
            self.numeric_valid,
            self.source_identity,
            self.attribute_status,
            self.setting_support,
            self.persistent_setpoint,
            self.restored,
        ) != (
            previous.assumed_state,
            previous.provenance,
            previous.metadata_valid,
            previous.numeric_valid,
            previous.source_identity,
            previous.attribute_status,
            previous.setting_support,
            previous.persistent_setpoint,
            previous.restored,
        ):
            changed.add("provenance")
        return frozenset(changed)

    def health(self) -> dict[str, object]:
        """Stable, allowlisted health fields, even when the number is missing."""
        declaration = self.declaration_status
        return {
            **(
                {
                    "declaration_status": declaration,
                    "declaration_provenance": (
                        None
                        if self.value is None
                        else "ha_restored_state"
                        if self.restored
                        else "ha_current_state"
                    ),
                }
                if declaration is not None
                else {}
            ),
            **(
                {"attribute_status": self.attribute_status}
                if self.attribute_status
                else {}
            ),
            **(
                {"setting_support": self.setting_support}
                if self.setting_support is not None
                else {}
            ),
            "quality": self.quality.value,
            "availability": self.availability.value,
            "freshness": self.freshness.value,
            "numeric_valid": self.numeric_valid,
            "metadata_valid": self.metadata_valid,
            "assumed_state": self.assumed_state,
            "reference_eligible": self.reference_eligible,
            "observation_admissible": self.usable,
            "reference_exclusion": self.reference_exclusion,
            "reported_at": self.reported_at.isoformat() if self.reported_at else None,
            "provenance": self.provenance if self.reported_at else "ha_cached_state",
            "restored": self.restored,
            "physical_measurement_at": None,
            "source_identity": self.source_identity.value,
        }

    @property
    def reference_exclusion(self) -> str | None:
        """A stable primary reason, not a diagnosis of the physical device."""
        if self.source_identity in (
            SourceIdentity.REGISTRY_MISSING,
            SourceIdentity.REGISTRY_UNEXPECTED,
            SourceIdentity.REBIND_PENDING,
        ):
            return self.source_identity.value
        if not self.usable:
            if self.restored and self.availability == Availability.AVAILABLE:
                return "restored_without_report"
            if self.availability == Availability.AVAILABLE:
                if not self.metadata_valid:
                    return "invalid_metadata"
                if self.numeric_valid is False:
                    return "invalid_value"
                if self.freshness == Freshness.FUTURE:
                    return "future_report"
                if self.quality == Quality.UNKNOWN:
                    return "no_relevant_report"
            return self.quality.value
        if self.supplementary:
            return "supplementary_heater"
        if self.numeric_valid is not True:
            return "not_numeric"
        if self.assumed_state is True:
            return "assumed_state"
        if self.source_identity != SourceIdentity.REGISTRY_VERIFIED:
            return self.source_identity.value
        return None

    def with_report(self, report: datetime | None, max_age: float) -> "Sample":
        """Evaluate a normalized value against an independently selected HA date."""
        age = (self.observed_at - report).total_seconds() if report else None
        freshness = _freshness(age, max_age)
        return replace(
            self,
            reported_at=report,
            age_seconds=age,
            freshness=freshness,
            quality=_report_quality(freshness)
            if self.availability == Availability.AVAILABLE
            and self.metadata_valid
            and self.value is not None
            else self.quality,
        )


def _freshness(age: float | None, max_age: float) -> Freshness:
    if age is None:
        return Freshness.UNKNOWN
    if age < 0:
        return Freshness.FUTURE
    return Freshness.STALE if age > max_age else Freshness.FRESH


def _report_quality(freshness: Freshness) -> Quality:
    return {
        Freshness.UNKNOWN: Quality.UNKNOWN,
        Freshness.FUTURE: Quality.INVALID,
        Freshness.STALE: Quality.STALE,
        Freshness.FRESH: Quality.VALID,
    }[freshness]


def finite_number(value: object) -> float | None:
    """Reject booleans, nonfinite numbers and composite values."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        result = float(value)
    except (ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def valid_max_age(value: object) -> float | None:
    """Shared validation for native options and persisted values."""
    number = finite_number(value)
    return (
        number if number is not None and MIN_MAX_AGE <= number <= MAX_MAX_AGE else None
    )


def effective_max_age(value: object) -> float:
    """Fallback used for alpha.1 values, including malformed persisted settings."""
    return valid_max_age(value) or DEFAULT_MAX_AGE


def source_max_ages(data: Mapping, options: Mapping) -> dict[str, float]:
    """Only configured roles; defensively read legacy alpha.1 before migration."""
    overrides = options.get(CONF_SOURCE_MAX_AGES)
    if not isinstance(overrides, Mapping):
        overrides = {}
    legacy = effective_max_age(data[CONF_MAX_AGE]) if CONF_MAX_AGE in data else None
    return {
        key: valid_max_age(overrides.get(key)) or legacy or default
        for key, default in SOURCE_MAX_AGE_DEFAULTS.items()
        if data.get(key)
    }


def normalize(value: object, kind: str, unit: str | None) -> float | None:
    """Convert explicit temperature/power units, with broad sanity bounds."""
    number = finite_number(value)
    if number is None:
        return None
    if kind in ("power", "heater_power"):
        if unit not in ("W", "kW"):
            return None
        number *= 1000 if unit == "kW" else 1
        limit = MAX_HEATER_POWER_W if kind == "heater_power" else math.inf
        return number if math.isfinite(number) and 0 <= number <= limit else None
    if unit not in ("°C", "°F", "K"):
        return None
    if unit == "°F":
        number = (number - 32) * 5 / 9
    elif unit == "K":
        number -= 273.15
    limits = {
        "room": (-50, 70),
        "outdoor": (-100, 70),
        "internal": (-50, 100),
        "setpoint": (-50, 100),
        "reference": (-50, 100),
        "heater_temperature": (-100, 1200),
    }
    low, high = limits[kind]
    return number if low <= number <= high else None


def make_sample(
    value: object,
    *,
    kind: str,
    unit: str | None,
    reported_at: datetime | None,
    now: datetime,
    max_age: float,
    state: str | None,
    metadata_valid: bool = True,
    assumed_state: object = None,
    source_identity: SourceIdentity = SourceIdentity.NOT_CHECKED,
    restored: bool = False,
    supplementary: bool = False,
) -> Sample:
    """Normalize a value and assess age using only the HA report timestamp."""
    if not math.isfinite(max_age) or max_age <= 0:
        raise ValueError("max_age must be finite and positive")
    quality = Quality.VALID
    normalized: float | str | None = None
    availability = (
        Availability.MISSING
        if state is None
        else Availability(state)
        if state in ("unknown", "unavailable")
        else Availability.AVAILABLE
    )
    numeric_valid = None
    assumption_valid = assumed_state is None or isinstance(assumed_state, bool)
    metadata_valid = metadata_valid and assumption_valid
    assumption = assumed_state if isinstance(assumed_state, bool) else None
    report_time = (
        reported_at
        if reported_at is not None and reported_at.utcoffset() is not None
        else None
    )
    age = (now - report_time).total_seconds() if report_time else None
    freshness = _freshness(age, max_age)
    if availability == Availability.AVAILABLE and kind != "state":
        numeric_valid = normalize(value, kind, unit) is not None
    if state is None:
        quality = Quality.MISSING
    elif state in ("unavailable", "unknown"):
        quality = Quality(state)
    elif not metadata_valid:
        quality = Quality.INVALID
    elif kind == "state":
        normalized = value if isinstance(value, str) else None
    else:
        normalized = normalize(value, kind, unit)
    if quality == Quality.VALID:
        if normalized is None:
            quality = Quality.MISSING if value is None else Quality.INVALID
        else:
            quality = _report_quality(freshness)
    return Sample(
        normalized,
        None
        if kind == "state"
        else ("W" if kind in ("power", "heater_power") else "°C"),
        quality,
        reported_at.astimezone(UTC)
        if reported_at and reported_at.utcoffset() is not None
        else None,
        now,
        age,
        availability=availability,
        freshness=freshness,
        numeric_valid=numeric_valid,
        metadata_valid=metadata_valid,
        assumed_state=assumption,
        source_identity=source_identity,
        restored=restored,
        supplementary=supplementary,
    )
