"""Deterministic normalization and quality; no HA dependency or actuator."""

import math
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum

from .const import DEFAULT_MAX_AGE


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

    value: float | str | None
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

    @property
    def usable(self) -> bool:
        """Usable for observation, not necessarily as a thermal reference."""
        return self.quality == Quality.VALID

    @property
    def reference_eligible(self) -> bool:
        """A data gate only; this does NOT certify a physical measurement."""
        return (
            self.usable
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
        ) != (
            previous.assumed_state,
            previous.provenance,
            previous.metadata_valid,
            previous.numeric_valid,
            previous.source_identity,
        ):
            changed.add("provenance")
        return frozenset(changed)

    def health(self) -> dict[str, object]:
        """Stable, allowlisted health fields, even when the number is missing."""
        return {
            "quality": self.quality.value,
            "availability": self.availability.value,
            "freshness": self.freshness.value,
            "numeric_valid": self.numeric_valid,
            "metadata_valid": self.metadata_valid,
            "assumed_state": self.assumed_state,
            "reference_eligible": self.reference_eligible,
            "reported_at": self.reported_at.isoformat() if self.reported_at else None,
            "provenance": self.provenance,
            "physical_measurement_at": None,
            "source_identity": self.source_identity.value,
        }


def finite_number(value: object) -> float | None:
    """Reject booleans, nonfinite numbers and composite values."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        result = float(value)
    except (ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def effective_max_age(value: object) -> float:
    """Use the same validated threshold for collection and diagnostics."""
    number = finite_number(value)
    return number if number is not None and 60 <= number <= 86400 else DEFAULT_MAX_AGE


def normalize(value: object, kind: str, unit: str | None) -> float | None:
    """Convert explicit temperature/power units, with broad sanity bounds."""
    number = finite_number(value)
    if number is None:
        return None
    if kind == "power":
        if unit not in ("W", "kW"):
            return None
        number *= 1000 if unit == "kW" else 1
        return number if math.isfinite(number) and number >= 0 else None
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
    freshness = (
        Freshness.UNKNOWN
        if age is None
        else Freshness.FUTURE
        if age < 0
        else Freshness.STALE
        if age > max_age
        else Freshness.FRESH
    )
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
        elif freshness == Freshness.UNKNOWN:
            quality = Quality.UNKNOWN
        elif freshness == Freshness.FUTURE:
            quality = Quality.INVALID
        elif freshness == Freshness.STALE:
            quality = Quality.STALE
    return Sample(
        normalized,
        None if kind == "state" else ("W" if kind == "power" else "°C"),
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
    )
