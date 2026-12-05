"""Runtime presentation policy. Neither this view nor its value is a sample."""

from dataclasses import dataclass
from enum import StrEnum

from .observation import Availability, Freshness, Quality, Sample, SourceIdentity

CONTEXT_TEMPERATURES = frozenset(("room", "outdoor"))


class ReadingStatus(StrEnum):
    RECENT_HA_REPORT = "recent_ha_report"
    LAST_KNOWN = "last_known"
    NO_REPORT = "no_report"
    STALE = "stale"
    DECLARED = "declared"
    ASSUMED = "assumed"
    UNAVAILABLE = "unavailable"
    INVALID = "invalid"
    IDENTITY_UNCERTAIN = "identity_uncertain"
    RESTORED = "restored"
    MISSING = "missing"


@dataclass(frozen=True, slots=True)
class SourceView:
    status: ReadingStatus
    value: float | str | tuple[str, ...] | None = None


def source_view(role: str, sample: Sample) -> SourceView:
    """Keep availability, report quality and permission to display distinct."""
    identity = sample.source_identity
    if identity not in (
        SourceIdentity.REGISTRY_VERIFIED,
        SourceIdentity.ENTITY_ID_ONLY,
    ):
        return SourceView(ReadingStatus.IDENTITY_UNCERTAIN)
    if sample.availability in (Availability.UNAVAILABLE, Availability.UNKNOWN):
        return SourceView(ReadingStatus.UNAVAILABLE)
    if sample.restored:
        return SourceView(ReadingStatus.RESTORED)
    if sample.quality == Quality.INVALID:
        return SourceView(ReadingStatus.INVALID)
    if sample.value is None:
        return SourceView(ReadingStatus.MISSING)

    if sample.persistent_setpoint:
        if sample.assumed_state:
            return SourceView(ReadingStatus.ASSUMED)
        if sample.displayable:
            status = (
                ReadingStatus.DECLARED
                if identity == SourceIdentity.REGISTRY_VERIFIED
                else ReadingStatus.IDENTITY_UNCERTAIN
            )
            return SourceView(status, sample.value)
        return SourceView(ReadingStatus.INVALID)

    # Only slow context temperatures can be displayed without current report
    # evidence. No grace period for observation or historical admission.
    stale = sample.freshness == Freshness.STALE
    context = role in CONTEXT_TEMPERATURES and sample.numeric_valid is True
    display = sample.usable or (context and not sample.assumed_state)
    if sample.assumed_state:
        status = ReadingStatus.ASSUMED
    elif sample.usable:
        status = (
            ReadingStatus.RECENT_HA_REPORT
            if identity == SourceIdentity.REGISTRY_VERIFIED
            else ReadingStatus.IDENTITY_UNCERTAIN
        )
    elif stale:
        status = ReadingStatus.LAST_KNOWN if context else ReadingStatus.STALE
    else:
        status = ReadingStatus.NO_REPORT
    return SourceView(status, sample.value if display else None)
