"""Bounded, declarative climate settings, independent of HA and storage."""

import unicodedata

MODE_OPTIONS = {
    "fan_mode": "fan_modes",
    "swing_mode": "swing_modes",
    "swing_horizontal_mode": "swing_horizontal_modes",
}
OPTION_ROLES = frozenset(MODE_OPTIONS.values())
AIRFLOW_ROLES = (*MODE_OPTIONS, *MODE_OPTIONS.values())
SUPPORT_STATES = ("supported", "unsupported", "unknown", "invalid")
MAX_OPTIONS = 16
QUEUE_PER_ROLE = 16
QUEUE_LIMIT = QUEUE_PER_ROLE * len(AIRFLOW_ROLES)
RAW_PER_ROLE = 128
TRANSITIONS_PER_ROLE = 512
GAP_LIMIT = 96
LOSS_RECEIPT_LIMIT = 256
_COMMON_LABELS = frozenset(
    ("auto", "low", "medium", "high", "on", "off", "vertical", "horizontal", "both")
)


def valid_mode(value):
    """Accept an opaque, bounded mode label, never a measurement or HA sentinel."""
    # Ignore arbitrary objects and paths/formulas. Bound UTF-8 bytes without
    # normalizing case, accents or the vendor's spelling.
    return (
        isinstance(value, str)
        and 0 < len(value) <= 32
        and value[0].isalnum()
        and value[-1] != " "
        and all(
            char.isalnum()
            or char in " _+-"
            or unicodedata.category(char).startswith("M")
            for char in value
        )
        and len(value.encode()) <= 32
        and value.lower() not in ("unknown", "unavailable")
    )


def mode_options(value):
    """Canonicalize membership, not spelling; reject an entire malformed list."""
    if (
        isinstance(value, (list, tuple))
        and len(value) <= MAX_OPTIONS
        and all(valid_mode(item) for item in value)
    ):
        return tuple(sorted(set(value)))
    return None


def private_mode(label):
    """Nonstandard labels may identify an installation or a manufacturer."""
    return label not in _COMMON_LABELS
