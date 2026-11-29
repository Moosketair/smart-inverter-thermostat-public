"""Bounded, durable exclusion evidence; never an event identity database."""

from datetime import datetime

from .const import SOURCE_FIELDS
from .heaters import HEATER_FIELDS
from .history import digest, utc

GUARD_STATES = {"ready", "legacy_unknown", "interrupted_unknown"}


def validate_guard(marker):
    """Reject malformed evidence instead of resetting it to an empty horizon."""
    if (
        not isinstance(marker, dict)
        or set(marker) != {"version", "state", "watermarks", "scope"}
        or type(marker["version"]) is not int
        or marker["version"] != 1
        or marker["state"] not in GUARD_STATES
        or not isinstance(marker["watermarks"], dict)
        or set(marker["watermarks"]) - {*SOURCE_FIELDS, *HEATER_FIELDS, "unscoped"}
        or not isinstance(marker["scope"], str)
        or len(marker["scope"]) != 64
        or set(marker["scope"]) - set("0123456789abcdef")
    ):
        raise ValueError("invalid_delivery_guard")
    for stamp in marker["watermarks"].values():
        if not isinstance(stamp, str) or utc(datetime.fromisoformat(stamp)) != stamp:
            raise ValueError("invalid_delivery_watermark")


class DeliveryGuard:
    """Bounded field horizons plus one fallback, independent of row retention."""

    def __init__(self, scope=None):
        self.state = "restoring"
        self.scope = digest(scope)
        self.watermarks = {}
        self.excluded = {}

    def remember(self, field, stamp):
        self.watermarks[field] = max(self.watermarks.get(field, stamp), stamp)

    def retire(self):
        # Losing object recognition cannot create evidence. Include even cached
        # deliveries: later reports remain admissible, equal dates are ambiguous.
        self.excluded = dict(self.watermarks)

    def unscoped(self):
        """Changed attribution cannot transfer old evidence to a new role."""
        if self.watermarks:
            self.remember("unscoped", max(self.watermarks.values()))
        self.retire()

    def restore(self, previous, *, has_history):
        if self.state != "restoring":
            return  # Same-runtime recovery retains all in-memory deliveries.
        saved = previous.get("delivery_guard") if previous else None
        if saved is not None:
            validate_guard(saved)
            for field, stamp in saved["watermarks"].items():
                self.remember(field, datetime.fromisoformat(stamp))
            if saved["scope"] != self.scope:
                self.unscoped()
            self.state = saved["state"]
            if self.state == "ready" and not previous["clean"]:
                self.state = "interrupted_unknown"
        else:
            self.state = "legacy_unknown" if previous or has_history else "ready"
        # Also exclude events received while opening was unavailable.
        self.retire()

    def allows(self, field, stamp):
        return self.state == "ready" and not self.excludes(field, stamp)

    def excludes(self, field, stamp):
        """Known horizons can also disqualify a view without granting it proof."""
        return (field in self.excluded and stamp <= self.excluded[field]) or (
            "unscoped" in self.watermarks and stamp <= self.watermarks["unscoped"]
        )

    def checkpoint(self):
        return {
            "version": 1,
            "state": self.state,
            "scope": self.scope,
            "watermarks": {
                field: utc(stamp) for field, stamp in self.watermarks.items()
            },
        }
