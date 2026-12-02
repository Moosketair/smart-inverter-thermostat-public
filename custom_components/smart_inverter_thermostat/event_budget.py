"""Bounded admission of the HA delivery envelope, not the provider graph."""

import sys
from datetime import UTC, datetime
from types import MappingProxyType

from homeassistant.const import EVENT_STATE_CHANGED, EVENT_STATE_REPORTED
from homeassistant.core import Event, State
from homeassistant.util.read_only_dict import ReadOnlyDict

MAX_EVENT_BYTES = 16 * 1024
MAX_EVENT_NODES = 256
MAX_CACHE_BYTES = 32 * 1024 * 1024
REJECTION_REASONS = (
    "bytes",
    "nodes",
    "unsupported_type",
    "invalid_envelope",
    "invalid_time",
)
_MISSING = object()
_MAPPINGS = (dict, ReadOnlyDict, MappingProxyType)

type DeliveryKey = tuple[int, int, datetime]


def delivery_key(event: Event) -> DeliveryKey:
    """Keep HA's UTC datetime alive to disambiguate recycled Event addresses."""
    stamp = event.time_fired
    return id(event), id(stamp), stamp


def receipt_bytes(receipt: DeliveryKey, occurrence: str) -> int:
    """Shallow receipt, two IDs, retained timestamp and occurrence string."""
    return sys.getsizeof(receipt) + sum(map(sys.getsizeof, (*receipt, occurrence)))


def exact_write(old, state) -> bool:
    """Native force_update reuses the very same attributes if they compare equal.

    Comparing two mappings again could walk arbitrary foreign subtrees. HA has
    already made that comparison before constructing a new State.
    """
    return (
        old is not None
        and state is not None
        and old.state == state.state
        and old.attributes is state.attributes
    )


def delivery_entity_id(event) -> str | None:
    """Read the routing key without inspecting the provider payload."""
    entity_id = event.data.get("entity_id") if type(event.data) in _MAPPINGS else None
    return entity_id if type(entity_id) is str else None


def admission_rejection(event, attributes_for):
    """Check only consumed fields; never traverse a Context or an HA cache."""
    if (
        type(event) is not Event
        or event.event_type not in (EVENT_STATE_CHANGED, EVENT_STATE_REPORTED)
        or type(event.data) not in _MAPPINGS
    ):
        return "invalid_envelope"
    data = event.data
    reported = event.event_type == EVENT_STATE_REPORTED
    keys = (
        {"entity_id", "last_reported", "old_last_reported", "new_state"}
        if reported
        else {"entity_id", "old_state", "new_state"}
    )
    if len(data) > MAX_EVENT_NODES:
        return "nodes"
    if not data.keys() <= keys or not {"entity_id", "new_state"} <= data.keys():
        return "invalid_envelope"
    entity_id = delivery_entity_id(event)
    if entity_id is None:
        return "invalid_envelope"
    if reported and (
        not isinstance(data.get("last_reported"), datetime)
        or data["last_reported"].tzinfo is not UTC
    ):
        return "invalid_envelope"
    consumed = [entity_id]
    for state in (data.get("old_state"), data["new_state"]):
        if state is None:
            continue
        if (
            type(state) is not State
            or state.entity_id != entity_id
            or not isinstance(state.state, str)
            or not isinstance(state.last_updated, datetime)
            or state.last_updated.tzinfo is not UTC
            or not isinstance(state.last_reported, datetime)
            or state.last_reported.tzinfo is not UTC
            or type(state.attributes) not in _MAPPINGS
        ):
            return "invalid_envelope"
        consumed.append(state.state)
        for name in attributes_for:
            value = state.attributes.get(name, _MISSING)
            if value is not _MISSING:
                consumed.append(value)
    if reported and data["new_state"] is None:
        return "invalid_envelope"
    if reported and (
        data["last_reported"] != event.time_fired
        or data["last_reported"] < data["new_state"].last_updated
    ):
        return "invalid_time"
    seen = set()
    total = 0
    while consumed:
        item = consumed.pop()
        if id(item) in seen:
            continue
        seen.add(id(item))
        if len(seen) > MAX_EVENT_NODES:
            return "nodes"
        if type(item) in (list, tuple):
            if len(seen) + len(consumed) + len(item) > MAX_EVENT_NODES:
                return "nodes"
            # Only flat lists participate in the role contract. A nested
            # container is malformed, not a new graph to inspect.
            if any(not isinstance(value, str) for value in item):
                return "unsupported_type"
            consumed.extend(item)
        elif item is not None and not isinstance(item, (str, int, float)):
            return "unsupported_type"
        total += sys.getsizeof(item)
        if total > MAX_EVENT_BYTES:
            return "bytes"
    return None
