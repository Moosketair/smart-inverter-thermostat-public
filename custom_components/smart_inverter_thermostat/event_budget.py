"""Bounded admission accounting for the HA delivery recognition cache.

HA Event is not weak-referenceable in 2026.11.1. Keep only a detached receipt
of the delivery. Its admission weight estimates the inspectable event data,
not the memory retained by the receipt.
"""

import sys
from datetime import datetime
from enum import Enum
from types import MappingProxyType

from homeassistant.core import Context, Event, State
from homeassistant.helpers.json import json_fragment
from homeassistant.util.event_type import EventType
from homeassistant.util.read_only_dict import ReadOnlyDict

MAX_EVENT_BYTES = 16 * 1024
MAX_EVENT_NODES = 256
MAX_CACHE_BYTES = 32 * 1024 * 1024
REJECTION_REASONS = ("bytes", "nodes", "unsupported_type")

type DeliveryKey = tuple[int, int, datetime]


def delivery_key(event: Event) -> DeliveryKey:
    """Recognize the native Event instance without pinning its mutable graph.

    HA caches a fresh UTC datetime on each Event, even for identical times.
    Keep that object alive so recycling an Event address cannot match a later
    native delivery. Neither the State, context, nor serialized data is held.
    """
    stamp = event.time_fired
    return id(event), id(stamp), stamp


def admission_weight(event):
    """Inspect only a bounded known graph, never serialize arbitrary attributes."""
    pending = [(event, False)]
    seen = set()
    total = 0
    while pending:
        value, ha_cache = pending.pop()
        identity = (id(value), ha_cache)
        if identity in seen:
            continue
        seen.add(identity)
        if len(seen) > MAX_EVENT_NODES:
            return None, "nodes"
        kind = type(value)
        if value is None or kind in (str, EventType, int, float, bool, bytes):
            children = ()
        elif isinstance(value, datetime):
            children = ()  # HA UTC timestamps; their shared timezone is constant.
        elif isinstance(value, Enum):
            children = (value.value,)
        elif kind in (dict, ReadOnlyDict, MappingProxyType):
            if len(value) * 2 + len(pending) > MAX_EVENT_NODES:
                return None, "nodes"
            for key, item in value.items():
                pending.append((key, False))
                # HA's own lazy serialization can hold an opaque bytes object.
                # Only the receipt is retained, so we need not unpack or copy it.
                if not (
                    ha_cache
                    and type(key) is str
                    and key == "json_fragment"
                    and type(item) is json_fragment
                ):
                    pending.append((item, False))
            children = ()
        elif kind in (list, tuple, set, frozenset):
            if len(value) + len(pending) > MAX_EVENT_NODES:
                return None, "nodes"
            children = value
        elif kind is Event:
            children = (
                value.data,
                value.context,
                value.event_type,
                value.origin,
                value.time_fired_timestamp,
            )
        elif kind is Context:
            children = (
                value.id,
                value.user_id,
                value.parent_id,
                value.origin_event,
            )
        elif kind is State:
            children = (
                value.attributes,
                value.context,
                value.domain,
                value.entity_id,
                value.last_changed,
                value.last_reported,
                value.last_updated,
                value.last_updated_timestamp,
                value.object_id,
                value.state,
                value.state_info,
            )
        else:
            return None, "unsupported_type"
        total += sys.getsizeof(value)
        if total > MAX_EVENT_BYTES:
            return None, "bytes"
        pending.extend((child, False) for child in children)
        if kind in (Event, Context, State):
            pending.append((value._cache, True))
    return total, None
