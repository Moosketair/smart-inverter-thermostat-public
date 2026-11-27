"""Bounded admission accounting for the HA delivery recognition cache.

HA Event is not weak-referenceable in 2026.11.1. Unknown object graphs are not
retained. This measures reachable instance data, not shared Python class code.
"""

import sys
from datetime import datetime
from enum import Enum
from types import MappingProxyType

from homeassistant.core import Context, Event, State
from homeassistant.util.event_type import EventType
from homeassistant.util.read_only_dict import ReadOnlyDict

MAX_EVENT_BYTES = 16 * 1024
MAX_EVENT_NODES = 256
MAX_CACHE_BYTES = 32 * 1024 * 1024


def retained_size(event):
    """Inspect only a bounded known graph, never serialize arbitrary attributes."""
    pending = [event]
    seen = set()
    total = 0
    while pending:
        value = pending.pop()
        identity = id(value)
        if identity in seen:
            continue
        seen.add(identity)
        if len(seen) > MAX_EVENT_NODES:
            return None
        kind = type(value)
        if value is None or kind in (str, EventType, int, float, bool, bytes):
            children = ()
        elif isinstance(value, datetime):
            children = ()  # HA UTC timestamps; their shared timezone is constant.
        elif isinstance(value, Enum):
            children = (value.value,)
        elif kind in (dict, ReadOnlyDict, MappingProxyType):
            if len(value) * 2 + len(pending) > MAX_EVENT_NODES:
                return None
            children = (part for pair in value.items() for part in pair)
        elif kind in (list, tuple, set, frozenset):
            if len(value) + len(pending) > MAX_EVENT_NODES:
                return None
            children = value
        elif kind is Event:
            children = (
                value.data,
                value.context,
                value.event_type,
                value.origin,
                value.time_fired_timestamp,
                value._cache,
            )
        elif kind is Context:
            children = (
                value.id,
                value.user_id,
                value.parent_id,
                value.origin_event,
                value._cache,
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
                value._cache,
            )
        else:
            return None
        total += sys.getsizeof(value)
        if total > MAX_EVENT_BYTES:
            return None
        pending.extend(children)
    return total
