"""Bounded proof for the counted portion of one active auxiliary bridge."""

import math
from datetime import UTC, datetime, timedelta
from decimal import Decimal

VERSION = 1
MAX_PARTS = 8
MAX_TAIL_BYTES = 4096
US = 1_000_000
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# Reserved bits in the SQLite auxiliary aggregate interruption count.
GAP_UNCERTAIN = 1 << 48
SATURATED = 1 << 49
FLAGS = GAP_UNCERTAIN | SATURATED


def ticks(stamp):
    delta = datetime.fromisoformat(stamp) - EPOCH
    return (delta.days * 86400 + delta.seconds) * US + delta.microseconds


def stamp(at):
    return (EPOCH + timedelta(microseconds=at)).isoformat()


def validity_us(seconds):
    """Quantize the declared seconds once, rounding down to a whole tick."""
    if type(seconds) is int:
        return seconds * US
    numerator, denominator = Decimal(str(seconds)).as_integer_ratio()
    return numerator * US // denominator


def endpoint(when, order, seq, valid_us):
    return [[ticks(when), order, seq], valid_us]


def supports(a, b, limit):
    return 0 < b[0][0] - a[0][0] <= min(a[1], b[1], limit)


def extent(pair, edge):
    left, right = pair
    return left[0][0], min(right[0][0], edge)


def projection(proof, edge, value):
    """Recompute from positive durations, never subtract a rounded product."""
    span = sum(end - start for start, end in bounds(proof["parts"], edge))
    return (
        (proof["base_us"] + span) / US,
        math.fsum((proof["base_ws"], value * (span / US))),
    )


def bounds(parts, edge):
    return [extent(pair, edge) for pair in parts]


def refine(parts, event, same_dimension, same_value, edge, limit):
    """Refine only the existing support; an already removed part stays gone."""
    key = event[0]
    for index, (left, right) in enumerate(parts):
        if not left[0] < key < right[0]:
            continue
        replacement = []
        a, b = extent((left, right), edge)
        cut = min(key[0], edge)
        keep_left = same_dimension and supports(left, event, limit)
        keep_right = same_dimension and same_value and supports(event, right, limit)
        if keep_left and a < cut:
            replacement.append([left, event])
        if keep_right and cut < b:
            replacement.append([event, right])
        removed = [
            (start, end)
            for keep, start, end in ((keep_left, a, cut), (keep_right, cut, b))
            if not keep and start < end
        ]
        return parts[:index] + replacement + parts[index + 1 :], removed
    return parts, []


def interrupt(parts, start, end, edge):
    kept, removed = [], []
    for pair in parts:
        left, right = pair
        if left[0][0] <= end and right[0][0] >= start:
            removed.append(extent(pair, edge))
        else:
            kept.append(pair)
    return kept, removed


def check_endpoint(item, limit_ticks):
    if (
        not isinstance(item, list)
        or len(item) != 2
        or not isinstance(item[0], list)
        or len(item[0]) != 3
        or any(type(n) is not int for n in (*item[0], item[1]))
        or not -62135596800 * US <= item[0][0] < 253402300800 * US
        or not 0 <= item[0][1] < 2**63
        or not 0 < item[0][2] < 2**63
        or not 0 <= item[1] <= limit_ticks
    ):
        raise ValueError("invalid_heater_endpoint")
