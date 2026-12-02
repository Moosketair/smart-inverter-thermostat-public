"""Bounded Recorder traversal evidence, independent of HA and retention policy."""

import json
from datetime import datetime, timedelta

from .history import utc

CHECKPOINT_VERSION = 2
MAX_INTERVALS = 64
MAX_PAGE_RECEIPTS = 256 * 6
RECEIPTS = "pending_receipts"
STATES = {"unqueried", "queried", "committed", "unknown"}


class CoverageLimit(ValueError):
    """Keep existing evidence instead of truncating an overfull partition."""


def coverage_marker(run, name):
    """An inherited cursor alone proves no coverage."""
    return {
        "checkpoint_version": CHECKPOINT_VERSION,
        "name": name,
        "start": run["start"],
        "end": run["end"],
        "generation": run["generation"],
        "coverage": "queried_state_changes_not_complete_history",
        "cursor": run["start"],
        "queried_until": run["start"],
        "intervals": [[run["start"], run["end"], "unqueried"]],
    }


def prefixes(intervals, start):
    committed = queried = start
    for left, right, state in intervals:
        if left == committed and state == "committed":
            committed = right
        if left == queried and state in ("queried", "committed"):
            queried = right
    return committed, queried


def convert_legacy(marker, previous):
    """A movable old cursor proves nothing; preserve explicit query evidence."""
    marker = {
        **marker,
        "intervals": [[marker["start"], marker["end"], "unknown"]],
    }
    # B.1.1's queried_until > cursor attests this pending page, not a
    # committed prefix possibly inherited from B.1's retention-skipping cursor.
    cursor, queried = previous["cursor"], previous.get("queried_until")
    if queried is not None and marker["start"] <= cursor < queried <= marker["end"]:
        marker = mark_interval(marker, cursor, queried, "queried")
    validate_coverage(marker)
    return marker


def validate_coverage(marker):
    if type(marker["checkpoint_version"]) is not int or (
        marker["checkpoint_version"] != CHECKPOINT_VERSION
    ):
        raise ValueError("unknown_coverage_version")
    intervals = marker["intervals"]
    if not isinstance(intervals, list) or not 1 <= len(intervals) <= MAX_INTERVALS:
        raise ValueError("coverage_interval_limit")
    previous = marker["start"]
    for interval in intervals:
        if not isinstance(interval, list) or len(interval) != 3:
            raise ValueError("invalid_coverage_interval")
        left, right, state = interval
        if (
            left != previous
            or not left < right <= marker["end"]
            or utc(datetime.fromisoformat(left)) != left
            or utc(datetime.fromisoformat(right)) != right
            or state not in STATES
        ):
            raise ValueError("invalid_coverage_interval")
        previous = right
    if previous != marker["end"] or prefixes(intervals, marker["start"]) != (
        marker["cursor"],
        marker["queried_until"],
    ):
        raise ValueError("invalid_coverage_prefix")
    receipts = marker.get(RECEIPTS, {})
    if not isinstance(receipts, dict) or len(receipts) > MAX_PAGE_RECEIPTS:
        raise ValueError("import_receipt_limit")
    queried = [
        (left, right)
        for left, right, state in intervals
        if state in ("queried", "committed")
    ]
    for identifier, stamp in receipts.items():
        if (
            len(identifier) != 64
            or set(identifier) - set("0123456789abcdef")
            or not isinstance(stamp, str)
            or utc(datetime.fromisoformat(stamp)) != stamp
            or not any(left <= stamp < right for left, right in queried)
        ):
            raise ValueError("invalid_import_receipt")


def acknowledge_batch(marker, batch):
    """Keep row IDs, never values, until the coverage checkpoint is submitted."""
    receipts = dict(marker.get(RECEIPTS, {}))
    for row in batch:
        if (
            row.observation_id in receipts
            and receipts[row.observation_id] != row.source_recorded_at
        ):
            raise ValueError("inconsistent_import_receipt")
        receipts[row.observation_id] = row.source_recorded_at
    if len(receipts) > MAX_PAGE_RECEIPTS:
        raise CoverageLimit("import_receipt_limit")
    return {**marker, RECEIPTS: receipts}


def encode_source_checkpoint(marker):
    """Canonical representation whether writing a batch or restoring a page."""
    return json.dumps(marker, separators=(",", ":"))


def mark_interval(marker, start, end, state):
    """Split/coalesce a partition without discarding previously queried evidence."""
    result = []
    for left, right, prior in marker["intervals"]:
        points = sorted(
            {left, right, max(left, min(right, start)), max(left, min(right, end))}
        )
        for a, b in zip(points, points[1:], strict=False):
            selected = state if start <= a and b <= end else prior
            # A retry cannot turn a committed page into a merely queried page.
            if prior == "committed":
                selected = prior
            if result and result[-1][1] == a and result[-1][2] == selected:
                result[-1][1] = b
            else:
                result.append([a, b, selected])
    if len(result) > MAX_INTERVALS:
        raise CoverageLimit("coverage_interval_limit")
    cursor, queried = prefixes(result, marker["start"])
    updated = {
        **marker,
        "intervals": result,
        "cursor": cursor,
        "queried_until": queried,
    }
    if state == "committed" and RECEIPTS in updated:
        remaining = {
            identifier: stamp
            for identifier, stamp in updated.pop(RECEIPTS).items()
            if not start <= stamp < end
        }
        if remaining:
            updated[RECEIPTS] = remaining
    return updated


def next_interval(marker, cutoff, *, include_committed=False):
    """Find still-relevant work; expiration never moves the committed prefix."""
    for left, right, state in marker["intervals"]:
        start = max(left, cutoff)
        if (state != "committed" or include_committed) and start < right:
            begin = datetime.fromisoformat(start)
            return begin, min(datetime.fromisoformat(right), begin + timedelta(hours=1))
    return None


def classified_intervals(marker, cutoff):
    """Expiration is an orthogonal view, not a rewrite of past interrogation."""
    result = []
    for left, right, state in marker["intervals"]:
        expired = min(right, cutoff)
        if left < expired:
            result.append(
                [
                    left,
                    expired,
                    "expired_" + ("uncommitted" if state == "queried" else state),
                ]
            )
        if max(left, cutoff) < right:
            result.append([max(left, cutoff), right, state])
    return result
