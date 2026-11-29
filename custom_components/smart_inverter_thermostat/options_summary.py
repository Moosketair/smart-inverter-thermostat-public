"""Localized snapshots for native options; no import or storage decisions."""

from collections import Counter
from datetime import UTC, datetime, timedelta

from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.translation import async_get_translations

from .const import DOMAIN, SOURCE_FIELDS
from .history_store import MAX_BYTES


class SummaryText:
    def __init__(self, language, messages):
        self.french = language == "fr"
        self.messages = messages

    def __call__(self, key, **values):
        return self.messages[key].format(**values)

    def code(self, group, key):
        return self.messages.get(f"{group}_{key}", self.messages[f"{group}_other"])

    def number(self, value):
        if type(value) is not int or value < 0:
            return self("unknown")
        return f"{value:,}".replace(",", "\u202f" if self.french else ",")

    def decimal(self, value):
        return (
            f"{value:.2f}".rstrip("0")
            .rstrip(".")
            .replace(".", "," if self.french else ".")
        )

    def size(self, value):
        if type(value) is not int or value < 0:
            return self("unknown")
        if value and value < 1024 * 1024:
            return self("kib", value=self.decimal(value / 1024))
        return self("mib", value=self.decimal(value / (1024 * 1024)))

    def date(self, value):
        if (parsed := _date(value)) is None:
            return self("unknown")
        pattern = "%d/%m/%Y %H:%M:%S UTC" if self.french else "%Y-%m-%d %H:%M:%S UTC"
        return parsed.strftime(pattern)

    def span(self, start, end):
        left, right = _date(start), _date(end)
        if left is None or right is None or left > right:
            return self("unknown")
        return self("span", start=self.date(start), end=self.date(end))


async def async_summary_text(hass, user):
    """Options templates follow the frontend; expanded summaries use its saved locale."""
    language = hass.config.language or "en"
    if "frontend" in hass.config.components:
        from homeassistant.components.frontend.storage import async_user_store

        try:
            preferences = (await async_user_store(hass, user.id)).data.get("language")
        except (HomeAssistantError, OSError, ValueError):
            preferences = None
        if isinstance(preferences, dict) and isinstance(
            preferences.get("language"), str
        ):
            language = preferences["language"]
    language = "fr" if language.lower().partition("-")[0] == "fr" else "en"
    prefix = f"component.{DOMAIN}.common.summary_"
    resources = await async_get_translations(hass, language, "common", [DOMAIN])
    return SummaryText(
        language,
        {
            k.removeprefix(prefix): v
            for k, v in resources.items()
            if k.startswith(prefix)
        },
    )


def _date(value):
    if not isinstance(value, str):
        return None
    try:
        value = datetime.fromisoformat(value)
    except ValueError:
        return None
    return value.astimezone(UTC) if value.tzinfo else None


def _duration(seconds, text):
    seconds /= 1_000_000
    if not seconds:
        return text("seconds", value="0")
    if seconds < 60:
        return text("less_than_minute")
    hours, minutes = divmod(int(seconds // 60), 60)
    return text("duration", hours=text.number(hours), minutes=minutes)


def _percent(amount, total, text):
    return text("percent", value=int(amount * 100 // total))


# Each published partition labels disjoint intervals. Do not use the prefix
# fields: after expiration a committed or queried suffix can exist beyond them.
INTERVAL_STATES = (
    "committed",
    "queried",
    "unqueried",
    "unknown",
    "expired_committed",
    "expired_uncommitted",
    "expired_unqueried",
    "expired_unknown",
)
COMMITTED = ("committed", "expired_committed")
QUERIED = (*COMMITTED, "queried", "expired_uncommitted")


def _partition(intervals, start, end):
    if not isinstance(intervals, list) or not intervals:
        return None
    counts, durations = Counter(), Counter()
    cursor = start
    for item in intervals:
        if not isinstance(item, (list, tuple)) or len(item) != 3:
            return None
        left, right, state = item
        right = _date(right)
        if (
            _date(left) != cursor
            or right is None
            or not cursor < right <= end
            or state not in INTERVAL_STATES
        ):
            return None
        counts[state] += 1
        durations[state] += _microseconds(right - cursor)
        cursor = right
    return (counts, durations) if cursor == end else None


def _microseconds(duration):
    return duration // timedelta(microseconds=1)


def import_summary(status, text, *, running=False, cancelling=False, pending=False):
    """Report checkpointed traversal (source × time), not physical coverage."""
    state = status.get("state")
    display_state = (
        "cancelling"
        if running and cancelling
        else "starting"
        if pending
        else "resuming"
        if state == "running" and status.get("resuming")
        else state
    )
    lines = [text("import_heading", state=text.code("import_state", display_state))]
    if pending or state == "idle":
        return "\n\n".join(lines)
    failure = status.get("failure")
    if failure:
        lines.append(
            text(
                "failure",
                cause=text.code("cause", failure.get("category")),
                stage=text.code("stage", failure.get("stage")),
                source=text.code("source", failure.get("source_field")),
                storage=text.code("storage_state", failure.get("storage_state")),
            )
        )
    ready = status.get("window_ready") is True
    bounds_known = ready and status.get("requested_bounds_known", True)
    requested = text("unknown")
    if bounds_known:
        requested = text.span(
            status.get("requested_start"), status.get("requested_end")
        )
    elif type(status.get("requested_days")) is int:
        requested = text(
            "requested_days_only", days=text.number(status["requested_days"])
        )
    lines.append(text("requested", period=requested))
    if ready and (
        not bounds_known
        or (status.get("effective_start"), status.get("effective_end"))
        != (status.get("requested_start"), status.get("requested_end"))
    ):
        lines.append(
            text(
                "effective",
                period=text.span(
                    status.get("effective_start"), status.get("effective_end")
                ),
            )
        )
    lines.append(
        text(
            "import_counts",
            pages=text.number(
                status.get("pages") if ready or state == "running" else None
            ),
            rows=text.number(status.get("rows_examined")),
            evictions=text.number(status.get("capacity_evictions") if ready else None),
        )
    )
    start, end = (
        _date(status.get("effective_start")),
        _date(status.get("effective_end")),
    )
    source_lines, source_progress = [], []
    if ready and start is not None and end is not None and start < end:
        total = _microseconds(end - start)
        for field in SOURCE_FIELDS:
            if field not in status.get("traversed", {}):
                continue
            name = text.code("source", field)
            partition = _partition(status.get("intervals", {}).get(field), start, end)
            if partition is None:
                source_lines.append(
                    text("source_unknown", source=name, unknown=text("unknown"))
                )
                source_progress.append(None)
                continue
            counts, durations = partition
            committed = sum(durations[key] for key in COMMITTED)
            queried = sum(durations[key] for key in QUERIED)
            source_progress.append((committed, queried))
            issues = [
                text(
                    "interval_detail",
                    state=text.code("interval", key),
                    count=text.number(counts[key]),
                    duration=_duration(durations[key], text),
                )
                for key in INTERVAL_STATES
                if key != "committed" and counts[key]
            ]
            source_lines.append(
                text(
                    "source_progress",
                    source=name,
                    progress=_percent(committed, total, text),
                    committed=_duration(committed, text),
                    queried=_duration(queried, text),
                    issues="; ".join(issues)
                    if issues
                    else text("no_pending_intervals"),
                )
            )
    overall = (text("unknown"), text("unknown"))
    if source_progress and None not in source_progress:
        overall = tuple(
            _percent(sum(durations), total * len(source_progress), text)
            for durations in zip(*source_progress, strict=True)
        )
    lines.append(text("global_progress", progress=overall[0], queried=overall[1]))
    if source_lines:
        lines.append("\n".join(source_lines))
    reasons = [
        text.code("reason", reason)
        for reason in dict.fromkeys(status.get("reasons", ()))
        if ready
        and reason != "attribute_only_changes_not_available"
        and reason != state
    ]
    if reasons:
        lines.append(text("import_notes", notes="; ".join(reasons)))
    return "\n\n".join(lines)


def storage_summary(options, status, closed, text):
    """Use only current detailed statistics; disabled storage is not opened."""
    enabled = options.get("history_enabled") is True
    state = (
        "stopped"
        if closed
        else status.get("state")
        if status
        else ("unavailable" if enabled else "disabled")
    )
    collecting = "disabled" if not enabled else "active" if state == "ok" else "paused"
    days = options.get("retention_days", 90)
    lines = [
        text(
            "storage_heading",
            state=text.code("storage_state", state),
            collecting=text.code("collection", collecting),
        ),
        text(
            "storage_policy",
            days=text.number(days if type(days) is int and 7 <= days <= 365 else 90),
            maximum=text.size(
                status.get("max_bytes", MAX_BYTES) if status else MAX_BYTES
            ),
        ),
    ]
    if status and status.get("failure_category"):
        lines.append(
            text(
                "storage_failure", cause=text.code("cause", status["failure_category"])
            )
        )
    if state != "ok":
        lines.append(text("storage_no_stats"))
    else:
        archive = list(status.get("optimized_by_role", {}).values())
        lines.append(
            text(
                "storage_counts",
                raw=text.number(status.get("count")),
                aggregates=text.number(status.get("aggregates")),
                transitions=text.number(status.get("transitions")),
                size=text.size(status.get("bytes")),
                measured=text.date(status.get("detailed_statistics_at")),
            )
        )
        lines.append(
            text(
                "storage_spans",
                raw=text.span(status.get("start"), status.get("end")),
                archive=text.span(
                    min((item["start"] for item in archive), default=None),
                    max((item["end"] for item in archive), default=None),
                ),
            )
        )
        categories = status.get("evictions_by_category")
        lines.append(
            text(
                "storage_evictions",
                raw=text.number(status.get("capacity_evictions")),
                optimized=text.number(
                    sum(
                        item["aggregate"] + item["transition"]
                        for item in categories.values()
                    )
                    if categories is not None
                    else None
                ),
                drops=text.number(status.get("queue_drops")),
            )
        )
        lines.append(
            text(
                "recognition_cache",
                rejected=text.number(status.get("event_cache_rejections", 0)),
                evicted=text.number(status.get("event_cache_evictions", 0)),
                recognized=text.number(status.get("event_cache_hits", 0)),
            )
        )
    return "\n\n".join(lines)
