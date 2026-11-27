"""Two-resolution retention inside the caller's SQLite transaction.

No I/O, HA dependency or independent commit. Raw evidence remains unchanged.
"""

import json
import math
from datetime import UTC, datetime

from .history import ROLES, HistoricalObservation, digest, utc, validate_record
from .observation import normalize

WINDOW_SECONDS = 300
BOUNDARY_PROOF_KEY = "boundary_proof_v1_after"
RAW_SECONDS = 48 * 3600
RAW_BUDGETS = {
    "power": 18000,
    "room": 3500,
    "outdoor": 3500,
    "internal": 3500,
    "controls": 16000,
    "quality": 1500,
    "recorder": 4000,
}
NUMERIC_ROLES = frozenset(("room", "outdoor", "internal", "group_power"))
CONTROL_ROLES = frozenset(
    (
        "state",
        "hvac_action",
        "setpoint",
        "target_low",
        "target_high",
        "desired_temperature",
    )
)
MAX_SERIES = 2048
MAX_AGGREGATES = 480000
AGGREGATE_ROLE_LIMIT = 110000
IMPORTED_AGGREGATE_LIMIT = 20000
TRANSITION_BUDGETS = {
    "controls": 20000,
    "quality": 10000,
    "power_edges": 5000,
    "recorder": 5000,
}
DIMENSION_FIELDS = (
    "source_id",
    "role",
    "zone_id",
    "group_id",
    "unit",
    "binding_id",
    "binding_started_at",
    "origin",
    "provenance",
    "quality",
    "availability",
    "freshness",
    "assumed_state",
    "source_identity",
    "reference_eligible",
    "numeric_valid",
    "metadata_valid",
    "kind",
    "order_basis",
)


def seconds(stamp):
    return datetime.fromisoformat(stamp).timestamp()


def timestamp(value):
    return datetime.fromtimestamp(value, UTC).isoformat()


def window_of(stamp):
    return math.floor(seconds(stamp) / WINDOW_SECONDS) * WINDOW_SECONDS


def channel_of(record):
    return "recorder" if record.origin == "recorder" else "live"


def bucket_of(record):
    if record.origin == "recorder":
        return "recorder"
    if record.kind == "quality":
        return "quality"
    if record.role == "group_power":
        return "power"
    return record.role if record.role in NUMERIC_ROLES else "controls"


def priority_of(record):
    """Prefer direct qualified facts within a role's independent raw budget."""
    if record.origin != "direct":
        return 0
    if record.reference_eligible:
        return 2
    return int(
        record.source_identity == "registry_verified" and record.quality == "valid"
    )


def dimension(row):
    return {key: row[key] for key in DIMENSION_FIELDS}


def semantic(row):
    """Reports at equal values are not transitions; proof changes still are."""
    result = dimension(row)
    # Report/evaluation is not itself a source-health transition.
    result.pop("kind")
    result.pop("order_basis")
    if row["role"] in CONTROL_ROLES:
        result["value"] = row["value"]
    return result


def schema(db):
    db.execute("""
        CREATE TABLE observation_tags(
            seq INTEGER PRIMARY KEY, role TEXT NOT NULL, channel TEXT NOT NULL,
            bucket TEXT NOT NULL, window INTEGER NOT NULL, received TEXT NOT NULL,
            state INTEGER NOT NULL, valid_for INTEGER NOT NULL,
            priority INTEGER NOT NULL)
    """)
    db.execute("CREATE INDEX raw_budget ON observation_tags(bucket,seq)")
    db.execute("CREATE INDEX raw_window ON observation_tags(role,channel,window,seq)")
    db.execute("CREATE INDEX raw_received ON observation_tags(received,seq)")
    db.execute("CREATE INDEX raw_priority ON observation_tags(bucket,priority,seq)")
    db.execute("""
        CREATE TABLE archive_state(
            role TEXT NOT NULL, channel TEXT NOT NULL, sealed_before INTEGER NOT NULL,
            tail TEXT NOT NULL, PRIMARY KEY(role,channel))
    """)
    db.execute("""
        CREATE TABLE aggregate_series(
            id INTEGER PRIMARY KEY, signature TEXT NOT NULL UNIQUE,
            role TEXT NOT NULL, channel TEXT NOT NULL, payload TEXT NOT NULL)
    """)
    db.execute("""
        CREATE TABLE aggregates(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, series INTEGER NOT NULL,
            window INTEGER NOT NULL, count INTEGER NOT NULL, reports INTEGER NOT NULL,
            valid_count INTEGER NOT NULL, first_stamp TEXT, last_stamp TEXT,
            first_value REAL, last_value REAL, minimum REAL, maximum REAL,
            total REAL NOT NULL, weighted REAL NOT NULL, covered REAL NOT NULL,
            interruptions INTEGER NOT NULL, UNIQUE(series,window))
    """)
    db.execute("CREATE INDEX aggregate_time ON aggregates(window,seq)")
    db.execute("""
        CREATE TABLE transitions(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
            stamp TEXT NOT NULL, acquisition_order INTEGER NOT NULL,
            role TEXT NOT NULL, bucket TEXT NOT NULL, payload TEXT NOT NULL,
            anchor INTEGER NOT NULL)
    """)
    db.execute(
        "CREATE INDEX transition_time ON transitions(stamp,acquisition_order,seq)"
    )
    db.execute("CREATE INDEX transition_budget ON transitions(bucket,stamp,seq)")
    db.execute("""
        CREATE TABLE retention_events(
            category TEXT PRIMARY KEY, raw_evicted INTEGER NOT NULL DEFAULT 0,
            aggregate_evicted INTEGER NOT NULL DEFAULT 0,
            transition_evicted INTEGER NOT NULL DEFAULT 0)
    """)


def tag(db, record, valid_for):
    found = db.execute(
        "SELECT seq FROM observations WHERE id=?", (record.observation_id,)
    ).fetchone()
    if found is None:
        return False  # An archived Recorder transition was enriched in place.
    seq = found[0]
    if db.execute("SELECT 1 FROM observation_tags WHERE seq=?", (seq,)).fetchone():
        return False
    channel = channel_of(record)
    window = window_of(record.effective_at)
    stamp = record.effective_at
    sealed = db.execute(
        "SELECT sealed_before,tail FROM archive_state WHERE role=? AND channel=?",
        (record.role, channel),
    ).fetchone()
    late = bool(sealed and window < sealed[0])
    withdrew = (
        sealed
        and channel == "live"
        and record.role in NUMERIC_ROLES
        and window == sealed[0]
        and seconds(stamp) - window < interval_limit(record.role)
        and _withdraw_boundary(db, record, seq, valid_for, window, sealed[1])
    )
    db.execute(
        "INSERT INTO observation_tags VALUES(?,?,?,?,?,?,?,?,?)",
        (
            seq,
            record.role,
            channel,
            bucket_of(record),
            window,
            record.collected_at,
            2 if late else 0,
            valid_for,
            priority_of(record),
        ),
    )
    if late:
        _archive_late(db, record, channel, window)
    return bool(withdrew)


def _gap(db, reason, source_id, role, channel, start, end):
    # Stable ID, zero is an unknown loss count, not absence of loss.
    db.execute(
        "INSERT OR IGNORE INTO discontinuities VALUES(?,?,?,?,?,?,?)",
        (
            digest([reason, source_id, role, channel, start]),
            source_id,
            role,
            timestamp(start),
            timestamp(end),
            reason,
            0,
        ),
    )


def _archive_late(db, record, channel, window):
    _gap(
        db,
        "late_not_integrated",
        record.source_id,
        record.role,
        channel,
        window,
        window + WINDOW_SECONDS,
    )
    if record.role in CONTROL_ROLES:
        db.execute(
            "INSERT OR IGNORE INTO transitions(id,stamp,acquisition_order,role,bucket,payload,anchor) VALUES(?,?,?,?,?,?,2)",
            (
                record.observation_id,
                record.effective_at,
                record.acquisition_order,
                record.role,
                "recorder" if channel == "recorder" else "controls",
                json.dumps(record.payload(), separators=(",", ":"), allow_nan=False),
            ),
        )


def _withdraw_boundary(db, record, seq, valid_for, boundary, tail):
    """Withdraw unsupported temporal stats, not the sealed sample evidence."""
    saved = json.loads(tail)
    if saved is None or len(saved) == 2 or saved[2] is None:
        # No retained tail, unknown legacy proof, or an explicitly absent bridge.
        return False
    left, left_valid, right_key = saved
    incoming_key = [record.effective_at, record.acquisition_order, seq]
    if incoming_key >= right_key:
        return False
    start = boundary - WINDOW_SECONDS
    if interval(
        left, record.payload(), min(left_valid, valid_for), start, boundary, ()
    ):
        # Same duration and value on the left; later arrivals must be compared
        # to this earlier compatible endpoint, not the original successor.
        _save_tail(db, record.role, "live", boundary, [left, left_valid, incoming_key])
        return False
    # The sealed sum doesn't identify individual intervals. Never subtract an
    # assumed contribution: withdraw only this series/window's temporal stats.
    updated = db.execute(
        "UPDATE aggregates SET covered=0,weighted=0,interruptions=interruptions+1 "
        "WHERE window=? AND covered>0 AND series=(SELECT id FROM aggregate_series WHERE signature=?)",
        (start, digest(dimension(left))),
    ).rowcount
    if updated:
        _save_tail(db, record.role, "live", boundary, [left, left_valid, None])
        _gap(
            db,
            "boundary_coverage_invalidated",
            left["source_id"],
            record.role,
            "live",
            start,
            boundary,
        )
    return bool(updated)


def _save_tail(db, role, channel, boundary, tail):
    db.execute(
        "INSERT OR REPLACE INTO archive_state VALUES(?,?,?,?)",
        (
            role,
            channel,
            boundary,
            json.dumps(tail, separators=(",", ":"), allow_nan=False),
        ),
    )


def _aggregate_sequence(db):
    row = db.execute(
        "SELECT seq FROM sqlite_sequence WHERE name='aggregates'"
    ).fetchone()
    if row is None:
        return 0
    if type(row[0]) is not int or row[0] < 0:
        raise ValueError("invalid_aggregate_sequence")
    return row[0]


def legacy_aggregate_through(db):
    """Old positive sums lack evidence of what crossed the boundary."""
    marker = db.execute(
        "SELECT value FROM metadata WHERE key=?", (BOUNDARY_PROOF_KEY,)
    ).fetchone()
    allocated = _aggregate_sequence(db)
    if marker is None:
        return allocated
    if not marker[0].isascii() or not marker[0].isdecimal() or len(marker[0]) > 19:
        raise ValueError("invalid_boundary_proof_marker")
    cutoff = int(marker[0])
    if cutoff > allocated:
        raise ValueError("invalid_boundary_proof_marker")
    return cutoff


def check_tag(row, tags):
    record = HistoricalObservation(**row)
    role, channel, bucket, window, received, state, valid_for = tags
    if (
        (role, channel, bucket, window, received)
        != (
            record.role,
            channel_of(record),
            bucket_of(record),
            window_of(record.effective_at),
            record.collected_at,
        )
        or state not in (0, 1, 2)
        or type(valid_for) not in (int, float)
        or not math.isfinite(valid_for)
        or not 0 <= valid_for <= 86400
    ):
        raise ValueError("raw_tag_mismatch")


def _series(db, row):
    signature = digest(dimension(row))
    result = db.execute(
        "SELECT id FROM aggregate_series WHERE signature=?", (signature,)
    ).fetchone()
    if result:
        return result[0]
    if db.execute("SELECT count(*) FROM aggregate_series").fetchone()[0] >= MAX_SERIES:
        raise ValueError("series_limit")
    return db.execute(
        "INSERT INTO aggregate_series(signature,role,channel,payload) VALUES(?,?,?,?)",
        (
            signature,
            row["role"],
            "recorder" if row["origin"] == "recorder" else "live",
            json.dumps(row, separators=(",", ":"), allow_nan=False),
        ),
    ).lastrowid


def check_series(payload, signature, role, channel):
    if len(payload.encode()) > 2048:
        raise ValueError("series_payload_limit")
    row = json.loads(payload)
    validate_record(row)
    if (
        signature != digest(dimension(row))
        or role != row["role"]
        or channel != channel_of(HistoricalObservation(**row))
    ):
        raise ValueError("series_mismatch")


def _empty():
    return dict(
        count=0,
        reports=0,
        valid_count=0,
        first_stamp=None,
        last_stamp=None,
        first_value=None,
        last_value=None,
        minimum=None,
        maximum=None,
        total=0.0,
        weighted=0.0,
        covered=0.0,
        interruptions=0,
    )


def interval_limit(role):
    return 30 if role == "group_power" else WINDOW_SECONDS


def interval(left, right, validity, start, end, gaps):
    """Left hold between *observed* reports; never extend a terminal sample."""
    a = seconds(HistoricalObservation(**left).effective_at)
    b = seconds(HistoricalObservation(**right).effective_at)
    if b <= a:
        return 0.0
    limit = min(validity, interval_limit(left["role"]))
    if (
        b - a > limit
        or dimension(left) != dimension(right)
        or left["origin"] != "direct"
        or left["kind"] != "report"
        or left["quality"] != "valid"
        or left["freshness"] != "fresh"
        or left["value"] is None
        or any(x <= b and y >= a for x, y in gaps)
    ):
        return 0.0
    return max(0.0, min(b, end) - max(a, start))


def seal(db, role, channel, window, checked):
    """Produce aggregates/transitions before marking originals safe to remove."""
    saved = db.execute(
        "SELECT sealed_before,tail FROM archive_state WHERE role=? AND channel=?",
        (role, channel),
    ).fetchone()
    # Cursor streaming: even a window at exceptional frequency is not loaded
    # into a Python list. At most MAX_SERIES small accumulators.
    cursor = db.execute(
        "SELECT o.*,t.role,t.channel,t.bucket,t.window,t.received,t.state,t.valid_for FROM observations o JOIN observation_tags t USING(seq) "
        "WHERE t.role=? AND t.channel=? AND t.window=? AND t.state=0 "
        "ORDER BY o.stamp,o.acquisition_order,o.seq",
        (role, channel, window),
    )
    if saved and window < saved[0]:
        # B.2 could commit pending rows below its frontier. Recover their
        # exact controls/late interval, without reopening the sealed sums.
        for item in cursor:
            row = checked(item[:8])
            check_tag(row, item[8:])
            _archive_late(db, HistoricalObservation(**row), channel, window)
        db.execute(
            "UPDATE observation_tags SET state=2 WHERE role=? AND channel=? AND window=? AND state=0",
            (role, channel, window),
        )
        return
    previous = json.loads(saved[1]) if saved else None
    aggregates = {}
    end = window + WINDOW_SECONDS
    # A withdrawal describes exposed stats, not an additional missing report.
    gaps = [
        (seconds(a), seconds(b))
        for a, b in db.execute(
            "SELECT start,end FROM discontinuities WHERE role=? AND start<=? AND end>=? "
            "AND reason!='boundary_coverage_invalidated'",
            (role, timestamp(end + WINDOW_SECONDS), timestamp(window - WINDOW_SECONDS)),
        )
    ]
    lost = db.execute(
        "SELECT value FROM metadata WHERE key='gap_details_lost_until'"
    ).fetchone()
    if lost:
        gaps.append((-math.inf, seconds(lost[0])))

    def add_interval(left, right):
        if role not in NUMERIC_ROLES or left is None:
            return 0
        row, valid_for = left[:2]
        duration = interval(row, right[0], min(valid_for, right[1]), window, end, gaps)
        if (
            not duration
            and window_of(HistoricalObservation(**row).effective_at) != window
        ):
            return 0
        key = _series(db, row)
        stats = aggregates.setdefault(key, _empty())
        if duration:
            stats["covered"] += duration
            stats["weighted"] += row["value"] * duration
        elif seconds(HistoricalObservation(**right[0]).effective_at) > seconds(
            HistoricalObservation(**row).effective_at
        ):
            stats["interruptions"] += 1
        return duration

    last = None
    for item in cursor:
        row = checked(item[:8])
        check_tag(row, item[8:])
        current = (row, item[-1])
        stamp = HistoricalObservation(**row).effective_at
        transition = previous is None or semantic(previous[0]) != semantic(row)
        daily_anchor = previous is not None and (
            seconds(HistoricalObservation(**previous[0]).effective_at) // 86400
            != seconds(stamp) // 86400
        )
        if transition or daily_anchor:
            bucket = (
                "recorder"
                if channel == "recorder"
                else "controls"
                if role in CONTROL_ROLES
                else "quality"
            )
            db.execute(
                "INSERT OR IGNORE INTO transitions(id,stamp,acquisition_order,role,bucket,payload,anchor) VALUES(?,?,?,?,?,?,?)",
                (
                    row["observation_id"],
                    stamp,
                    row["acquisition_order"],
                    role,
                    bucket,
                    json.dumps(row, separators=(",", ":"), allow_nan=False),
                    int(not transition),
                ),
            )
        elif (
            role == "group_power"
            and row["quality"] == "valid"
            and previous[0]["value"] is not None
            and (row["value"] == 0) != (previous[0]["value"] == 0)
        ):
            # Only an electrical zero/nonzero boundary; never a compressor cycle.
            db.execute(
                "INSERT OR IGNORE INTO transitions(id,stamp,acquisition_order,role,bucket,payload,anchor) VALUES(?,?,?,?,?,?,3)",
                (
                    row["observation_id"],
                    stamp,
                    row["acquisition_order"],
                    role,
                    "recorder" if channel == "recorder" else "power_edges",
                    json.dumps(row, separators=(",", ":"), allow_nan=False),
                ),
            )
        if role in NUMERIC_ROLES:
            key = _series(db, row)
            stats = aggregates.setdefault(key, _empty())
            if not stats["count"]:
                stats["first_stamp"], stats["first_value"] = stamp, row["value"]
            stats["last_stamp"], stats["last_value"] = stamp, row["value"]
            stats["count"] += 1
            stats["reports"] += int(row["kind"] == "report")
            if row["value"] is not None:
                value = row["value"]
                stats["valid_count"] += 1
                stats["total"] += value
                stats["minimum"] = (
                    value if stats["minimum"] is None else min(value, stats["minimum"])
                )
                stats["maximum"] = (
                    value if stats["maximum"] is None else max(value, stats["maximum"])
                )
            add_interval(previous, current)
        previous = last = current
    if last is None:
        return
    successor = db.execute(
        "SELECT o.*,t.role,t.channel,t.bucket,t.window,t.received,t.state,t.valid_for FROM observations o JOIN observation_tags t USING(seq) "
        "WHERE t.role=? AND t.channel=? AND t.window>? AND t.state=0 "
        "ORDER BY o.stamp,o.acquisition_order,o.seq LIMIT 1",
        (role, channel, window),
    ).fetchone()
    right_key = None
    if successor:
        row = checked(successor[:8])
        check_tag(row, successor[8:])
        if add_interval(last, (row, successor[-1])):
            # Record the witness at the exact point coverage has been added,
            # including a valid bridge whose power happens to be zero.
            right_key = (successor[2], successor[5], successor[0])
    if aggregates:
        db.execute(
            "INSERT OR IGNORE INTO metadata SELECT ?,coalesce("
            "(SELECT seq FROM sqlite_sequence WHERE name='aggregates'),0)",
            (BOUNDARY_PROOF_KEY,),
        )
    for series, stats in aggregates.items():
        if not all(
            math.isfinite(stats[key]) for key in ("total", "weighted", "covered")
        ):
            raise ValueError("aggregate_overflow")
        db.execute(
            "INSERT INTO aggregates(series,window,count,reports,valid_count,first_stamp,last_stamp,"
            "first_value,last_value,minimum,maximum,total,weighted,covered,interruptions) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (series, window, *stats.values()),
        )
    tail = [*last, right_key] if role in NUMERIC_ROLES and channel == "live" else last
    _save_tail(db, role, channel, end, tail)
    db.execute(
        "UPDATE observation_tags SET state=1 WHERE role=? AND channel=? AND window=? AND state=0",
        (role, channel, window),
    )


def _count_eviction(db, category, kind, count):
    if count:
        db.execute(
            f"INSERT INTO retention_events(category,{kind}_evicted) VALUES(?,?) "
            f"ON CONFLICT(category) DO UPDATE SET {kind}_evicted={kind}_evicted+excluded.{kind}_evicted",
            (category, count),
        )


def evict_raw(db, predicate, args, count, checked, category=None):
    """Bound the selected IDs and seal whole affected windows before deletion."""
    removed = 0
    while count > 0:
        victims = db.execute(
            "SELECT t.seq,t.role,t.channel,t.window,t.state FROM observation_tags t "
            "JOIN observations o USING(seq) WHERE "
            + predicate
            + (
                " ORDER BY t.priority,o.stamp,o.acquisition_order,o.seq LIMIT ?"
                if category
                else " ORDER BY o.stamp,o.acquisition_order,o.seq LIMIT ?"
            ),
            (*args, min(count, 256)),
        ).fetchall()
        if not victims:
            break
        for role, channel, window in sorted(
            {tuple(v[1:4]) for v in victims if v[4] == 0}
        ):
            # Priority eviction may select a newer uncertain window. Finalize
            # earlier open windows first so the frontier cannot skip evidence.
            for (pending,) in db.execute(
                "SELECT DISTINCT window FROM observation_tags "
                "WHERE role=? AND channel=? AND window<=? AND state=0 ORDER BY window",
                (role, channel, window),
            ).fetchall():
                seal(db, role, channel, pending, checked)
        db.executemany(
            "DELETE FROM observations WHERE seq=?", ((v[0],) for v in victims)
        )
        db.executemany(
            "DELETE FROM observation_tags WHERE seq=?", ((v[0],) for v in victims)
        )
        count -= len(victims)
        removed += len(victims)
    if category:
        _count_eviction(db, category, "raw", removed)
    return removed


def maintain(db, now, cutoff, max_rows, checked):
    """Enforce distinct budgets and elapsed retention even on an empty append."""
    aggregate_high = db.execute(
        "SELECT coalesce(max(seq),0) FROM aggregates"
    ).fetchone()[0]
    deleted_aggregates = db.execute(
        "DELETE FROM aggregates WHERE window<?", (seconds(cutoff),)
    ).rowcount
    db.execute("DELETE FROM transitions WHERE stamp<?", (cutoff,))
    if deleted_aggregates:
        db.execute(
            "DELETE FROM aggregate_series WHERE id NOT IN (SELECT DISTINCT series FROM aggregates)"
        )
    # Live windows settle for a minute after their last acquisition and end.
    # Recorder is finalized on pressure/age, so its bounded pages can complete
    # historical windows without every old page immediately sealing them.
    settled = now.timestamp() - 60
    settled_at = timestamp(settled)
    blocked_roles = set()
    for role, channel, window, last_received in db.execute(
        "SELECT role,channel,window,max(received) FROM observation_tags WHERE channel='live' AND state=0 "
        "AND window+?<=? GROUP BY role,channel,window "
        "ORDER BY role,channel,window",
        (WINDOW_SECONDS, settled),
    ).fetchall():
        if last_received > settled_at:
            blocked_roles.add(role)
        if role in blocked_roles:
            continue  # Never seal beyond the first unsettled pending window.
        seal(db, role, channel, window, checked)
    raw_cutoff = timestamp(now.timestamp() - RAW_SECONDS)
    evict_raw(db, "t.received < ?", (raw_cutoff,), max_rows + 256, checked)
    capacity = 0
    for bucket, count in db.execute(
        "SELECT bucket,count(*) FROM observation_tags GROUP BY bucket"
    ).fetchall():
        excess = count - min(RAW_BUDGETS[bucket], max_rows)
        if excess > 0:
            capacity += evict_raw(db, "t.bucket=?", (bucket,), excess, checked, bucket)
    # A deliberately smaller caller cap is still a hard global cap. Imports
    # lose space before live observations. Default category caps sum to 50k.
    excess = db.execute("SELECT count(*) FROM observations").fetchone()[0] - max_rows
    if excess > 0:
        removed = evict_raw(db, "t.bucket='recorder'", (), excess, checked, "recorder")
        capacity += removed
        if excess > removed:
            capacity += evict_raw(db, "1", (), excess - removed, checked, "global")
    for role, channel, tail in db.execute(
        "SELECT role,channel,tail FROM archive_state"
    ).fetchall():
        saved = json.loads(tail)
        if saved and HistoricalObservation(**saved[0]).effective_at < cutoff:
            db.execute(
                "UPDATE archive_state SET tail='null' WHERE role=? AND channel=?",
                (role, channel),
            )
    # Per-role live budgets protect temperatures from power and uncertain imports.
    new_aggregates = (
        db.execute("SELECT coalesce(max(seq),0) FROM aggregates").fetchone()[0]
        > aggregate_high
    )
    counts = (
        db.execute(
            "SELECT s.role,s.channel,count(*) FROM aggregates a JOIN aggregate_series s ON s.id=a.series "
            "GROUP BY s.role,s.channel"
        ).fetchall()
        if new_aggregates
        else ()
    )
    pruned = False
    for role, channel, count in counts:
        limit = (
            IMPORTED_AGGREGATE_LIMIT // 4
            if channel == "recorder"
            else AGGREGATE_ROLE_LIMIT
        )
        excess = count - limit
        if excess > 0:
            pruned = True
            db.execute(
                "DELETE FROM aggregates WHERE seq IN (SELECT a.seq FROM aggregates a "
                "JOIN aggregate_series s ON s.id=a.series WHERE s.role=? AND s.channel=? "
                "ORDER BY a.window,a.seq LIMIT ?)",
                (role, channel, excess),
            )
            _count_eviction(
                db, "aggregate_" + role + "_" + channel, "aggregate", excess
            )
    counts = db.execute(
        "SELECT bucket,count(*) FROM transitions GROUP BY bucket"
    ).fetchall()
    for bucket, count in counts:
        excess = count - TRANSITION_BUDGETS[bucket]
        if excess > 0:
            db.execute(
                "DELETE FROM transitions WHERE seq IN (SELECT seq FROM transitions WHERE bucket=? "
                "ORDER BY stamp,acquisition_order,seq LIMIT ?)",
                (bucket, excess),
            )
            _count_eviction(db, "transition_" + bucket, "transition", excess)
    if pruned:
        db.execute(
            "DELETE FROM aggregate_series WHERE id NOT IN (SELECT DISTINCT series FROM aggregates)"
        )
    return capacity


def validate(db, checked):
    """Refuse inconsistent derived data, rather than blessing it on recovery."""
    if db.execute(
        "SELECT 1 FROM observations o LEFT JOIN observation_tags t USING(seq) WHERE t.seq IS NULL "
        "UNION ALL SELECT 1 FROM observation_tags t LEFT JOIN observations o USING(seq) WHERE o.seq IS NULL LIMIT 1"
    ).fetchone():
        raise ValueError("raw_tag_mismatch")
    legacy_through = legacy_aggregate_through(db)
    for item in db.execute(
        "SELECT o.*,t.role,t.channel,t.bucket,t.window,t.received,t.state,t.valid_for FROM observations o JOIN observation_tags t USING(seq)"
    ):
        row = checked(item[:8])
        check_tag(row, item[8:])
    for payload, priority in db.execute(
        "SELECT o.payload,t.priority FROM observations o JOIN observation_tags t USING(seq)"
    ):
        if priority != priority_of(HistoricalObservation(**json.loads(payload))):
            raise ValueError("raw_priority_mismatch")
    if db.execute("SELECT count(*) FROM aggregate_series").fetchone()[0] > MAX_SERIES:
        raise ValueError("series_limit")
    for signature, role, channel, payload in db.execute(
        "SELECT signature,role,channel,payload FROM aggregate_series"
    ):
        check_series(payload, signature, role, channel)
    if db.execute("SELECT count(*) FROM aggregates").fetchone()[0] > MAX_AGGREGATES:
        raise ValueError("aggregate_limit")
    for item in db.execute(
        "SELECT a.*,s.payload FROM aggregates a LEFT JOIN aggregate_series s ON s.id=a.series"
    ):
        aggregate_record(item, legacy_through=legacy_through)
    if db.execute("SELECT count(*) FROM archive_state").fetchone()[0] > 20:
        raise ValueError("archive_state_limit")
    for role, channel, sealed, tail in db.execute("SELECT * FROM archive_state"):
        if (
            len(tail.encode()) > 2200
            or type(sealed) is not int
            or sealed % WINDOW_SECONDS
            or role not in ROLES
            or channel not in ("live", "recorder")
            or not -62135596800 <= sealed <= 253402300500
        ):
            raise ValueError("archive_state_invalid")
        saved = json.loads(tail)
        if saved is None:
            continue
        if not isinstance(saved, list) or len(saved) not in (2, 3):
            raise ValueError("archive_state_invalid")
        row, validity = saved[:2]
        validate_record(row)
        if (
            (role, channel) != (row["role"], channel_of(HistoricalObservation(**row)))
            or type(validity) not in (int, float)
            or not math.isfinite(validity)
            or not 0 <= validity <= 86400
        ):
            raise ValueError("archive_state_invalid")
        if (
            window_of(HistoricalObservation(**row).effective_at) + WINDOW_SECONDS
            != sealed
        ):
            raise ValueError("archive_frontier_invalid")
        if len(saved) == 3 and saved[2] is not None:
            key = saved[2]
            if (
                channel != "live"
                or role not in NUMERIC_ROLES
                or not isinstance(key, list)
                or len(key) != 3
                or not isinstance(key[0], str)
                or len(key[0]) > 40
                or utc(datetime.fromisoformat(key[0])) != key[0]
                or not sealed <= seconds(key[0]) < sealed + WINDOW_SECONDS
                or type(key[1]) is not int
                or not 0 <= key[1] < 2**63
                or type(key[2]) is not int
                or not 1 <= key[2] < 2**63
            ):
                raise ValueError("boundary_proof_invalid")
            # The successor need not be retained; verify the left report,
            # maximum interval and the retained aggregate (if not evicted).
            left_time = seconds(HistoricalObservation(**row).effective_at)
            duration = sealed - left_time
            retained = db.execute(
                "SELECT a.seq,a.covered FROM aggregates a JOIN aggregate_series s ON s.id=a.series "
                "WHERE a.window=? AND s.signature=?",
                (sealed - WINDOW_SECONDS, digest(dimension(row))),
            ).fetchone()
            if (
                row["origin"] != "direct"
                or row["kind"] != "report"
                or row["quality"] != "valid"
                or row["freshness"] != "fresh"
                or not 0
                < duration
                <= seconds(key[0]) - left_time
                <= min(validity, interval_limit(role))
                or (
                    retained
                    and (retained[0] <= legacy_through or retained[1] < duration)
                )
            ):
                raise ValueError("boundary_proof_invalid")
    if db.execute("SELECT count(*) FROM transitions").fetchone()[0] > sum(
        TRANSITION_BUDGETS.values()
    ):
        raise ValueError("transition_limit")
    for _, identifier, stamp, order, role, bucket, payload, anchor in db.execute(
        "SELECT * FROM transitions"
    ):
        if len(payload.encode()) > 2048:
            raise ValueError("transition_payload_limit")
        row = json.loads(payload)
        validate_record(row)
        if (
            (identifier, stamp, order, role)
            != (
                row["observation_id"],
                HistoricalObservation(**row).effective_at,
                row["acquisition_order"],
                row["role"],
            )
            or bucket not in TRANSITION_BUDGETS
            or anchor not in (0, 1, 2, 3)
        ):
            raise ValueError("transition_mismatch")
    if db.execute("SELECT count(*) FROM retention_events").fetchone()[0] > 20:
        raise ValueError("retention_metadata_limit")
    for category, *counts in db.execute("SELECT * FROM retention_events"):
        if category not in (
            set(RAW_BUDGETS)
            | {"global"}
            | {
                "aggregate_" + role + "_" + channel
                for role in NUMERIC_ROLES
                for channel in ("live", "recorder")
            }
            | {"transition_" + key for key in TRANSITION_BUDGETS}
        ) or any(type(n) is not int or n < 0 for n in counts):
            raise ValueError("retention_metadata_invalid")


def aggregate_record(item, *, legacy_through):
    """Validate and expose an explicitly derived observation, never a raw report."""
    (
        seq,
        series,
        window,
        count,
        reports,
        valid_count,
        first_stamp,
        last_stamp,
        first_value,
        last_value,
        minimum,
        maximum,
        total,
        weighted,
        covered,
        interruptions,
        payload,
    ) = item
    row = json.loads(payload)
    validate_record(row)
    for stamp in (first_stamp, last_stamp):
        if stamp is not None and (
            not isinstance(stamp, str)
            or len(stamp) > 40
            or utc(datetime.fromisoformat(stamp)) != stamp
        ):
            raise ValueError("invalid_aggregate_time")
    for value in (first_value, last_value, minimum, maximum):
        if value is not None and (
            type(value) not in (int, float)
            or not math.isfinite(value)
            or normalize(
                value,
                "power" if row["role"] == "group_power" else row["role"],
                row["unit"],
            )
            is None
        ):
            raise ValueError("invalid_aggregate_value")
    if (
        row["role"] not in NUMERIC_ROLES
        or type(window) is not int
        or window % WINDOW_SECONDS
        or any(
            type(n) is not int or n < 0
            for n in (count, reports, valid_count, interruptions)
        )
        or not 0 <= reports <= count
        or not 0 <= valid_count <= count
        or (row["quality"] == "valid" and valid_count != count)
        or (row["quality"] != "valid" and (valid_count or covered or weighted or total))
        or (
            count > 0
            and row["quality"] == "valid"
            and (first_value is None or last_value is None)
        )
        or (count == 0 and (first_value is not None or last_value is not None))
        or any(
            not isinstance(n, (int, float)) or not math.isfinite(n)
            for n in (total, weighted, covered)
        )
        or not 0 <= covered <= WINDOW_SECONDS
        or (count == 0) != (first_stamp is None and last_stamp is None)
        or (
            count
            and not timestamp(window)
            <= first_stamp
            <= last_stamp
            < timestamp(window + WINDOW_SECONDS)
        )
        or (valid_count == 0) != (minimum is None and maximum is None)
        or (
            valid_count
            and (
                minimum > maximum
                or not math.isfinite(minimum)
                or not math.isfinite(maximum)
            )
        )
        or (
            covered
            and (
                row["origin"] != "direct"
                or row["kind"] != "report"
                or row["quality"] != "valid"
                or row["freshness"] != "fresh"
            )
        )
    ):
        raise ValueError("invalid_aggregate")
    unknown = covered > 0 and seq <= legacy_through
    coverage_status = (
        "legacy_boundary_unknown"
        if unknown
        else "computed"
        if covered
        else "not_covered"
    )
    return {
        **dimension(row),
        "record_type": "aggregate",
        "resolution_seconds": WINDOW_SECONDS,
        "window_start": timestamp(window),
        "window_end": timestamp(window + WINDOW_SECONDS),
        "effective_at": timestamp(window),
        "count": count,
        "report_count": reports,
        "valid_count": valid_count,
        "first_at": first_stamp,
        "last_at": last_stamp,
        "first_value": first_value,
        "last_value": last_value,
        "minimum": minimum,
        "maximum": maximum,
        "sample_mean": total / valid_count if valid_count else None,
        "coverage_status": coverage_status,
        "time_weighted_mean": weighted / covered if covered and not unknown else None,
        "covered_seconds": None if unknown else covered,
        "uncovered_seconds": None if unknown else WINDOW_SECONDS - covered,
        "interruptions": interruptions,
        "estimated_electric_energy_wh": weighted / 3600
        if row["role"] == "group_power" and covered and not unknown
        else None,
        "energy_basis": "estimated_from_power"
        if row["role"] == "group_power"
        else None,
        "aggregation_contract": "bounded_left_hold_between_reports_v1",
        "sealed": True,
    }
