"""Two-resolution retention inside the caller's SQLite transaction.

No I/O, HA dependency or independent commit. Raw evidence remains unchanged.
"""

import base64
import json
import math
from datetime import UTC, datetime

from . import heater_bridge as bridge
from .airflow import AIRFLOW_ROLES, RAW_PER_ROLE, TRANSITIONS_PER_ROLE
from .heaters import HEATER_DOMAINS, HEATER_TEXT
from .history import ROLES, HistoricalObservation, digest, utc, validate_record
from .observation import MAX_HEATER_POWER_W, normalize

WINDOW_SECONDS = 300
HEATER_WINDOW = 3600
HEATER_NUMERIC = {"heater_power", "heater_temperature"}
POWER_ROLES = {"group_power", "heater_power"}
HEATER_STREAM_LIMIT = 32
HEATER_SERIES_LIMIT = 128
HEATER_AGGREGATE_LIMIT = 18000
HEATER_RECEIPTS_KEY = "heater_evicted_receipts"
HEATER_RECEIPT_LIMIT = 256
ANNOTATIONS = ("late_not_integrated", "boundary_coverage_invalidated")
# 48 h at 30 s for power, at 5 min for the other fields (inclusive endpoints).
HEATER_RAW_LIMIT = {"heater_power": 5761, "heater_temperature": 577}
BOUNDARY_PROOF_KEY = "boundary_proof_v1_after"
HEATER_PROOF_KEY = "heater_bridge_v1_after"
RAW_SECONDS = 48 * 3600
RAW_BUDGETS = {
    "airflow": RAW_PER_ROLE * len(AIRFLOW_ROLES),
    "heaters": 12000,
    "power": 18000,
    "room": 3500,
    "outdoor": 3500,
    "internal": 3500,
    "controls": 16000,
    "quality": 1500,
    "recorder": 4000,
}
NUMERIC_ROLES = (
    frozenset(("room", "outdoor", "internal", "group_power")) | HEATER_NUMERIC
)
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
    "airflow": TRANSITIONS_PER_ROLE * len(AIRFLOW_ROLES),
    "heaters": 512,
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


def resolution(role):
    return HEATER_WINDOW if role in HEATER_NUMERIC else WINDOW_SECONDS


def window_of(stamp, role=None):
    width = resolution(role)
    if role in HEATER_NUMERIC:
        return (bridge.ticks(stamp) // (width * bridge.US)) * width
    return math.floor(seconds(stamp) / width) * width


def channel_of(record):
    if record.heater_id:
        return record.heater_id
    return "recorder" if record.origin == "recorder" else "live"


def bucket_of(record):
    if record.role in AIRFLOW_ROLES:
        return "airflow"
    if record.heater_id:
        return "heaters"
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
    result = {key: row[key] for key in DIMENSION_FIELDS}
    if row.get("heater_id"):
        result["heater_id"] = row["heater_id"]
    if row.get("attribute_status"):
        result["attribute_status"] = row["attribute_status"]
    return result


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
    window = window_of(record.effective_at, record.role)
    stamp = record.effective_at
    if record.role in HEATER_TEXT or record.role in AIRFLOW_ROLES:
        db.execute(
            "INSERT INTO observation_tags VALUES(?,?,?,?,?,?,?,?,?)",
            (
                seq,
                record.role,
                channel,
                bucket_of(record),
                window,
                record.collected_at,
                3,
                valid_for,
                priority_of(record),
            ),
        )
        if record.role in AIRFLOW_ROLES:
            _airflow_transition(db, record)
        else:
            _heater_transition(db, record)
        return False
    if record.role == "heater_power" and not safe_heater_power(record.value):
        # Accept already-owned legacy facts without letting their arithmetic
        # enter derived statistics. Keep the row in the ordered stream as a
        # break in coverage; seal() marks the raw row as unaggregated.
        valid_for = 0
    sealed = db.execute(
        "SELECT sealed_before,tail FROM archive_state WHERE role=? AND channel=?",
        (record.role, channel),
    ).fetchone()
    if record.heater_id and not sealed:
        # Reserve a frontier before admission. Never forget a live frontier
        # and then reopen its windows on a replay after identity churn.
        if (
            db.execute(
                "SELECT count(*) FROM archive_state WHERE role GLOB 'heater_*'"
            ).fetchone()[0]
            >= HEATER_STREAM_LIMIT
        ):
            db.execute(
                "INSERT INTO observation_tags VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    seq,
                    record.role,
                    channel,
                    "heaters",
                    window,
                    record.collected_at,
                    3,
                    valid_for,
                    priority_of(record),
                ),
            )
            return False
        _save_tail(db, record.role, channel, -62135596800, None)
    late = bool(sealed and window < sealed[0])
    withdrew = (
        sealed
        and channel != "recorder"
        and record.role in NUMERIC_ROLES
        and (
            (
                window == sealed[0]
                and (
                    bridge.ticks(stamp) - window * bridge.US
                    < interval_limit(record.role) * bridge.US
                    if record.heater_id
                    else seconds(stamp) - window < interval_limit(record.role)
                )
            )
            or (record.heater_id and window + resolution(record.role) == sealed[0])
        )
        and _withdraw_boundary(db, record, seq, valid_for, sealed[0], sealed[1])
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


def _heater_transition(db, record):
    # Indexed, bounded bucket; compare only this heater's declarations.
    previous = db.execute(
        "SELECT payload,stamp,acquisition_order FROM transitions WHERE bucket='heaters' AND role=? "
        "AND json_extract(payload,'$.heater_id')=? ORDER BY stamp DESC,seq DESC LIMIT 1",
        (record.role, record.heater_id),
    ).fetchone()
    row = record.payload()
    late = record.late or bool(
        previous and (record.effective_at, record.acquisition_order) < previous[1:]
    )
    if previous and not late:
        prior = json.loads(previous[0])
        validate_record(prior)
        if all(row[k] == prior[k] for k in (*DIMENSION_FIELDS, "value")):
            return
    db.execute(
        "INSERT OR IGNORE INTO transitions(id,stamp,acquisition_order,role,bucket,payload,anchor) "
        "VALUES(?,?,?,?,'heaters',?,?)",
        (
            record.observation_id,
            record.effective_at,
            record.acquisition_order,
            record.role,
            json.dumps(row, separators=(",", ":")),
            2 if late else 0,
        ),
    )


def _airflow_transition(db, record):
    """Preserve categorical changes without a window, tail, or physical series."""
    previous = db.execute(
        "SELECT payload,stamp,acquisition_order FROM transitions WHERE bucket='airflow' AND role=? "
        "ORDER BY stamp DESC,acquisition_order DESC,seq DESC LIMIT 1",
        (record.role,),
    ).fetchone()
    row = record.payload()
    late = record.late or bool(
        previous and (record.effective_at, record.acquisition_order) < previous[1:]
    )
    if previous and not late:
        prior = json.loads(previous[0])
        validate_record(prior)
        # Compare canonical JSON types (option tuples become arrays on disk).
        if (
            all(
                row[k] == prior[k]
                for k in (
                    "source_id",
                    "binding_id",
                    "quality",
                    "availability",
                    "freshness",
                    "assumed_state",
                    "metadata_valid",
                )
            )
            and all(
                row.get(k) == prior.get(k)
                for k in ("attribute_status", "setting_support")
            )
            and (
                list(row["value"]) if isinstance(row["value"], tuple) else row["value"]
            )
            == prior["value"]
        ):
            return
    db.execute(
        "INSERT OR IGNORE INTO transitions(id,stamp,acquisition_order,role,bucket,payload,anchor) "
        "VALUES(?,?,?,?,'airflow',?,?)",
        (
            record.observation_id,
            record.effective_at,
            record.acquisition_order,
            record.role,
            json.dumps(row, separators=(",", ":"), allow_nan=False, ensure_ascii=False),
            2 if late else 0,
        ),
    )


def _gap(db, reason, source_id, role, channel, start, end):
    _insert_gap(
        db,
        reason,
        source_id,
        role,
        timestamp(start),
        timestamp(end),
        digest([reason, source_id, role, channel, start]),
    )


def _gap_ticks(db, reason, source_id, role, channel, start, end):
    _insert_gap(
        db,
        reason,
        source_id,
        role,
        bridge.stamp(start),
        bridge.stamp(end),
        digest([reason, source_id, role, channel, start, end]),
    )


def _insert_gap(db, reason, source_id, role, start, end, identifier):
    # Stable ID, zero is an unknown loss count, not absence of loss.
    db.execute(
        "INSERT OR IGNORE INTO discontinuities VALUES(?,?,?,?,?,?,?)",
        (
            identifier,
            source_id,
            role,
            start,
            end,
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
        seconds(record.effective_at) if record.role in HEATER_NUMERIC else window,
        seconds(record.effective_at)
        if record.role in HEATER_NUMERIC
        else window + resolution(record.role),
    )
    if record.role in CONTROL_ROLES or record.role in HEATER_NUMERIC:
        db.execute(
            "INSERT OR IGNORE INTO transitions(id,stamp,acquisition_order,role,bucket,payload,anchor) VALUES(?,?,?,?,?,?,2)",
            (
                record.observation_id,
                record.effective_at,
                record.acquisition_order,
                record.role,
                "heaters"
                if record.heater_id
                else "recorder"
                if channel == "recorder"
                else "controls",
                json.dumps(record.payload(), separators=(",", ":"), allow_nan=False),
            ),
        )


def _withdraw_boundary(db, record, seq, valid_for, boundary, tail):
    """Withdraw unsupported temporal stats, not the sealed sample evidence."""
    saved = json.loads(tail)
    if saved is None:
        return False
    if record.heater_id:
        return _refine_heater_bridge(db, record, seq, valid_for, boundary, saved)
    left, left_valid = saved[:2]
    right_key = saved[2] if len(saved) == 3 else None
    incoming_key = [record.effective_at, record.acquisition_order, seq]
    if right_key and incoming_key >= right_key:
        return False
    start = boundary - resolution(record.role)
    channel = channel_of(record)
    incoming = record.payload()
    if not right_key:
        return False
    if seconds(incoming_key[0]) >= boundary and interval(
        left, incoming, min(left_valid, valid_for), start, boundary, ()
    ):
        # Same duration and value on the left; later arrivals must be compared
        # to this earlier compatible endpoint, not the original successor.
        _save_tail(db, record.role, channel, boundary, [left, left_valid, incoming_key])
        return False
    updated = db.execute(
        "UPDATE aggregates SET covered=0,weighted=0,interruptions=interruptions+1 "
        "WHERE window=? AND covered>0 AND series=(SELECT id FROM aggregate_series WHERE signature=?)",
        (start, digest(dimension(left))),
    ).rowcount
    if updated:
        _save_tail(db, record.role, channel, boundary, [left, left_valid, None])
        _gap(
            db,
            "boundary_coverage_invalidated",
            left["source_id"],
            record.role,
            channel,
            start,
            boundary,
        )
    return bool(updated)


def _refine_heater_bridge(db, record, seq, validity, boundary, saved):
    left, saved_seed = saved[:2]
    seed = _heater_seed_us(saved_seed)
    proof = saved[2] if len(saved) == 3 else None
    role, channel = record.role, record.heater_id
    at = record.effective_at
    left_at = HistoricalObservation(**left).effective_at
    if (at, record.acquisition_order) < (
        left_at,
        left["acquisition_order"],
    ) or record.observation_id == left["observation_id"]:
        return False
    incoming = record.payload()
    limit = interval_limit(role) * bridge.US
    event = bridge.endpoint(
        at, record.acquisition_order, seq, min(bridge.validity_us(validity), limit)
    )
    same_dimension = (
        dimension(left) == dimension(incoming)
        and can_integrate(left)
        and can_integrate(incoming)
    )
    same_value = left["value"] == incoming["value"]
    edge = boundary * bridge.US
    new_seed = seed
    if event[0][0] < edge:
        distance = event[0][0] - bridge.ticks(left_at)
        if not same_dimension or not same_value or distance > min(seed, event[1]):
            new_seed = 0
        else:
            # A same-value late report will not be read as a new left point
            # after sealing. Never bypass its own deadline when seeding from
            # the older report. Keep the stricter original deadline as well.
            new_seed = min(seed, distance + event[1])
    if not isinstance(proof, dict):
        # E-era totals are not reversible. They remain untouched and qualified
        # on read; never seed a new window from their legacy crossing witness.
        if proof or new_seed != seed:
            _save_tail(
                db,
                role,
                channel,
                boundary,
                [left, {"us": 0 if proof else new_seed}, None],
            )
        return False
    parts, removed = bridge.refine(
        proof["parts"], event, same_dimension, same_value, edge, limit
    )
    if any(start < edge <= end for start, end in removed):
        new_seed = 0
    return _update_heater_bridge(
        db, role, channel, boundary, left, seed, new_seed, proof, parts, removed
    )


def _heater_seed_us(value):
    if isinstance(value, dict):
        if (
            set(value) != {"us"}
            or type(value["us"]) is not int
            or not 0 <= value["us"] <= 86400 * bridge.US
        ):
            raise ValueError("invalid_heater_seed")
        return value["us"]
    if type(value) not in (int, float) or not 0 <= value <= 86400:
        raise ValueError("invalid_heater_seed")
    return bridge.validity_us(value)


def withdraw_heater_gap(db, gap):
    """Apply a newly recorded gap to the still-attested bridge of its producer."""
    source, role, start, end, reason, _ = gap
    if role not in HEATER_NUMERIC or reason in ANNOTATIONS:
        return False
    changed = False
    for channel, boundary, tail in db.execute(
        "SELECT channel,sealed_before,tail FROM archive_state WHERE role=?", (role,)
    ).fetchall():
        saved = json.loads(tail)
        if saved and len(saved) == 3 and isinstance(saved[2], dict):
            left, seed, proof = saved
            if left["source_id"] == source:
                parts, removed = bridge.interrupt(
                    proof["parts"],
                    bridge.ticks(start),
                    bridge.ticks(end),
                    boundary * bridge.US,
                )
                if removed:
                    changed |= _update_heater_bridge(
                        db,
                        role,
                        channel,
                        boundary,
                        left,
                        _heater_seed_us(seed),
                        0,
                        proof,
                        parts,
                        removed,
                        flag=bridge.GAP_UNCERTAIN,
                    )
    return changed


def _update_heater_bridge(
    db, role, channel, boundary, left, seed, new_seed, proof, parts, removed, *, flag=0
):
    if parts == proof["parts"] and seed == new_seed:
        return False
    candidate = {**proof, "parts": parts}
    edge = boundary * bridge.US
    if (
        len(parts) > bridge.MAX_PARTS
        or len(_encode_tail([left, {"us": new_seed}, candidate]).encode())
        > bridge.MAX_TAIL_BYTES
    ):
        removed += bridge.bounds(parts, edge)
        candidate["parts"] = []
        new_seed = 0
        flag = bridge.SATURATED
    # A refinement with unchanged coverage still saves its evidence.
    _save_tail(db, role, channel, boundary, [left, {"us": new_seed}, candidate])
    if not removed:
        return False
    covered, weighted = bridge.projection(candidate, edge, left["value"])
    updated = db.execute(
        "UPDATE aggregates SET covered=?,weighted=?,interruptions=(interruptions+1)|? "
        "WHERE seq=? AND window=? AND series=(SELECT id FROM aggregate_series WHERE signature=?)",
        (
            covered,
            weighted,
            flag,
            proof["aggregate"],
            boundary - resolution(role),
            proof["signature"],
        ),
    ).rowcount
    if updated:
        for start, end in removed:
            _gap_ticks(
                db,
                "boundary_coverage_invalidated",
                left["source_id"],
                role,
                channel,
                start,
                end,
            )
    return bool(updated)


def safe_heater_power(value):
    return value is None or value <= MAX_HEATER_POWER_W


def decode_heater_receipts(value):
    if len(value) > 10924:
        raise ValueError("heater_receipts_limit")
    raw = base64.b64decode(value, validate=True)
    if len(raw) % 32 or len(raw) > HEATER_RECEIPT_LIMIT * 32:
        raise ValueError("invalid_heater_receipts")
    receipts = {
        raw[offset : offset + 32].hex(): None for offset in range(0, len(raw), 32)
    }
    if len(receipts) * 32 != len(raw):
        raise ValueError("duplicate_heater_receipts")
    return receipts


def load_heater_receipts(db):
    item = db.execute(
        "SELECT value FROM metadata WHERE key=?", (HEATER_RECEIPTS_KEY,)
    ).fetchone()
    return decode_heater_receipts(item[0]) if item else {}


def save_heater_receipts(db, receipts):
    value = base64.b64encode(b"".join(bytes.fromhex(key) for key in receipts)).decode(
        "ascii"
    )
    db.execute(
        "INSERT OR REPLACE INTO metadata VALUES(?,?)",
        (HEATER_RECEIPTS_KEY, value),
    )


def remember_heater_receipts(db, ids):
    if not ids:
        return
    receipts = load_heater_receipts(db)
    for identifier in ids:
        receipts.pop(identifier, None)
        receipts[identifier] = None
    while len(receipts) > HEATER_RECEIPT_LIMIT:
        receipts.pop(next(iter(receipts)))
    save_heater_receipts(db, receipts)


def _save_tail(db, role, channel, boundary, tail):
    db.execute(
        "INSERT OR REPLACE INTO archive_state VALUES(?,?,?,?)",
        (
            role,
            channel,
            boundary,
            _encode_tail(tail),
        ),
    )


def _encode_tail(tail):
    return json.dumps(tail, separators=(",", ":"), allow_nan=False)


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
    return _proof_cutoff(db, BOUNDARY_PROOF_KEY)


def legacy_heater_through(db):
    """E totals lack the separation between interior and revisable support."""
    return _proof_cutoff(db, HEATER_PROOF_KEY)


def _proof_cutoff(db, key):
    marker = db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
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
    legacy = record.heater_id and state == 3 and channel == "live"
    if (
        (role, channel, bucket, window, received)
        != (
            record.role,
            "live" if legacy else channel_of(record),
            bucket_of(record),
            window_of(record.effective_at, None if legacy else role),
            record.collected_at,
        )
        or state
        not in (
            (3,)
            if role in HEATER_TEXT or role in AIRFLOW_ROLES
            else (0, 1, 2, 3)
            if record.heater_id
            else (0, 1, 2)
        )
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
    if (
        not row.get("heater_id")
        and db.execute(
            "SELECT count(*) FROM aggregate_series WHERE role NOT GLOB 'heater_*'"
        ).fetchone()[0]
        >= MAX_SERIES
    ):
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
        or role not in NUMERIC_ROLES
        or channel != ("recorder" if row["origin"] == "recorder" else "live")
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
    return 30 if role in POWER_ROLES else WINDOW_SECONDS


def can_integrate(row):
    return (
        row["origin"] == "direct"
        and row["kind"] == "report"
        and row["quality"] == "valid"
        and row["freshness"] == "fresh"
        and row["value"] is not None
        and (row["role"] != "heater_power" or safe_heater_power(row["value"]))
        and (
            not row.get("heater_id")
            or (
                row["binding_id"]
                and row["assumed_state"] is not True
                and row["source_identity"] in ("registry_verified", "entity_id_only")
            )
        )
    )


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
        or not can_integrate(left)
        or (left.get("heater_id") and not can_integrate(right))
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
    auxiliary = role in HEATER_NUMERIC
    if auxiliary and previous:
        # Never carry a legacy E crossing into an E.1 projection.
        previous[1] = (
            0
            if len(previous) == 3 and isinstance(previous[2], list)
            else _heater_seed_us(previous[1])
        )
    aggregates = {}
    durations = {}
    end = window + resolution(role)
    # A withdrawal describes exposed stats, not an additional missing report.
    gaps = []
    producer_gaps = {}
    convert = bridge.ticks if auxiliary else seconds
    for source, a, b in db.execute(
        "SELECT source,start,end FROM discontinuities WHERE role=? AND start<=? AND end>=? "
        "AND reason!='boundary_coverage_invalidated' AND (NOT ? OR reason!='late_not_integrated')",
        (
            role,
            timestamp(end + WINDOW_SECONDS),
            timestamp(window - WINDOW_SECONDS),
            role in HEATER_NUMERIC,
        ),
    ):
        target = (
            producer_gaps.setdefault(source, []) if role in HEATER_NUMERIC else gaps
        )
        target.append((convert(a), convert(b)))
    for (lost,) in db.execute(
        "SELECT value FROM metadata WHERE key='gap_details_lost_until' "
        "OR (key='heater_gap_lost_until' AND ?)",
        (role in HEATER_NUMERIC,),
    ):
        gaps.append((-math.inf, convert(lost)))

    def add_interval(left, right, *, outgoing=False):
        if role not in NUMERIC_ROLES or left is None:
            return 0
        row, valid_for = left[:2]
        if role == "heater_power" and not safe_heater_power(row["value"]):
            return 0
        applicable = (
            gaps + producer_gaps[row["source_id"]]
            if row["source_id"] in producer_gaps
            else gaps
        )
        a = convert(HistoricalObservation(**row).effective_at)
        b = convert(HistoricalObservation(**right[0]).effective_at)
        validity = min(
            valid_for, right[1], interval_limit(role) * (bridge.US if auxiliary else 1)
        )
        duration = (
            (
                max(0, min(b, end * bridge.US) - max(a, window * bridge.US))
                if (
                    0 < b - a <= validity
                    and dimension(row) == dimension(right[0])
                    and can_integrate(row)
                    and can_integrate(right[0])
                    and not any(x <= b and y >= a for x, y in applicable)
                )
                else 0
            )
            if auxiliary
            else interval(row, right[0], validity, window, end, applicable)
        )
        if (
            not duration
            and window_of(HistoricalObservation(**row).effective_at, role) != window
        ):
            return 0
        key = _series(db, row)
        stats = aggregates.setdefault(key, _empty())
        if duration:
            if auxiliary and outgoing:
                return key, duration
            if auxiliary:
                durations[key] = durations.get(key, 0) + duration
                stats["covered"] = durations[key] / bridge.US
                duration /= bridge.US
            else:
                stats["covered"] += duration
            stats["weighted"] += row["value"] * duration
        elif b > a:
            stats["interruptions"] += 1
        return duration

    last = None
    last_seq = None
    for item in cursor:
        row = checked(item[:8])
        check_tag(row, item[8:])
        current = (row, bridge.validity_us(item[-1]) if auxiliary else item[-1])
        stamp = HistoricalObservation(**row).effective_at
        if role == "heater_power" and not safe_heater_power(row["value"]):
            add_interval(previous, current)
            db.execute(
                "UPDATE observation_tags SET state=3,valid_for=0 WHERE seq=?",
                (item[0],),
            )
            previous = last = (row, 0)
            last_seq = item[0]
            continue
        transition = previous is None or semantic(previous[0]) != semantic(row)
        daily_anchor = previous is not None and (
            seconds(HistoricalObservation(**previous[0]).effective_at) // 86400
            != seconds(stamp) // 86400
        )
        if transition or daily_anchor:
            bucket = (
                "heaters"
                if role in HEATER_NUMERIC
                else "recorder"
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
        last_seq = item[0]
    if last is None:
        return
    successor = db.execute(
        "SELECT o.*,t.role,t.channel,t.bucket,t.window,t.received,t.state,t.valid_for FROM observations o JOIN observation_tags t USING(seq) "
        "WHERE t.role=? AND t.channel=? AND t.window>? AND t.state=0 "
        "ORDER BY o.stamp,o.acquisition_order,o.seq LIMIT 1",
        (role, channel, window),
    ).fetchone()
    right_key = None
    proof = None
    proof_series = None
    if successor:
        row = checked(successor[:8])
        check_tag(row, successor[8:])
        successor_validity = (
            bridge.validity_us(successor[-1]) if auxiliary else successor[-1]
        )
        contribution = add_interval(last, (row, successor_validity), outgoing=auxiliary)
        if auxiliary and contribution:
            proof_series, _ = contribution
            stats = aggregates[proof_series]
            left, validity = last
            cap = interval_limit(role) * bridge.US
            proof = {
                "v": bridge.VERSION,
                "signature": digest(dimension(left)),
                "base_us": durations.get(proof_series, 0),
                "base_ws": stats["weighted"],
                "parts": [
                    [
                        bridge.endpoint(
                            HistoricalObservation(**left).effective_at,
                            left["acquisition_order"],
                            last_seq,
                            min(cap, validity),
                        ),
                        bridge.endpoint(
                            successor[2],
                            successor[5],
                            successor[0],
                            min(cap, successor_validity),
                        ),
                    ]
                ],
            }
            proof["initial"] = proof["parts"][0]
            stats["covered"], stats["weighted"] = bridge.projection(
                proof, end * bridge.US, left["value"]
            )
        elif contribution:
            # Record the witness at the exact point coverage has been added,
            # including a valid bridge whose power happens to be zero.
            right_key = (successor[2], successor[5], successor[0])
    if aggregates:
        for marker in (
            (BOUNDARY_PROOF_KEY, HEATER_PROOF_KEY)
            if auxiliary
            else (BOUNDARY_PROOF_KEY,)
        ):
            db.execute(
                "INSERT OR IGNORE INTO metadata SELECT ?,coalesce("
                "(SELECT seq FROM sqlite_sequence WHERE name='aggregates'),0)",
                (marker,),
            )
    for series, stats in aggregates.items():
        if not all(
            math.isfinite(stats[key]) for key in ("total", "weighted", "covered")
        ):
            raise ValueError("aggregate_overflow")
        inserted = db.execute(
            "INSERT INTO aggregates(series,window,count,reports,valid_count,first_stamp,last_stamp,"
            "first_value,last_value,minimum,maximum,total,weighted,covered,interruptions) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (series, window, *stats.values()),
        )
        if series == proof_series:
            proof["aggregate"] = inserted.lastrowid
    tail = (
        [last[0], {"us": last[1]}, proof]
        if auxiliary
        else (
            [*last, right_key]
            if role in NUMERIC_ROLES and channel != "recorder"
            else last
        )
    )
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


def _trim_heater_raw(db, excess, checked):
    """Water-fill the shared remainder; one quiet field loses its last row last."""
    removed = 0
    groups = db.execute(
        "SELECT role,channel,count(*) FROM observation_tags WHERE bucket='heaters' "
        "GROUP BY role,channel ORDER BY count(*) DESC,role,channel"
    ).fetchall()
    # Absolute per-role caps first, then share remaining pressure by occupancy.
    counts = []
    for role, channel, count in groups:
        n = max(0, count - HEATER_RAW_LIMIT.get(role, 577))
        counts.append([count - n, role, channel, n])
        excess -= n
    if excess > 0:
        low, high = 0, max(row[0] for row in counts)
        while low < high:
            mid = (low + high) // 2
            if sum(max(0, row[0] - mid) for row in counts) > excess:
                low = mid + 1
            else:
                high = mid
        for row in counts:
            n = max(0, row[0] - low)
            row[0] -= n
            row[3] += n
            excess -= n
        for row in counts:
            if excess and row[0] == low:
                row[3] += 1
                excess -= 1
    for _, role, channel, n in counts:
        if n:
            removed += evict_raw(
                db, "t.role=? AND t.channel=?", (role, channel), n, checked, "heaters"
            )
    return removed


def _trim_heater_archive(db, kind, limit):
    """Remove the oldest evidence of the most represented heater/role first."""
    if kind == "aggregate":
        table = "aggregates"
        source = (
            "aggregates a JOIN aggregate_series s ON s.id=a.series "
            "WHERE s.role GLOB 'heater_*'"
        )
        seq, group, order = (
            "a.seq",
            "s.role,json_extract(s.payload,'$.heater_id')",
            "a.window",
        )
    else:
        table = "transitions"
        source = "transitions WHERE bucket='heaters'"
        seq, group, order = "seq", "role,json_extract(payload,'$.heater_id')", "stamp"
    excess = db.execute("SELECT count(*) FROM " + source).fetchone()[0] - limit
    if excess > 0:
        db.execute(
            f"DELETE FROM {table} WHERE seq IN (SELECT {seq} FROM {source} "
            f"ORDER BY row_number() OVER (PARTITION BY {group} ORDER BY {order} DESC,{seq} DESC) DESC,"
            f"{order},{seq} LIMIT ?)",
            (excess,),
        )
        _count_eviction(db, kind + "_heaters", kind, excess)
    return excess > 0


def evict_raw(db, predicate, args, count, checked, category=None):
    """Bound the selected IDs and seal whole affected windows before deletion."""
    removed = 0
    while count > 0:
        victims = db.execute(
            "SELECT t.seq,t.role,t.channel,t.window,t.state,o.id FROM observation_tags t "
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
        remember_heater_receipts(db, [v[5] for v in victims if v[1] in HEATER_NUMERIC])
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


def page_pressure(db):
    pages = db.execute("PRAGMA page_count").fetchone()[0]
    free = db.execute("PRAGMA freelist_count").fetchone()[0]
    ceiling = db.execute("PRAGMA max_page_count").fetchone()[0]
    return max(0, pages - free - (ceiling * 15 // 16))


def _trim_airflow_transitions(db, count, role=None):
    where = "bucket='airflow'" + (" AND role=?" if role else "")
    n = db.execute(
        f"DELETE FROM transitions WHERE seq IN (SELECT seq FROM transitions WHERE {where} "
        "ORDER BY stamp,acquisition_order,seq LIMIT ?)",
        (role, count) if role else (count,),
    ).rowcount
    _count_eviction(db, "transition_airflow", "transition", n)


def count_airflow_admission_drops(db, count):
    _count_eviction(db, "airflow_admission", "raw", count)


def trim_airflow_gaps(db, count):
    roles = ",".join("?" for _ in AIRFLOW_ROLES)
    return [
        identifier
        for (identifier,) in db.execute(
            "DELETE FROM discontinuities WHERE id IN (SELECT id FROM discontinuities "
            f"WHERE role IN ({roles}) ORDER BY end,id LIMIT ?) RETURNING id",
            (*AIRFLOW_ROLES, count),
        )
    ]


def maintain(db, now, cutoff, max_rows, checked, discarded_airflow_gaps):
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
        "SELECT role,channel,window,max(received) FROM observation_tags WHERE channel!='recorder' AND state=0 "
        "AND window+CASE WHEN role GLOB 'heater_*' THEN ? ELSE ? END<=? GROUP BY role,channel,window "
        "ORDER BY role,channel,window",
        (HEATER_WINDOW, WINDOW_SECONDS, settled),
    ).fetchall():
        if last_received > settled_at:
            blocked_roles.add((role, channel))
        if (role, channel) in blocked_roles:
            continue  # Never seal beyond the first unsettled pending window.
        seal(db, role, channel, window, checked)
    raw_cutoff = timestamp(now.timestamp() - RAW_SECONDS)
    evict_raw(db, "t.received < ?", (raw_cutoff,), max_rows + 256, checked)
    capacity = 0
    for role, count in db.execute(
        "SELECT role,count(*) FROM observation_tags WHERE bucket='airflow' GROUP BY role"
    ).fetchall():
        if count > RAW_PER_ROLE:
            capacity += evict_raw(
                db,
                "t.bucket='airflow' AND t.role=?",
                (role,),
                count - RAW_PER_ROLE,
                checked,
                "airflow",
            )
    if pressure := page_pressure(db):
        capacity += evict_raw(
            db, "t.bucket='airflow'", (), 2 * pressure, checked, "airflow"
        )
        if pressure := page_pressure(db):
            _trim_airflow_transitions(db, 2 * pressure)
        if page_pressure(db):
            # F details carry no numeric continuity proof. Do not keep their
            # pages at the expense of previously accepted auxiliary facts.
            discarded_airflow_gaps.extend(trim_airflow_gaps(db, -1))
    for bucket, count in db.execute(
        "SELECT bucket,count(*) FROM observation_tags GROUP BY bucket"
    ).fetchall():
        excess = count - min(RAW_BUDGETS[bucket], max_rows)
        if bucket == "heaters":
            # Leave space for the next primary batch and its indexes. Use
            # occupied pages, not the high-water file size (free pages reuse).
            pressure = page_pressure(db)
            excess = max(excess, min(count, 2 * pressure))
            capacity += _trim_heater_raw(db, excess, checked)
        elif excess > 0:
            capacity += evict_raw(db, "t.bucket=?", (bucket,), excess, checked, bucket)
    # A deliberately smaller caller cap is still a hard global cap. Imports
    # lose space before core live observations, after supplementary raw facts.
    excess = db.execute("SELECT count(*) FROM observations").fetchone()[0] - max_rows
    if excess > 0:
        removed = evict_raw(db, "t.bucket='airflow'", (), excess, checked, "airflow")
        capacity += removed
        excess -= removed
    if excess > 0:
        # Optional data uses spare capacity only, even with a reduced global cap.
        if db.execute(
            "SELECT 1 FROM observation_tags WHERE bucket='heaters' LIMIT 1"
        ).fetchone():
            optional = db.execute(
                "SELECT count(*) FROM observation_tags WHERE bucket='heaters'"
            ).fetchone()[0]
            n = _trim_heater_raw(db, min(optional, excess), checked)
            capacity += n
            excess -= n
    if excess > 0:
        removed = evict_raw(db, "t.bucket='recorder'", (), excess, checked, "recorder")
        capacity += removed
        if excess > removed:
            capacity += evict_raw(db, "1", (), excess - removed, checked, "global")
    db.execute(
        "DELETE FROM archive_state WHERE role GLOB 'heater_*' AND sealed_before<=? "
        "AND NOT EXISTS (SELECT 1 FROM observation_tags t WHERE t.role=archive_state.role "
        "AND t.channel=archive_state.channel AND state=0)",
        (seconds(cutoff),),
    )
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
    pruned = False
    if new_aggregates:
        # Oldest supplementary series retire as a unit, without consuming a
        # primary series slot. Aggregate IDs and high-water remain monotonic.
        retired = db.execute(
            "SELECT s.id,count(a.seq) FROM aggregate_series s JOIN aggregates a "
            "ON a.series=s.id WHERE s.role GLOB 'heater_*' GROUP BY s.id "
            "ORDER BY max(a.window) DESC,s.id DESC LIMIT -1 OFFSET ?",
            (HEATER_SERIES_LIMIT,),
        ).fetchall()
        for series, n in retired:
            db.execute("DELETE FROM aggregates WHERE series=?", (series,))
            db.execute("DELETE FROM aggregate_series WHERE id=?", (series,))
            _count_eviction(db, "aggregate_heaters", "aggregate", n)
        pruned = _trim_heater_archive(db, "aggregate", HEATER_AGGREGATE_LIMIT)
    counts = (
        db.execute(
            "SELECT s.role,s.channel,count(*) FROM aggregates a JOIN aggregate_series s ON s.id=a.series "
            "WHERE s.role NOT GLOB 'heater_*' GROUP BY s.role,s.channel"
        ).fetchall()
        if new_aggregates
        else ()
    )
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
    for role, count in db.execute(
        "SELECT role,count(*) FROM transitions WHERE bucket='airflow' GROUP BY role"
    ).fetchall():
        if count > TRANSITIONS_PER_ROLE:
            _trim_airflow_transitions(db, count - TRANSITIONS_PER_ROLE, role)
    for bucket, count in counts:
        if bucket == "airflow":
            continue  # Independent limits for each declaration.
        excess = count - TRANSITION_BUDGETS[bucket]
        if excess > 0:
            if bucket == "heaters":
                _trim_heater_archive(db, "transition", TRANSITION_BUDGETS[bucket])
                continue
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
    heater_through = legacy_heater_through(db)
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
    if any(
        n > (HEATER_SERIES_LIMIT if heater else MAX_SERIES)
        for heater, n in db.execute(
            "SELECT role GLOB 'heater_*',count(*) FROM aggregate_series GROUP BY 1"
        )
    ):
        raise ValueError("series_limit")
    for signature, role, channel, payload in db.execute(
        "SELECT signature,role,channel,payload FROM aggregate_series"
    ):
        check_series(payload, signature, role, channel)
    if db.execute("SELECT count(*) FROM aggregates").fetchone()[0] > MAX_AGGREGATES:
        raise ValueError("aggregate_limit")
    if (
        db.execute(
            "SELECT count(*) FROM aggregate_series s JOIN aggregates a ON a.series=s.id "
            "WHERE s.role GLOB 'heater_*'"
        ).fetchone()[0]
        > HEATER_AGGREGATE_LIMIT
    ):
        raise ValueError("aggregate_limit")
    for item in db.execute(
        "SELECT a.*,s.payload FROM aggregates a LEFT JOIN aggregate_series s ON s.id=a.series"
    ):
        aggregate_record(
            item, legacy_through=legacy_through, heater_through=heater_through
        )
    if any(
        n > (HEATER_STREAM_LIMIT if heater else 20)
        for heater, n in db.execute(
            "SELECT role GLOB 'heater_*',count(*) FROM archive_state GROUP BY 1"
        )
    ):
        raise ValueError("archive_state_limit")
    for role, channel, sealed, tail in db.execute("SELECT * FROM archive_state"):
        if (
            len(tail.encode())
            > (bridge.MAX_TAIL_BYTES if role in HEATER_NUMERIC else 2200)
            or type(sealed) is not int
            or sealed % resolution(role)
            or role not in ROLES - HEATER_TEXT - set(AIRFLOW_ROLES)
            or (
                (len(channel) != 64 or set(channel) - set("0123456789abcdef"))
                if role in HEATER_NUMERIC
                else channel not in ("live", "recorder")
            )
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
        if role in HEATER_NUMERIC and isinstance(validity, dict):
            validity = _heater_seed_us(validity) / bridge.US
        # The old list witness was sealed with seconds as stored. Validate
        # that historical inequality before any quantization for E.1 use.
        if (
            (role, channel) != (row["role"], channel_of(HistoricalObservation(**row)))
            or type(validity) not in (int, float)
            or not 0 <= validity <= 86400
        ):
            raise ValueError("archive_state_invalid")
        if (
            window_of(HistoricalObservation(**row).effective_at, role)
            + resolution(role)
            != sealed
        ):
            raise ValueError("archive_frontier_invalid")
        if len(saved) == 3 and saved[2] is not None:
            key = saved[2]
            if isinstance(key, dict):
                _validate_heater_bridge(db, role, sealed, row, key, heater_through)
                continue
            if (
                channel == "recorder"
                or role not in NUMERIC_ROLES
                or not isinstance(key, list)
                or len(key) != 3
                or not isinstance(key[0], str)
                or len(key[0]) > 40
                or utc(datetime.fromisoformat(key[0])) != key[0]
                or not (sealed - resolution(role) if role in HEATER_NUMERIC else sealed)
                <= seconds(key[0])
                < sealed + WINDOW_SECONDS
                or type(key[1]) is not int
                or not 0 <= key[1] < 2**63
                or type(key[2]) is not int
                or not 1 <= key[2] < 2**63
            ):
                raise ValueError("boundary_proof_invalid")
            # The successor need not be retained; verify the left report,
            # maximum interval and the retained aggregate (if not evicted).
            left_time = seconds(HistoricalObservation(**row).effective_at)
            duration = min(sealed, seconds(key[0])) - left_time
            retained = db.execute(
                "SELECT a.seq,a.covered FROM aggregates a JOIN aggregate_series s ON s.id=a.series "
                "WHERE a.window=? AND s.signature=?",
                (sealed - resolution(role), digest(dimension(row))),
            ).fetchone()
            if (
                not can_integrate(row)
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
        if (identifier, stamp, order, role) != (
            row["observation_id"],
            HistoricalObservation(**row).effective_at,
            row["acquisition_order"],
            row["role"],
        ) or not valid_transition_bucket(role, bucket, anchor):
            raise ValueError("transition_mismatch")
    for table, limit in (
        ("observation_tags", RAW_PER_ROLE),
        ("transitions", TRANSITIONS_PER_ROLE),
    ):
        if db.execute(
            f"SELECT 1 FROM {table} WHERE bucket='airflow' GROUP BY role HAVING count(*)>? LIMIT 1",
            (limit,),
        ).fetchone():
            raise ValueError("airflow_budget")
    if db.execute("SELECT count(*) FROM retention_events").fetchone()[0] > 26:
        raise ValueError("retention_metadata_limit")
    for category, *counts in db.execute("SELECT * FROM retention_events"):
        if category not in (
            set(RAW_BUDGETS)
            | {"global", "aggregate_heaters", "airflow_admission"}
            | {
                "aggregate_" + role + "_" + channel
                for role in NUMERIC_ROLES
                for channel in ("live", "recorder")
            }
            | {"transition_" + key for key in TRANSITION_BUDGETS}
        ) or any(type(n) is not int or n < 0 for n in counts):
            raise ValueError("retention_metadata_invalid")


def valid_transition_bucket(role, bucket, anchor):
    return (
        bucket in TRANSITION_BUDGETS
        and (bucket == "heaters") == (role in HEATER_DOMAINS)
        and (bucket == "airflow") == (role in AIRFLOW_ROLES)
        and anchor in ((0, 2) if role in AIRFLOW_ROLES else (0, 1, 2, 3))
    )


def _validate_heater_bridge(db, role, sealed, row, proof, heater_through):
    edge = sealed * bridge.US
    left_time = bridge.ticks(HistoricalObservation(**row).effective_at)
    limit = interval_limit(role) * bridge.US
    if (
        role not in HEATER_NUMERIC
        or not can_integrate(row)
        or set(proof)
        != {"v", "signature", "aggregate", "base_us", "base_ws", "initial", "parts"}
        or type(proof["v"]) is not int
        or proof["v"] != bridge.VERSION
        or proof["signature"] != digest(dimension(row))
        or type(proof["aggregate"]) is not int
        or not heater_through < proof["aggregate"] <= _aggregate_sequence(db)
        or type(proof["base_us"]) is not int
        or not 0 <= proof["base_us"] <= left_time - edge + resolution(role) * bridge.US
        or type(proof["base_ws"]) not in (int, float)
        or not -(resolution(role) + 1) * MAX_HEATER_POWER_W
        <= proof["base_ws"]
        <= (resolution(role) + 1) * MAX_HEATER_POWER_W
        or (not proof["base_us"] and proof["base_ws"])
        or (role == "heater_power" and proof["base_ws"] < 0)
        or not isinstance(proof["parts"], list)
        or len(proof["parts"]) > bridge.MAX_PARTS
        or not isinstance(proof["initial"], list)
        or len(proof["initial"]) != 2
    ):
        raise ValueError("invalid_heater_bridge")
    initial_left, initial_right = proof["initial"]
    bridge.check_endpoint(initial_left, limit)
    bridge.check_endpoint(initial_right, limit)
    if (
        initial_left[0][:2] != [left_time, row["acquisition_order"]]
        or not left_time < edge <= initial_right[0][0]
        or not bridge.supports(initial_left, initial_right, limit)
    ):
        raise ValueError("invalid_heater_bridge")
    last = None
    for pair in proof["parts"]:
        if not isinstance(pair, list) or len(pair) != 2:
            raise ValueError("invalid_heater_bridge")
        a, b = pair
        bridge.check_endpoint(a, limit)
        bridge.check_endpoint(b, limit)
        if (
            not left_time <= a[0][0] < edge
            or not initial_left[0] <= a[0] < b[0] <= initial_right[0]
            or (a[0] == initial_left[0] and a != initial_left)
            or (b[0] == initial_right[0] and b != initial_right)
            or not bridge.supports(a, b, limit)
            or (
                last is not None and (last[0] > a[0] or (last[0] == a[0] and last != a))
            )
        ):
            raise ValueError("invalid_heater_bridge")
        last = b
    stored = db.execute(
        "SELECT a.window,s.signature,a.covered,a.weighted,a.interruptions FROM aggregates a "
        "JOIN aggregate_series s ON s.id=a.series WHERE a.seq=?",
        (proof["aggregate"],),
    ).fetchone()
    if stored and (
        stored[:2] != (sealed - resolution(role), proof["signature"])
        or stored[2:4] != bridge.projection(proof, edge, row["value"])
        or (stored[4] & bridge.SATURATED and proof["parts"])
    ):
        raise ValueError("heater_bridge_projection_mismatch")


def aggregate_record(item, *, legacy_through, heater_through):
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
    auxiliary = row["role"] in HEATER_NUMERIC
    heater_legacy = auxiliary and seq <= heater_through
    width = resolution(row["role"])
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
                "power" if row["role"] in POWER_ROLES else row["role"],
                row["unit"],
            )
            is None
        ):
            raise ValueError("invalid_aggregate_value")
    if (
        row["role"] not in NUMERIC_ROLES
        or type(window) is not int
        or window % width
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
        or not 0 <= covered <= width
        or (
            auxiliary
            and not heater_legacy
            and row["role"] == "heater_power"
            and weighted < 0
        )
        or (count == 0) != (first_stamp is None and last_stamp is None)
        or (
            count
            and not timestamp(window)
            <= first_stamp
            <= last_stamp
            < timestamp(window + width)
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
        or (covered and not can_integrate(row))
    ):
        raise ValueError("invalid_aggregate")
    unknown = heater_legacy or (covered > 0 and seq <= legacy_through)
    flags = interruptions & bridge.FLAGS if auxiliary and not heater_legacy else 0
    coverage_status = (
        "legacy_heater_bridge_unknown"
        if heater_legacy
        else "legacy_boundary_unknown"
        if unknown
        else "heater_bridge_saturated"
        if flags & bridge.SATURATED
        else "heater_gap_conservative"
        if flags & bridge.GAP_UNCERTAIN
        else "computed"
        if covered
        else "not_covered"
    )
    return {
        **dimension(row),
        "record_type": "aggregate",
        "resolution_seconds": width,
        "window_start": timestamp(window),
        "window_end": timestamp(window + width),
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
        "uncovered_seconds": None if unknown or flags else width - covered,
        "interruptions": interruptions ^ flags,
        "estimated_electric_energy_wh": weighted / 3600
        if row["role"] in POWER_ROLES and covered and not unknown
        else None,
        "energy_basis": "estimated_from_power" if row["role"] in POWER_ROLES else None,
        "aggregation_contract": "bounded_left_hold_between_reports_v1",
        "sealed": True,
    }
