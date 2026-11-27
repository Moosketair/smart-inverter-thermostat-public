"""Owned, transactional SIT SQLite only. All methods run in the HA executor."""

import heapq
import json
import math
import sqlite3
import stat
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path

from . import history_retention as retention
from .const import SOURCE_FIELDS
from .history import (
    MAX_DISCONTINUITIES,
    HistoricalObservation,
    digest,
    record_defaults,
    utc,
    validate_discontinuity,
    validate_record,
)

DB_VERSION = 3
APPLICATION_ID = 0x53495432
MAX_ROWS = 50000
MAX_BYTES = 128 * 1024 * 1024
MAX_BATCH = 256
MAX_PAYLOAD = 2048
MAX_GAPS = MAX_DISCONTINUITIES


class StorageError(Exception):
    """Safe status code, never a path or backend exception."""


class HistoryStore:
    def __init__(
        self,
        path: Path,
        *,
        owner: str | None = None,
        retention_days: int = 90,
        max_rows: int = MAX_ROWS,
        max_bytes: int = MAX_BYTES,
        max_age: int = 900,
    ) -> None:
        self.path = path
        self.owner = owner or digest(path.name)
        self.retention_days = retention_days
        self.max_rows = min(max_rows, MAX_ROWS)
        self.max_bytes = min(max_bytes, MAX_BYTES)
        self.created_on_initialize = False
        self.max_age = max_age

    def _paths(self):
        paths = [self.path, Path(str(self.path) + "-journal")]
        for parent in self.path.parents:
            if parent.is_symlink():
                raise StorageError("unsafe_path")
        for path in paths:
            if path.is_symlink():
                raise StorageError("unsafe_path")
            if path.exists():
                info = path.stat()
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise StorageError("unsafe_path")
        if any(
            Path(str(self.path) + suffix).exists()
            or Path(str(self.path) + suffix).is_symlink()
            for suffix in ("-wal", "-shm")
        ):
            raise StorageError("unexpected_sidecar")
        journal = paths[1]
        if journal.exists():
            with journal.open("rb") as stream:
                header = stream.read(28)
            # Only SQLite rollback journals; refuse arbitrary neighboring files.
            if len(header) < 28 or header[:8] not in (
                b"\xd9\xd5\x05\xf9\x20\xa1\x63\xd7",
                bytes(8),
            ):
                raise StorageError("suspect_journal")
            sector = int.from_bytes(header[20:24], "big")
            if (
                sector not in (512, 1024, 2048, 4096)
                or int.from_bytes(header[24:28], "big") != 4096
                or not 1
                <= int.from_bytes(header[16:20], "big")
                <= self.max_bytes // 4096
                or not sector <= journal.stat().st_size <= self.max_bytes * 2
            ):
                raise StorageError("suspect_journal")
        return paths

    def _reader(self):
        # Immutable inspection never triggers journal recovery or writes.
        return closing(
            sqlite3.connect(
                self.path.absolute().as_uri() + "?mode=ro&immutable=1", uri=True
            )
        )

    def _ownership(self, *, allow_v2=False):
        self._paths()
        with self._reader() as db:
            if db.execute("PRAGMA user_version").fetchone()[0] == 1:
                raise StorageError("legacy_requires_confirmation")
            if db.execute("PRAGMA application_id").fetchone()[
                0
            ] != APPLICATION_ID or db.execute("PRAGMA user_version").fetchone()[
                0
            ] not in ((2, DB_VERSION) if allow_v2 else (DB_VERSION,)):
                raise StorageError("incompatible_schema")
            marker = db.execute(
                "SELECT value FROM metadata WHERE key='owner'"
            ).fetchone()
            if not marker or marker[0] != self.owner:
                raise StorageError("foreign_owner")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if self._schema_objects(db) != self._recognized_schema(version):
                raise StorageError("unrecognized_schema")

    @staticmethod
    def _schema_objects(db):
        # Include autoindexes, sqlite_sequence, views, triggers and all indexes.
        # Whitespace/case differences alone do not constitute a foreign schema.
        objects = {
            (kind, name, table): "".join(sql.lower().split()) if sql else None
            for kind, name, table, sql in db.execute(
                "SELECT type,name,tbl_name,sql FROM sqlite_master"
            )
        }
        # DDL whitespace normalization alone can hide token-boundary changes
        # (TEXT NOT NULL versus a type named TEXTNOT followed by NULL).
        columns = {
            table: tuple(db.execute(f"PRAGMA table_xinfo({table})"))
            for table in (
                "observations",
                "metadata",
                "discontinuities",
                "sqlite_sequence",
                "observation_tags",
                "archive_state",
                "aggregate_series",
                "aggregates",
                "transitions",
                "retention_events",
            )
        }
        return objects, columns

    @staticmethod
    @lru_cache(maxsize=2)
    def _recognized_schema(version=DB_VERSION):
        with closing(sqlite3.connect(":memory:")) as db:
            HistoryStore._schema(db, version=version)
            return HistoryStore._schema_objects(db)

    @contextmanager
    def _connect(self, *, creating=False, allow_v2=False):
        if creating:
            self._paths()
        else:
            self._ownership(allow_v2=allow_v2)
        db = sqlite3.connect(self.path, timeout=2)
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA journal_mode=DELETE")
            db.execute("PRAGMA temp_store=MEMORY")
            db.execute("PRAGMA cache_size=-2048")
            db.execute(f"PRAGMA max_page_count={self.max_bytes // 4096}")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _schema(db, *, version=DB_VERSION):
        db.execute("""
            CREATE TABLE observations(
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE, stamp TEXT NOT NULL,
                match_key TEXT NOT NULL, origin TEXT NOT NULL,
                acquisition_order INTEGER NOT NULL DEFAULT 0,
                cache_key TEXT, payload TEXT NOT NULL)
        """)
        db.execute(
            "CREATE INDEX observation_time ON observations(stamp,acquisition_order,seq)"
        )
        db.execute("CREATE INDEX observation_match ON observations(match_key)")
        db.execute("CREATE INDEX observation_cache ON observations(cache_key)")
        db.execute("CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL)")
        db.execute("""
            CREATE TABLE discontinuities(
                id TEXT PRIMARY KEY, source TEXT NOT NULL, role TEXT NOT NULL,
                start TEXT NOT NULL, end TEXT NOT NULL, reason TEXT NOT NULL,
                count INTEGER NOT NULL)
        """)
        if version == DB_VERSION:
            retention.schema(db)
        db.execute(f"PRAGMA user_version={version}")
        db.execute(f"PRAGMA application_id={APPLICATION_ID}")

    @staticmethod
    def _checked(item):
        _, identifier, stamp, match, origin, order, cache, payload = item
        if len(payload.encode()) > MAX_PAYLOAD:
            raise StorageError("record_limit")
        row = record_defaults(json.loads(payload))
        validate_record(row)
        record = HistoricalObservation(**row)
        if (
            identifier != record.observation_id
            or stamp != record.effective_at
            or match != record.match_key
            or origin != record.origin
            or order != record.acquisition_order
            or cache != record.cache_key
        ):
            raise StorageError("index_payload_mismatch")
        return row

    def _validate(self, db, *, version=DB_VERSION):
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise StorageError("corrupt")
        if db.execute("PRAGMA page_size").fetchone()[0] != 4096:
            raise StorageError("incompatible_page_size")
        if db.execute("SELECT count(*) FROM observations").fetchone()[0] > MAX_ROWS:
            raise StorageError("row_limit")
        for item in db.execute("SELECT * FROM observations"):
            self._checked(item)
        if db.execute("SELECT count(*) FROM metadata").fetchone()[0] > 20:
            raise StorageError("metadata_limit")
        for key, value in db.execute("SELECT key,value FROM metadata"):
            self._validate_metadata(key, value)
        highest = db.execute(
            "SELECT coalesce(max(acquisition_order),0) FROM observations"
        ).fetchone()[0]
        saved_order = db.execute(
            "SELECT value FROM metadata WHERE key='acquisition_high_water'"
        ).fetchone()
        if int(saved_order[0] if saved_order else 0) < highest:
            raise StorageError("invalid_acquisition_checkpoint")
        if db.execute("SELECT count(*) FROM discontinuities").fetchone()[0] > MAX_GAPS:
            raise StorageError("gap_limit")
        for source, role, start, end, reason, count in db.execute(
            "SELECT source,role,start,end,reason,count FROM discontinuities"
        ):
            self._validate_gap((source, role, start, end, reason, count))
        if version == DB_VERSION:
            retention.validate(db, self._checked)

    @staticmethod
    def _validate_metadata(key, value):
        if not isinstance(value, str) or len(value) > 16000:
            raise StorageError("metadata_limit")
        if key in ("owner",):
            if len(value) != 64 or set(value) - set("0123456789abcdef"):
                raise StorageError("invalid_owner")
        elif key in (
            "acquisition_high_water",
            "capacity_evictions",
            "gap_details_evicted",
            "history_revision",
        ):
            if not value.isdecimal() or int(value) < 0:
                raise StorageError("invalid_counter")
        elif key == retention.BOUNDARY_PROOF_KEY:
            if not value.isascii() or not value.isdecimal() or len(value) > 19:
                raise StorageError("invalid_boundary_proof_marker")
        elif key == "legacy_untrusted":
            if value != "true":
                raise StorageError("invalid_legacy_marker")
        elif key == "gap_details_lost_until":
            if utc(datetime.fromisoformat(value)) != value:
                raise StorageError("invalid_gap_frontier")
        elif key == "collection_state":
            marker = json.loads(value)
            if (
                type(marker["clean"]) is not bool
                or type(marker["queue_drops"]) is not int
                or marker["queue_drops"] < 0
                or utc(datetime.fromisoformat(marker["last_flush"]))
                != marker["last_flush"]
                or type(marker.get("uncommitted_count", 0)) is not int
                or not 0 <= marker.get("uncommitted_count", 0) <= 2048
                or (
                    marker.get("uncommitted_start") is not None
                    and utc(datetime.fromisoformat(marker["uncommitted_start"]))
                    != marker["uncommitted_start"]
                )
            ):
                raise StorageError("invalid_collection_checkpoint")
            if "delivery_guard" in marker:
                from .delivery_guard import validate_guard

                validate_guard(marker["delivery_guard"])
        elif key == "import_run" or key in {
            "import:" + field for field in SOURCE_FIELDS
        }:
            if not value and key != "import_run":
                return  # Explicitly clearing a private traversal is supported.
            marker = json.loads(value)
            if "checkpoint_version" in marker:
                from .import_coverage import CHECKPOINT_VERSION, validate_coverage

                if key == "import_run":
                    if type(marker["checkpoint_version"]) is not int or (
                        marker["checkpoint_version"] != CHECKPOINT_VERSION
                    ):
                        raise StorageError("unknown_coverage_version")
                else:
                    validate_coverage(marker)
            generation = marker["generation"]
            if len(generation) != 64 or set(generation) - set("0123456789abcdef"):
                raise StorageError("invalid_import_generation")
            start, end = marker["start"], marker["end"]
            if (
                utc(datetime.fromisoformat(start)) != start
                or utc(datetime.fromisoformat(end)) != end
                or start > end
            ):
                raise StorageError("invalid_import_interval")
            if key == "import_run":
                if (
                    type(marker["complete"]) is not bool
                    or type(marker["days"]) is not int
                    or not 1 <= marker["days"] <= 365
                    or len(marker["sources"]) != 64
                    or set(marker["sources"]) - set("0123456789abcdef")
                    or type(marker.get("legacy_coverage", False)) is not bool
                ):
                    raise StorageError("invalid_import_checkpoint")
                if "requested_start" in marker or "requested_end" in marker:
                    first, last = marker["requested_start"], marker["requested_end"]
                    if (
                        utc(datetime.fromisoformat(first)) != first
                        or utc(datetime.fromisoformat(last)) != last
                        or not first <= start <= end <= last
                    ):
                        raise StorageError("invalid_requested_interval")
            elif (
                not start <= marker["cursor"] <= end
                or utc(datetime.fromisoformat(marker["cursor"])) != marker["cursor"]
                or len(marker["name"]) != 64
                or set(marker["name"]) - set("0123456789abcdef")
                or marker["coverage"] != "queried_state_changes_not_complete_history"
            ):
                raise StorageError("invalid_import_checkpoint")
            if key != "import_run" and "queried_until" in marker:
                queried = marker["queried_until"]
                if (
                    not marker["cursor"] <= queried <= end
                    or utc(datetime.fromisoformat(queried)) != queried
                ):
                    raise StorageError("invalid_queried_interval")
            if key != "import_run" and "expired_until" in marker:
                expired = marker["expired_until"]
                if (
                    not marker["cursor"] <= expired <= end
                    or utc(datetime.fromisoformat(expired)) != expired
                ):
                    raise StorageError("invalid_expired_interval")
        else:
            raise StorageError("unknown_metadata")

    def initialize(self) -> dict:
        self.created_on_initialize = False
        try:
            self._paths()
            self.path.parent.mkdir(parents=True, exist_ok=True)
            existed = self.path.exists()
            if existed:
                if self.path.stat().st_size > self.max_bytes:
                    raise StorageError("size_limit")
                self._ownership(allow_v2=True)
                with self._reader() as reader:
                    version = reader.execute("PRAGMA user_version").fetchone()[0]
                if version == 2:
                    # Owned, exact v2 only. Native hot-journal recovery precedes
                    # validation; no reset or change of evidence qualification.
                    with self._connect(allow_v2=True) as db:
                        self._validate(db, version=2)
                        db.execute("BEGIN IMMEDIATE")
                        retention.schema(db)
                        for item in db.execute("SELECT * FROM observations"):
                            record = HistoricalObservation(**self._checked(item))
                            # The original acquisition's configured validity is
                            # unknown in v2: never infer electrical coverage.
                            retention.tag(db, record, 0)
                        db.execute(f"PRAGMA user_version={DB_VERSION}")
                # Owner verified before allowing SQLite to recover a hot journal.
                with self._connect() as db:
                    self._validate(db)
            else:
                if Path(str(self.path) + "-journal").exists():
                    raise StorageError("orphan_journal")
                with self._connect(creating=True) as db:
                    self._schema(db)
                    db.execute("INSERT INTO metadata VALUES('owner',?)", (self.owner,))
                self.created_on_initialize = True
            return self.status()
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
            raise StorageError("open_error") from error

    def migrate_legacy(self, *, confirmed: bool = False) -> dict:
        """Explicit migration only; unmarked v1 cannot prove an entry owner."""
        if not confirmed:
            raise StorageError("legacy_requires_confirmation")
        try:
            self._paths()
            if self.path.stat().st_size > self.max_bytes:
                raise StorageError("size_limit")
            if (
                self.path.stem != self.owner
                or Path(str(self.path) + "-journal").exists()
            ):
                raise StorageError("ambiguous_legacy_owner")
            with self._reader() as db:
                tables = {
                    name
                    for (name,) in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                if tables != {"observations", "metadata"} or (
                    db.execute("PRAGMA user_version").fetchone()[0] != 1
                    or db.execute("PRAGMA application_id").fetchone()[0] != 0
                    or db.execute("PRAGMA quick_check").fetchone()[0] != "ok"
                ):
                    raise StorageError("unrecognized_legacy")
                expected_sql = {
                    "observations": "CREATE TABLE observations(id TEXT PRIMARY KEY, stamp TEXT NOT NULL, match_key TEXT NOT NULL, origin TEXT NOT NULL, payload TEXT NOT NULL)",
                    "metadata": "CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL)",
                    "observation_time": "CREATE INDEX observation_time ON observations(stamp)",
                    "observation_match": "CREATE INDEX observation_match ON observations(match_key)",
                }
                objects = {
                    name: sql
                    for name, sql in db.execute(
                        "SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL"
                    )
                }

                def normalize_sql(sql):
                    return "".join(sql.lower().split())

                if set(objects) != set(expected_sql) or any(
                    normalize_sql(objects[name]) != normalize_sql(sql)
                    for name, sql in expected_sql.items()
                ):
                    raise StorageError("unrecognized_legacy")
                if [r[1] for r in db.execute("PRAGMA table_info(observations)")] != [
                    "id",
                    "stamp",
                    "match_key",
                    "origin",
                    "payload",
                ]:
                    raise StorageError("unrecognized_legacy")
                if [r[1] for r in db.execute("PRAGMA table_info(metadata)")] != [
                    "key",
                    "value",
                ]:
                    raise StorageError("unrecognized_legacy")
                if (
                    db.execute("SELECT count(*) FROM observations").fetchone()[0]
                    > MAX_ROWS
                ):
                    raise StorageError("row_limit")
                checkpoint = db.execute(
                    "SELECT value FROM metadata WHERE key='collection_state'"
                ).fetchone()
                if not checkpoint or json.loads(checkpoint[0]).get("clean") is not True:
                    raise StorageError("ambiguous_legacy_shutdown")
                legacy_count = 0
                additions = {
                    "event_at",
                    "binding_id",
                    "binding_started_at",
                    "occurrence_id",
                    "cache_key",
                    "acquisition_order",
                    "order_basis",
                    "recorder_confirmed_at",
                    "confirmation_collected_at",
                }
                expected = set(HistoricalObservation.__dataclass_fields__) - additions
                for identifier, stamp, match, origin, payload in db.execute(
                    "SELECT id,stamp,match_key,origin,payload FROM observations ORDER BY rowid"
                ):
                    row = json.loads(payload)
                    if set(row) != expected or len(payload.encode()) > MAX_PAYLOAD:
                        raise StorageError("unrecognized_legacy")
                    record = HistoricalObservation(**row)
                    # v1's effective time had different Recorder precedence.
                    old_stamp = (
                        row["collected_at"]
                        if row["kind"] == "quality"
                        or row["freshness"] in ("future", "unknown")
                        else row["reported_at"]
                        or row["source_recorded_at"]
                        or row["collected_at"]
                    )
                    if (
                        record.observation_id != identifier
                        or record.match_key != match
                        or record.origin != origin
                        or stamp != old_stamp
                    ):
                        raise StorageError("legacy_index_mismatch")
                    # Legacy timestamps/order/identity were affected by B defects.
                    record = replace(
                        record,
                        source_identity="not_checked",
                        reference_eligible=False,
                        order_basis="legacy_storage",
                        match_key=digest(["legacy", identifier]),
                    )
                    validate_record(record.payload())
                    legacy_count += 1
            # No PRAGMA/version changes before all recognition checks succeed.
            with closing(sqlite3.connect(self.path)) as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA journal_mode=DELETE")
                db.execute("PRAGMA cache_size=-2048")
                db.execute("PRAGMA temp_store=MEMORY")
                db.execute(f"PRAGMA max_page_count={self.max_bytes // 4096}")
                db.execute("BEGIN IMMEDIATE")
                try:
                    db.execute("ALTER TABLE observations RENAME TO legacy_observations")
                    db.execute("DROP INDEX observation_time")
                    db.execute("DROP INDEX observation_match")
                    db.execute("DROP TABLE metadata")
                    self._schema(db)
                    db.execute("INSERT INTO metadata VALUES('owner',?)", (self.owner,))
                    db.execute("INSERT INTO metadata VALUES('legacy_untrusted','true')")
                    for index, (payload,) in enumerate(
                        db.execute(
                            "SELECT payload FROM legacy_observations ORDER BY rowid"
                        ),
                        1,
                    ):
                        record = HistoricalObservation(**json.loads(payload))
                        record = replace(
                            record,
                            acquisition_order=index,
                            source_identity="not_checked",
                            reference_eligible=False,
                            order_basis="legacy_storage",
                            match_key=digest(["legacy", record.observation_id]),
                        )
                        self._insert(db, record)
                        retention.tag(db, record, 0)
                    db.execute("DROP TABLE legacy_observations")
                    db.execute(
                        "INSERT INTO metadata VALUES('acquisition_high_water',?)",
                        (str(legacy_count),),
                    )
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
            return self.initialize()
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
            raise StorageError("migration_error") from error

    @staticmethod
    def _increment(db, key, count):
        db.execute(
            "INSERT INTO metadata VALUES(?,?) ON CONFLICT(key) DO UPDATE "
            "SET value=CAST(value AS INTEGER)+excluded.value",
            (key, str(count)),
        )

    @classmethod
    def _insert(cls, db, record):
        if record.origin == "recorder":
            existing = db.execute(
                "SELECT * FROM observations WHERE id=?", (record.observation_id,)
            ).fetchone()
            archived = db.execute(
                "SELECT payload FROM transitions WHERE id=?", (record.observation_id,)
            ).fetchone()
            if not existing and archived:
                saved = json.loads(archived[0])
                validate_record(saved)
                existing = (
                    0,
                    saved["observation_id"],
                    HistoricalObservation(**saved).effective_at,
                    saved["match_key"],
                    saved["origin"],
                    saved["acquisition_order"],
                    saved["cache_key"],
                    archived[0],
                )
            if existing:
                row = cls._checked(existing)
                # Only compatible facts can enrich the same change. Initial
                # acquisition, provenance and all identity axes stay untouched.
                stable = (
                    "source_id",
                    "role",
                    "zone_id",
                    "group_id",
                    "origin",
                    "source_recorded_at",
                    "occurrence_id",
                    "value",
                    "unit",
                    "availability",
                    "assumed_state",
                    "numeric_valid",
                    "metadata_valid",
                    "source_identity",
                    "reference_eligible",
                    "provenance",
                )
                incoming = record.payload()
                if any(row[key] != incoming[key] for key in stable):
                    raise StorageError("incompatible_recorder_enrichment")
                prior = row["recorder_confirmed_at"] or row["reported_at"]
                latest = record.recorder_confirmed_at or record.reported_at
                if latest is None or (prior is not None and latest <= prior):
                    return
                row.update(
                    recorder_confirmed_at=latest,
                    confirmation_collected_at=record.confirmation_collected_at
                    or record.collected_at,
                )
                validate_record(row)
                payload = json.dumps(row, allow_nan=False, separators=(",", ":"))
                if len(payload.encode()) > MAX_PAYLOAD:
                    raise StorageError("record_limit")
                db.execute(
                    "UPDATE observations SET payload=? WHERE id=?",
                    (payload, record.observation_id),
                )
                if archived:
                    db.execute(
                        "UPDATE transitions SET payload=? WHERE id=?",
                        (payload, record.observation_id),
                    )
                return True
            if record.reported_at is not None and record.recorder_confirmed_at is None:
                record = replace(
                    record,
                    recorder_confirmed_at=record.reported_at,
                    confirmation_collected_at=record.collected_at,
                )
            validate_record(record.payload())
        payload = json.dumps(record.payload(), allow_nan=False, separators=(",", ":"))
        if len(payload.encode()) > MAX_PAYLOAD:
            raise StorageError("record_limit")
        db.execute(
            "INSERT OR IGNORE INTO observations"
            "(id,stamp,match_key,origin,acquisition_order,cache_key,payload)"
            " VALUES(?,?,?,?,?,?,?)",
            (
                record.observation_id,
                record.effective_at,
                record.match_key,
                record.origin,
                record.acquisition_order,
                record.cache_key,
                payload,
            ),
        )

    def append(self, rows, now, checkpoint=None, gaps=()) -> dict:
        if len(rows) > MAX_BATCH or len(gaps) > 20:
            raise StorageError("batch_limit")
        cutoff = utc(now - timedelta(days=self.retention_days))
        try:
            with self._connect() as db:
                changed = False
                removed = db.execute(
                    "DELETE FROM observation_tags WHERE seq IN "
                    "(SELECT seq FROM observations WHERE stamp < ?)",
                    (cutoff,),
                ).rowcount
                db.execute("DELETE FROM observations WHERE stamp < ?", (cutoff,))
                changed |= bool(removed)
                changed |= bool(
                    db.execute(
                        "DELETE FROM discontinuities WHERE end < ?", (cutoff,)
                    ).rowcount
                )
                high = db.execute(
                    "SELECT value FROM metadata WHERE key='acquisition_high_water'"
                ).fetchone()
                high = int(high[0]) if high else 0
                for record in rows:
                    validate_record(record.payload())
                    if record.effective_at < cutoff:
                        continue
                    if (
                        record.origin == "snapshot"
                        and record.cache_key
                        and db.execute(
                            "SELECT 1 FROM observations WHERE cache_key=? LIMIT 1",
                            (record.cache_key,),
                        ).fetchone()
                    ):
                        continue
                    # Equal content/time is never cross-producer identity.
                    if not record.acquisition_order:
                        record = replace(record, acquisition_order=high + 1)
                    high = max(high, record.acquisition_order)
                    changed |= bool(self._insert(db, record))
                    changed |= retention.tag(db, record, self.max_age)
                db.execute(
                    "INSERT OR REPLACE INTO metadata VALUES('acquisition_high_water',?)",
                    (str(high),),
                )
                for gap in gaps:
                    identifier = gap[0] if len(gap) == 7 else digest(gap[:5])
                    gap = gap[1:] if len(gap) == 7 else gap
                    self._validate_gap(gap)
                    db.execute(
                        "INSERT OR IGNORE INTO discontinuities VALUES(?,?,?,?,?,?,?)",
                        (identifier, *gap),
                    )
                before_maintenance = db.total_changes
                excess = retention.maintain(
                    db, now, cutoff, self.max_rows, self._checked
                )
                changed |= db.total_changes != before_maintenance
                if excess:
                    self._increment(db, "capacity_evictions", excess)
                extra_gaps = (
                    db.execute("SELECT count(*) FROM discontinuities").fetchone()[0]
                    - MAX_GAPS
                )
                if extra_gaps > 0:
                    # A compact conservative frontier prevents later aggregation
                    # across a missing interval whose detailed row was evicted.
                    lost_until = db.execute(
                        "SELECT max(end) FROM (SELECT end FROM discontinuities ORDER BY end LIMIT ?)",
                        (extra_gaps,),
                    ).fetchone()[0]
                    db.execute(
                        "INSERT INTO metadata VALUES('gap_details_lost_until',?) "
                        "ON CONFLICT(key) DO UPDATE SET value=max(value,excluded.value)",
                        (lost_until,),
                    )
                    db.execute(
                        "DELETE FROM discontinuities WHERE id IN "
                        "(SELECT id FROM discontinuities ORDER BY end LIMIT ?)",
                        (extra_gaps,),
                    )
                    self._increment(db, "gap_details_evicted", extra_gaps)
                    changed = True
                if changed:
                    self._increment(db, "history_revision", 1)
                if checkpoint:
                    key, value = checkpoint
                    if len(key) > 100 or len(value) > 16000:
                        raise StorageError("checkpoint_limit")
                    self._validate_metadata(key, value)
                    db.execute(
                        "INSERT OR REPLACE INTO metadata VALUES(?,?)", checkpoint
                    )
            return self.status(detailed=False)
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
            raise StorageError("write_error") from error

    @staticmethod
    def _validate_gap(gap):
        validate_discontinuity(
            dict(
                zip(
                    ("source_id", "role", "start", "end", "reason", "count"),
                    gap,
                    strict=True,
                )
            )
        )

    def metadata(self, key):
        try:
            with self._connect() as db:
                result = db.execute(
                    "SELECT value FROM metadata WHERE key=?", (key,)
                ).fetchone()
                return result[0] if result else None
        except (sqlite3.Error, OSError) as error:
            raise StorageError("metadata_error") from error

    def status(self, *, detailed=True):
        try:
            with self._connect() as db:
                count = db.execute("SELECT count(*) FROM observations").fetchone()[0]
                start = db.execute("SELECT min(stamp) FROM observations").fetchone()[0]
                end = db.execute("SELECT max(stamp) FROM observations").fetchone()[0]
                evictions = db.execute(
                    "SELECT value FROM metadata WHERE key='capacity_evictions'"
                ).fetchone()
                gaps = db.execute("SELECT count(*) FROM discontinuities").fetchone()[0]
                gap_evictions = db.execute(
                    "SELECT value FROM metadata WHERE key='gap_details_evicted'"
                ).fetchone()
                legacy = db.execute(
                    "SELECT value FROM metadata WHERE key='legacy_untrusted'"
                ).fetchone()
                basic = dict(
                    count=count,
                    bytes=self.path.stat().st_size,
                    start=start,
                    end=end,
                    capacity_evictions=int(evictions[0]) if evictions else 0,
                    discontinuities=gaps,
                    gap_details_evicted=int(gap_evictions[0]) if gap_evictions else 0,
                    legacy_untrusted=bool(legacy),
                )
                if not detailed:
                    return basic
                raw_roles = {
                    role: {
                        "count": count,
                        "start": first,
                        "end": last,
                        "span_seconds": retention.seconds(last)
                        - retention.seconds(first),
                    }
                    for role, count, first, last in db.execute(
                        "SELECT t.role,count(*),min(o.stamp),max(o.stamp) "
                        "FROM observations o JOIN observation_tags t USING(seq) GROUP BY t.role"
                    )
                }
                for role, first, last in db.execute(
                    "SELECT t.role,min(o.stamp),max(o.stamp) FROM observations o "
                    "JOIN observation_tags t USING(seq) WHERE t.channel='live' AND t.state!=2 GROUP BY t.role"
                ):
                    raw_roles[role].update(
                        recent_live_start=first,
                        recent_live_end=last,
                        recent_live_span_seconds=retention.seconds(last)
                        - retention.seconds(first),
                    )
                legacy_through = retention.legacy_aggregate_through(db)
                optimized = {
                    role + ":" + channel: {
                        "count": count,
                        "start": retention.timestamp(first),
                        "end": retention.timestamp(last + retention.WINDOW_SECONDS),
                        "span_seconds": last + retention.WINDOW_SECONDS - first,
                        "covered_seconds": covered,
                        "legacy_boundary_unknown_count": uncertain,
                    }
                    for role, channel, count, first, last, covered, uncertain in db.execute(
                        "SELECT s.role,s.channel,count(*),min(a.window),max(a.window),"
                        "sum(CASE WHEN a.seq>? OR a.covered=0 THEN a.covered END),"
                        "sum(a.seq<=? AND a.covered>0) FROM aggregates a "
                        "JOIN aggregate_series s ON s.id=a.series GROUP BY s.role,s.channel",
                        (legacy_through, legacy_through),
                    )
                }
                transition_count = db.execute(
                    "SELECT count(*) FROM transitions"
                ).fetchone()[0]
                evictions_by_category = {
                    category: {
                        "raw": raw,
                        "aggregate": aggregate,
                        "transition": transition,
                    }
                    for category, raw, aggregate, transition in db.execute(
                        "SELECT * FROM retention_events"
                    )
                }
                late_count = db.execute(
                    "SELECT count(*) FROM observation_tags WHERE state=2"
                ).fetchone()[0]
                free_bytes = db.execute("PRAGMA freelist_count").fetchone()[0] * 4096
            return dict(
                **basic,
                raw_by_role=raw_roles,
                optimized_by_role=optimized,
                aggregates=sum(item["count"] for item in optimized.values()),
                transitions=transition_count,
                evictions_by_category=evictions_by_category,
                late_not_integrated=late_count,
                coverage_is_envelope=True,
                raw_target_seconds=retention.RAW_SECONDS,
                optimized_resolution_seconds=retention.WINDOW_SECONDS,
                retention_days=self.retention_days,
                max_bytes=self.max_bytes,
                reusable_bytes=free_bytes,
                journal_bytes=Path(str(self.path) + "-journal").stat().st_size
                if Path(str(self.path) + "-journal").exists()
                else 0,
            )
        except (sqlite3.Error, OSError, ValueError, TypeError) as error:
            raise StorageError("status_error") from error

    def read(self, start, end, limit, now=None):
        if not 1 <= limit <= 5001:
            raise StorageError("read_limit")
        now = now or datetime.now(UTC)
        start = max(start, utc(now - timedelta(days=self.retention_days)))
        try:
            with self._connect() as db:
                items = db.execute(
                    "SELECT * FROM observations WHERE stamp>=? AND stamp<=? "
                    "ORDER BY stamp,acquisition_order,seq LIMIT ?",
                    (start, end, limit),
                ).fetchall()
            return [self._checked(item) for item in items]
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
            raise StorageError("read_error") from error

    def gaps(self, start, end, now=None):
        now = now or datetime.now(UTC)
        start = max(start, utc(now - timedelta(days=self.retention_days)))
        try:
            with self._connect() as db:
                items = db.execute(
                    "SELECT source,role,start,end,reason,count FROM discontinuities "
                    "WHERE end>=? AND start<=? ORDER BY start,end LIMIT ?",
                    (start, end, MAX_GAPS),
                ).fetchall()
            for item in items:
                self._validate_gap(item)
            return [
                dict(
                    zip(
                        ("source_id", "role", "start", "end", "reason", "count"),
                        item,
                        strict=True,
                    )
                )
                for item in items
            ]
        except (sqlite3.Error, OSError, ValueError, TypeError) as error:
            raise StorageError("read_error") from error

    def export_snapshot(self, now):
        """Caller serializes writers. No connection survives this method."""
        with self._connect() as db:
            if (
                db.execute("SELECT count(*) FROM observations").fetchone()[0]
                != db.execute("SELECT count(*) FROM observation_tags").fetchone()[0]
            ):
                raise StorageError("raw_tag_mismatch")
            revision = db.execute(
                "SELECT value FROM metadata WHERE key='history_revision'"
            ).fetchone()
            evicted = db.execute(
                "SELECT value FROM metadata WHERE key='gap_details_evicted'"
            ).fetchone()
            return {
                "revision": int(revision[0]) if revision else 0,
                "upper": {
                    table: db.execute(
                        f"SELECT coalesce(max({column}),0) FROM {table}"
                    ).fetchone()[0]
                    for table, column in (
                        ("observations", "seq"),
                        ("aggregates", "seq"),
                        ("transitions", "seq"),
                        ("discontinuities", "rowid"),
                    )
                },
                "snapshot_at": utc(now),
                "retention_cutoff": utc(now - timedelta(days=self.retention_days)),
                "gap_details_evicted": int(evicted[0]) if evicted else 0,
            }

    def export_page(self, session, cursor=None):
        from .history_export import ExportContinuityError

        position = session.position(cursor)
        start = max(session.start, session.snapshot["retention_cutoff"])
        end = session.end
        placeholders = ",".join("?" for _ in session.roles)
        limit = session.page_size + 1
        upper = session.snapshot["upper"]
        try:
            with self._connect() as db:
                revision = db.execute(
                    "SELECT value FROM metadata WHERE key='history_revision'"
                ).fetchone()
                if (int(revision[0]) if revision else 0) != session.snapshot[
                    "revision"
                ]:
                    raise ExportContinuityError("export_history_changed")
                streams = []
                if "raw" in session.kinds:
                    raw = db.execute(
                        "SELECT o.*,t.role,t.channel,t.bucket,t.window,t.received,t.state,t.valid_for FROM observations o JOIN observation_tags t USING(seq) "
                        f"WHERE t.role IN ({placeholders}) AND o.stamp>=? AND o.stamp<=? AND o.seq<=? "
                        "AND (o.stamp,o.acquisition_order,0,o.seq)>(?,?,?,?) "
                        "ORDER BY o.stamp,o.acquisition_order,o.seq LIMIT ?",
                        (
                            *session.roles,
                            start,
                            end,
                            upper["observations"],
                            *position,
                            limit,
                        ),
                    ).fetchall()
                    stream = []
                    for item in raw:
                        row = self._checked(item[:8])
                        retention.check_tag(row, item[8:])
                        stream.append(
                            (
                                (item[2], item[5], 0, item[0]),
                                (
                                    "raw",
                                    row,
                                    {
                                        "aggregation_state": (
                                            "pending",
                                            "included_in_sealed_window",
                                            "late_not_integrated",
                                        )[item[13]]
                                    },
                                ),
                            )
                        )
                    streams.append(stream)
                if "transition" in session.kinds:
                    transitions = db.execute(
                        f"SELECT * FROM transitions WHERE role IN ({placeholders}) AND stamp>=? AND stamp<=? AND seq<=? "
                        "AND (stamp,acquisition_order,1,seq)>(?,?,?,?) ORDER BY stamp,acquisition_order,seq LIMIT ?",
                        (
                            *session.roles,
                            start,
                            end,
                            upper["transitions"],
                            *position,
                            limit,
                        ),
                    ).fetchall()
                    stream = []
                    for (
                        seq,
                        identifier,
                        stamp,
                        order,
                        role,
                        bucket,
                        payload,
                        anchor,
                    ) in transitions:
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
                            or bucket not in retention.TRANSITION_BUDGETS
                            or anchor not in (0, 1, 2, 3)
                        ):
                            raise StorageError("transition_mismatch")
                        stream.append(
                            (
                                (stamp, order, 1, seq),
                                (
                                    "transition",
                                    row,
                                    {
                                        "transition_reason": (
                                            "semantic_change",
                                            "daily_anchor",
                                            "late_not_integrated",
                                            "electrical_zero_crossing",
                                        )[anchor]
                                    },
                                ),
                            )
                        )
                    streams.append(stream)
                if "aggregate" in session.kinds:
                    # Query each indexed window stream, not a UNION sort of the
                    # entire corpus. Keyset pagination also handles equal times.
                    window_start = max(
                        retention.window_of(start),
                        math.ceil(
                            retention.seconds(session.snapshot["retention_cutoff"])
                            / retention.WINDOW_SECONDS
                        )
                        * retention.WINDOW_SECONDS,
                    )
                    key_window = (
                        retention.seconds(position[0]) if position[0] else -1e30
                    )
                    legacy_through = retention.legacy_aggregate_through(db)
                    aggregates = db.execute(
                        "SELECT a.*,s.payload,s.signature,s.role,s.channel FROM aggregates a JOIN aggregate_series s ON s.id=a.series "
                        f"WHERE s.role IN ({placeholders}) AND a.window>=? AND a.window<=? AND a.seq<=? "
                        "AND (a.window,0,2,a.seq)>(?,?,?,?) ORDER BY a.window,a.seq LIMIT ?",
                        (
                            *session.roles,
                            window_start,
                            retention.seconds(end),
                            upper["aggregates"],
                            key_window,
                            *position[1:],
                            limit,
                        ),
                    ).fetchall()
                    for item in aggregates:
                        retention.check_series(*item[16:])
                    streams.append(
                        [
                            (
                                (retention.timestamp(item[2]), 0, 2, item[0]),
                                (
                                    "aggregate",
                                    retention.aggregate_record(
                                        item[:17], legacy_through=legacy_through
                                    ),
                                    {},
                                ),
                            )
                            for item in aggregates
                        ]
                    )
                merged = []
                for item in heapq.merge(*streams, key=lambda item: item[0]):
                    merged.append(item)
                    if len(merged) == limit:
                        break
                more = len(merged) > session.page_size
                merged = merged[: session.page_size]
                gaps = [
                    dict(
                        zip(
                            ("source_id", "role", "start", "end", "reason", "count"),
                            item,
                            strict=True,
                        )
                    )
                    for item in db.execute(
                        f"SELECT source,role,start,end,reason,count FROM discontinuities WHERE role IN ({placeholders}) "
                        "AND end>=? AND start<=? AND rowid<=? ORDER BY start,end LIMIT ?",
                        (
                            *session.roles,
                            start,
                            end,
                            upper["discontinuities"],
                            MAX_GAPS,
                        ),
                    )
                ]
            next_cursor = session.cursor(merged[-1][0]) if more else None
            return session.encode(
                [item[1] for item in merged], gaps, next_cursor
            ), next_cursor
        except ExportContinuityError:
            raise
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
            raise StorageError("read_error") from error

    def delete_owned(self):
        """Preflight every path and payload before unlinking; not multi-file atomic."""
        try:
            paths = self._paths()
            self._ownership()
            # Recovery only after ownership/path checks; corruption isn't resettable.
            with self._connect() as db:
                self._validate(db)
            self._paths()
            # Journal first; if that fails, the main file is preserved.
            paths[1].unlink(missing_ok=True)
            paths[0].unlink()
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
            raise StorageError("delete_error") from error
