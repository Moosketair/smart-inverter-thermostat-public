"""Owned, transactional SIT SQLite only. All methods run in the HA executor."""

import errno
import heapq
import json
import math
import sqlite3
import stat
from contextlib import closing, contextmanager, nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path

from . import history_retention as retention
from .airflow import AIRFLOW_ROLES, GAP_LIMIT, LOSS_RECEIPT_LIMIT
from .airflow import QUEUE_LIMIT as AIRFLOW_QUEUE_LIMIT
from .const import MAX_MAX_AGE, SOURCE_FIELDS
from .heaters import HEATER_QUEUE_LIMIT
from .history import (
    MAX_DISCONTINUITIES,
    HistoricalObservation,
    digest,
    record_defaults,
    utc,
    validate_discontinuity,
    validate_record,
)
from .import_coverage import RECEIPTS, encode_source_checkpoint

DB_VERSION = 3
APPLICATION_ID = 0x53495432
MAX_ROWS = 50000
MAX_BYTES = 128 * 1024 * 1024
MAX_BATCH = 256
MAX_PAYLOAD = 2048
MAX_GAPS = MAX_DISCONTINUITIES
_AIRFLOW_SQL = ",".join(f"'{role}'" for role in AIRFLOW_ROLES)


class StorageError(Exception):
    """Safe status code, never a path or backend exception."""


class ExportSnapshot:
    """Private SQLite backup. The runtime serializes all executor access."""

    def __init__(self):
        self.connection = None
        self.size = 0

    def close(self):
        if self.connection is not None:
            self.connection.close()
            self.connection = None


def failure_category(error):
    """Classify the cause without exposing backend text, paths or payloads."""
    while isinstance(error, StorageError) and error.__cause__ is not None:
        error = error.__cause__
    if isinstance(error, sqlite3.Error):
        # Extended result codes retain the primary result in the low byte.
        try:
            result_code = error.sqlite_errorcode
        except AttributeError:
            return (
                "sqlite_error"  # Python exceptions manually constructed without a code.
            )
        return {
            sqlite3.SQLITE_FULL: "sqlite_full",
            sqlite3.SQLITE_BUSY: "sqlite_busy",
            sqlite3.SQLITE_LOCKED: "sqlite_locked",
            sqlite3.SQLITE_CONSTRAINT: "sqlite_constraint",
            sqlite3.SQLITE_CORRUPT: "sqlite_corrupt",
            sqlite3.SQLITE_NOTADB: "sqlite_not_database",
            sqlite3.SQLITE_READONLY: "sqlite_readonly",
            sqlite3.SQLITE_CANTOPEN: "sqlite_cannot_open",
            sqlite3.SQLITE_IOERR: "sqlite_io",
        }.get(result_code & 255, "sqlite_error")
    if isinstance(error, OSError):
        return {
            errno.ENOSPC: "os_no_space",
            errno.EDQUOT: "os_quota",
            errno.EACCES: "os_permission",
            errno.EROFS: "os_readonly",
            errno.ENOENT: "os_not_found",
        }.get(error.errno, "os_io")
    if isinstance(error, (StorageError, ValueError)):
        # Some ValueErrors are library-generated and contain the input itself.
        reason = str(error)
        if reason in {
            "record_limit",
            "batch_limit",
            "checkpoint_limit",
            "metadata_limit",
            "series_limit",
            "size_limit",
            "aggregate_overflow",
            "raw_tag_mismatch",
            "index_payload_mismatch",
            "foreign_owner",
            "unsafe_path",
            "incompatible_schema",
            "unrecognized_schema",
            "unexpected_sidecar",
            "legacy_requires_confirmation",
            "corrupt",
            "suspect_journal",
            "incomplete_import_checkpoint",
            "invalid_import_checkpoint",
            "unknown_coverage_version",
            "invalid_coverage_interval",
            "invalid_coverage_prefix",
            "invalid_confirmation_evidence",
            "invalid_evidence_axes",
            "invalid_quality_axes",
            "invalid_validity",
            "invalid_tag_validity",
            "incompatible_recorder_enrichment",
        }:
            return reason
        if isinstance(error, StorageError):
            return "storage_refused"
    if isinstance(error, (ValueError, TypeError, KeyError)):
        return "validation_error"
    return "unexpected_error"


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
        self._airflow_loss_receipts: dict[str, None] = {}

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
            row = self._checked(item)
            if version != DB_VERSION and row["role"] in AIRFLOW_ROLES:
                raise StorageError("unrecognized_legacy")
        if db.execute("SELECT count(*) FROM metadata").fetchone()[0] > 23:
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
        if (
            db.execute(
                f"SELECT count(*) FROM discontinuities WHERE role IN ({_AIRFLOW_SQL})"
            ).fetchone()[0]
            > GAP_LIMIT
        ):
            raise StorageError("airflow_gap_limit")
        for source, role, start, end, reason, count in db.execute(
            "SELECT source,role,start,end,reason,count FROM discontinuities"
        ):
            if version != DB_VERSION and role in AIRFLOW_ROLES:
                raise StorageError("unrecognized_legacy")
            self._validate_gap((source, role, start, end, reason, count))
        if version == DB_VERSION:
            retention.validate(db, self._checked)

    @staticmethod
    def _validate_metadata(key, value):
        import_source = key in {"import:" + field for field in SOURCE_FIELDS}
        if not isinstance(value, str) or len(value) > (
            160000 if import_source else 16000
        ):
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
        elif key in (retention.BOUNDARY_PROOF_KEY, retention.HEATER_PROOF_KEY):
            if not value.isascii() or not value.isdecimal() or len(value) > 19:
                raise StorageError("invalid_boundary_proof_marker")
        elif key == "legacy_untrusted":
            if value != "true":
                raise StorageError("invalid_legacy_marker")
        elif key in ("gap_details_lost_until", "heater_gap_lost_until"):
            if utc(datetime.fromisoformat(value)) != value:
                raise StorageError("invalid_gap_frontier")
        elif key == retention.HEATER_RECEIPTS_KEY:
            retention.decode_heater_receipts(value)
        elif key == "collection_state":
            marker = json.loads(value)
            if (
                type(marker["clean"]) is not bool
                or type(marker["queue_drops"]) is not int
                or marker["queue_drops"] < 0
                or utc(datetime.fromisoformat(marker["last_flush"]))
                != marker["last_flush"]
                or type(marker.get("uncommitted_count", 0)) is not int
                or not 0
                <= marker.get("uncommitted_count", 0)
                <= 2048 + HEATER_QUEUE_LIMIT + AIRFLOW_QUEUE_LIMIT
                or (
                    marker.get("uncommitted_start") is not None
                    and utc(datetime.fromisoformat(marker["uncommitted_start"]))
                    != marker["uncommitted_start"]
                )
            ):
                raise StorageError("invalid_collection_checkpoint")
            from .delivery_guard import rejected_delivery_through, validate_guard

            if "delivery_guard" in marker:
                validate_guard(marker["delivery_guard"])
            rejected_delivery_through(marker)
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
                    if RECEIPTS not in marker and len(value) > 16000:
                        raise StorageError("metadata_limit")
            elif import_source and (RECEIPTS in marker or len(value) > 16000):
                raise StorageError("invalid_legacy_checkpoint")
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
                    "attribute_status",
                    "setting_support",
                    "heater_id",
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
                    if (
                        set(row) != expected
                        or len(payload.encode()) > MAX_PAYLOAD
                        or row["role"] in AIRFLOW_ROLES
                    ):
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
    def _insert(cls, db, record, *, existing_only=False):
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
                if any(row[key] != incoming[key] for key in stable) or (
                    row.get("attribute_status")
                    and row["attribute_status"] != incoming.get("attribute_status")
                ):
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
            if existing_only:
                # The atomic page receipt proves processing even if both the
                # raw row and every individual transition have since been evicted.
                return False
            if record.reported_at is not None and record.recorder_confirmed_at is None:
                record = replace(
                    record,
                    recorder_confirmed_at=record.reported_at,
                    confirmation_collected_at=record.collected_at,
                )
            validate_record(record.payload())
        payload = json.dumps(
            record.payload(),
            allow_nan=False,
            separators=(",", ":"),
            ensure_ascii=record.role not in AIRFLOW_ROLES,
        )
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

    def append(
        self,
        rows,
        now,
        checkpoint=None,
        gaps=(),
        validities=None,
        redundant_absences=None,
    ) -> dict:
        # 25 configured roles, each with a session boundary and up to two
        # overflow namespaces (verified vs provisional); six airflow roles
        # share the climate source, with the same per-role envelope.
        if len(rows) > MAX_BATCH or len(gaps) > 75 + 3 * len(AIRFLOW_ROLES):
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
                receipts = (
                    retention.load_heater_receipts(db)
                    if any(record.role in retention.HEATER_NUMERIC for record in rows)
                    else {}
                )
                heater_batch = {}
                skipped_airflow = {}
                airflow_receipts = self._airflow_loss_receipts
                import_receipts = {}
                if (
                    checkpoint
                    and rows
                    and checkpoint[0] in {"import:" + field for field in SOURCE_FIELDS}
                ):
                    prior = db.execute(
                        "SELECT value FROM metadata WHERE key=?", (checkpoint[0],)
                    ).fetchone()
                    if prior:
                        previous, current = (
                            json.loads(prior[0]),
                            json.loads(checkpoint[1]),
                        )
                        if all(
                            previous.get(key) == current.get(key)
                            for key in ("generation", "name", "start", "end")
                        ):
                            import_receipts = previous.get(RECEIPTS, {})
                for record in rows:
                    validate_record(record.payload())
                    if record.effective_at < cutoff:
                        continue
                    if (
                        record.origin == "recorder"
                        and record.observation_id in import_receipts
                    ):
                        if (
                            record.source_recorded_at
                            != import_receipts[record.observation_id]
                        ):
                            raise StorageError("inconsistent_import_receipt")
                        changed |= bool(self._insert(db, record, existing_only=True))
                        continue
                    if record.role in AIRFLOW_ROLES:
                        if (
                            record.observation_id in airflow_receipts
                            or record.observation_id in skipped_airflow
                            or db.execute(
                                "SELECT 1 FROM transitions WHERE id=?",
                                (record.observation_id,),
                            ).fetchone()
                        ):
                            continue
                        if retention.page_pressure(db):
                            skipped_airflow[record.observation_id] = None
                            continue
                    if record.role in retention.HEATER_NUMERIC:
                        heater_batch[record.observation_id] = None
                        if record.observation_id in receipts:
                            continue
                    if (
                        redundant_absences
                        and record.origin == "recorder"
                        and record.attribute_status
                        and record.observation_id in redundant_absences
                        and not db.execute(
                            "SELECT 1 FROM observations WHERE id=? UNION ALL SELECT 1 FROM transitions WHERE id=? LIMIT 1",
                            (record.observation_id, record.observation_id),
                        ).fetchone()
                    ):
                        continue  # Existing facts still receive B.1.2 confirmation enrichment.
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
                    valid_for = 0
                    if record.origin == "direct":
                        valid_for = (
                            self.max_age
                            if validities is None
                            else validities.get(record.observation_id, 0)
                        )
                        if (
                            type(valid_for) not in (int, float)
                            or not 0 <= valid_for <= MAX_MAX_AGE
                        ):
                            raise StorageError("invalid_tag_validity")
                    changed |= retention.tag(db, record, valid_for)
                db.execute(
                    "INSERT OR REPLACE INTO metadata VALUES('acquisition_high_water',?)",
                    (str(high),),
                )
                discarded_airflow_gaps = []
                for gap in gaps:
                    identifier = gap[0] if len(gap) == 7 else digest(gap[:5])
                    gap = gap[1:] if len(gap) == 7 else gap
                    self._validate_gap(gap)
                    if gap[1] in AIRFLOW_ROLES:
                        if digest(["airflow_gap", identifier]) in airflow_receipts:
                            continue
                        if retention.page_pressure(db):
                            if not db.execute(
                                "SELECT 1 FROM discontinuities WHERE id=?",
                                (identifier,),
                            ).fetchone():
                                discarded_airflow_gaps.append(identifier)
                            continue
                    inserted = db.execute(
                        "INSERT OR IGNORE INTO discontinuities VALUES(?,?,?,?,?,?,?)",
                        (identifier, *gap),
                    ).rowcount
                    if inserted and gap[1] in retention.HEATER_NUMERIC:
                        changed = True
                        retention.withdraw_heater_gap(db, gap)
                before_maintenance = db.total_changes
                excess = retention.maintain(
                    db,
                    now,
                    cutoff,
                    self.max_rows,
                    self._checked,
                    discarded_airflow_gaps,
                )
                if skipped_airflow:
                    retention.count_airflow_admission_drops(db, len(skipped_airflow))
                changed |= db.total_changes != before_maintenance
                # Retain the acquittal of this batch even when one maintenance
                # pass evicts more older rows than fit in the receipt ring.
                retention.remember_heater_receipts(
                    db,
                    [
                        identifier
                        for identifier in heater_batch
                        if not db.execute(
                            "SELECT 1 FROM observations WHERE id=?", (identifier,)
                        ).fetchone()
                    ],
                )
                if excess:
                    self._increment(db, "capacity_evictions", excess)
                extra_gaps = (
                    db.execute("SELECT count(*) FROM discontinuities").fetchone()[0]
                    - MAX_GAPS
                )
                airflow_gaps = db.execute(
                    f"SELECT count(*) FROM discontinuities WHERE role IN ({_AIRFLOW_SQL})"
                ).fetchone()[0]
                discarded_airflow = min(
                    airflow_gaps, max(extra_gaps, airflow_gaps - GAP_LIMIT)
                )
                if discarded_airflow > 0:
                    discarded_airflow_gaps.extend(
                        retention.trim_airflow_gaps(db, discarded_airflow),
                    )
                    extra_gaps -= discarded_airflow
                    changed = True
                if discarded_airflow_gaps:
                    discarded_airflow_gaps = list(dict.fromkeys(discarded_airflow_gaps))
                    self._increment(
                        db, "gap_details_evicted", len(discarded_airflow_gaps)
                    )
                if extra_gaps > 0:
                    # A lost optional gap inhibits optional integration only.
                    lost = db.execute(
                        "SELECT max(end) FROM (SELECT end,reason FROM discontinuities "
                        "WHERE role GLOB 'heater_*' ORDER BY end,id LIMIT ?) "
                        "WHERE reason NOT IN ('boundary_coverage_invalidated','late_not_integrated')",
                        (extra_gaps,),
                    ).fetchone()[0]
                    if lost:
                        db.execute(
                            "INSERT INTO metadata VALUES('heater_gap_lost_until',?) "
                            "ON CONFLICT(key) DO UPDATE SET value=max(value,excluded.value)",
                            (lost,),
                        )
                    optional = db.execute(
                        "DELETE FROM discontinuities WHERE id IN "
                        "(SELECT id FROM discontinuities WHERE role GLOB 'heater_*' ORDER BY end,id LIMIT ?)",
                        (extra_gaps,),
                    ).rowcount
                    if optional:
                        self._increment(db, "gap_details_evicted", optional)
                        extra_gaps -= optional
                        changed = True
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
                    if len(key) > 100:
                        raise StorageError("checkpoint_limit")
                    self._validate_metadata(key, value)
                    if key in {"import:" + field for field in SOURCE_FIELDS} and value:
                        marker = json.loads(value)
                        if RECEIPTS in marker:
                            remaining = {
                                identifier: stamp
                                for identifier, stamp in marker.pop(RECEIPTS).items()
                                if stamp >= cutoff
                            }
                            if remaining:
                                marker[RECEIPTS] = remaining
                            # Same cutoff as the raw/transition/aggregate purge
                            # above; never forget receipts for retained facts.
                            value = encode_source_checkpoint(marker)
                    db.execute(
                        "INSERT OR REPLACE INTO metadata VALUES(?,?)", (key, value)
                    )
                # Never reopen for statistics between commit and acknowledgement.
                # page_count includes pages about to be committed, unlike stat().
                pages = db.execute("PRAGMA page_count").fetchone()[0]
                basic = self._basic_status(db, pages * 4096)
            # The caller holds the runtime lock until this executor returns,
            # even on cancellation. Retries use the same store and queue; on
            # process restart the volatile queue is not replayed. Publish
            # receipts only after commit, without allocating SQLite pages.
            for identifier in (
                *(digest(["airflow_gap", key]) for key in discarded_airflow_gaps),
                *skipped_airflow,
            ):
                airflow_receipts.pop(identifier, None)
                airflow_receipts[identifier] = None
            while len(airflow_receipts) > LOSS_RECEIPT_LIMIT:
                airflow_receipts.pop(next(iter(airflow_receipts)))
            return basic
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

    @staticmethod
    def _basic_status(db, size):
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
        return dict(
            count=count,
            bytes=size,
            start=start,
            end=end,
            capacity_evictions=int(evictions[0]) if evictions else 0,
            discontinuities=gaps,
            gap_details_evicted=int(gap_evictions[0]) if gap_evictions else 0,
            legacy_untrusted=bool(legacy),
        )

    def status(self, *, detailed=True):
        try:
            with self._connect() as db:
                basic = self._basic_status(db, self.path.stat().st_size)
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
                    "JOIN observation_tags t USING(seq) WHERE t.channel!='recorder' AND t.state!=2 GROUP BY t.role"
                ):
                    raw_roles[role].update(
                        recent_live_start=first,
                        recent_live_end=last,
                        recent_live_span_seconds=retention.seconds(last)
                        - retention.seconds(first),
                    )
                legacy_through = retention.legacy_aggregate_through(db)
                heater_through = retention.legacy_heater_through(db)
                optimized = {
                    role + ":" + channel: {
                        "count": count,
                        "start": retention.timestamp(first),
                        "resolution_seconds": retention.resolution(role),
                        "end": retention.timestamp(last + retention.resolution(role)),
                        "span_seconds": last + retention.resolution(role) - first,
                        "covered_seconds": covered,
                        "legacy_boundary_unknown_count": uncertain,
                        "partial_bridge_count": partial,
                    }
                    for role, channel, count, first, last, covered, uncertain, partial in db.execute(
                        "WITH stats AS (SELECT s.role,s.channel,a.window,a.covered,a.interruptions,"
                        "CASE WHEN s.role GLOB 'heater_*' THEN a.seq<=? ELSE a.seq<=? AND a.covered>0 END AS uncertain "
                        "FROM aggregates a JOIN aggregate_series s ON s.id=a.series) "
                        "SELECT role,channel,count(*),min(window),max(window),"
                        "sum(CASE WHEN NOT uncertain THEN covered END),sum(uncertain),"
                        "sum(role GLOB 'heater_*' AND NOT uncertain AND (interruptions & ?)!=0) "
                        "FROM stats GROUP BY role,channel",
                        (heater_through, legacy_through, retention.bridge.FLAGS),
                    )
                }
                transition_count = db.execute(
                    "SELECT count(*) FROM transitions"
                ).fetchone()[0]
                airflow_transitions = dict(
                    db.execute(
                        "SELECT role,count(*) FROM transitions WHERE bucket='airflow' GROUP BY role"
                    )
                )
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
                airflow_transitions_by_role=airflow_transitions,
                evictions_by_category=evictions_by_category,
                late_not_integrated=late_count,
                coverage_is_envelope=True,
                raw_target_seconds=retention.RAW_SECONDS,
                optimized_resolution_seconds=retention.WINDOW_SECONDS,
                heater_optimized_resolution_seconds=retention.HEATER_WINDOW,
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

    @contextmanager
    def _export_connection(self, read_only, *, timeout=2):
        if not read_only:
            with self._connect() as db:
                yield db
            return
        self._ownership()
        with closing(
            sqlite3.connect(
                self.path.absolute().as_uri() + "?mode=ro", uri=True, timeout=timeout
            )
        ) as db:
            db.execute("PRAGMA temp_store=MEMORY")
            db.execute("PRAGMA cache_size=-2048")
            db.execute("BEGIN")
            yield db

    def export_snapshot(self, now, *, read_only=False):
        """Caller serializes writers. No connection survives this method."""
        with self._export_connection(read_only) as db:
            return self._export_metadata(db, now)

    def _export_metadata(self, db, now):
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

    def copy_export_snapshot(self, target, now, deadline):
        """Caller holds the writer gate only for a bounded, read-only SQLite backup."""
        from time import monotonic

        from .history_export import ExportLimitError

        def expired():
            return monotonic() >= deadline

        def progress(status, remaining, total):
            code = status & 255
            # Backup reports even terminal SQLite errors to this callback.
            # Let sqlite3 raise them; a deadline cannot hide corruption.
            if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) or (
                code in (sqlite3.SQLITE_OK, sqlite3.SQLITE_DONE) and expired()
            ):
                raise ExportLimitError("export_time_limit")

        try:
            if expired():
                raise ExportLimitError("export_time_limit")
            with self._export_connection(True, timeout=0) as source:
                source.set_progress_handler(expired, 1000)
                metadata = self._export_metadata(source, now)
                page_size = source.execute("PRAGMA page_size").fetchone()[0]
                pages = source.execute("PRAGMA page_count").fetchone()[0]
                if page_size != 4096 or pages * page_size > self.max_bytes:
                    raise ExportLimitError("export_size_limit")
                if source.execute("PRAGMA journal_mode").fetchone()[0] != "delete":
                    raise StorageError("incompatible_schema")
                # This handle is used sequentially by HA executor jobs, which
                # may run on different workers. Never retain a live DB reader.
                copy = target.connection = sqlite3.connect(
                    ":memory:", check_same_thread=False
                )
                copy.execute(f"PRAGMA max_page_count={self.max_bytes // page_size}")
                copy.execute("PRAGMA temp_store=MEMORY")
                copy.execute("PRAGMA cache_size=-2048")
                source.backup(copy, pages=128, progress=progress, sleep=0)
                copy.execute("PRAGMA query_only=ON")
                target.size = pages * page_size
                return metadata
        except MemoryError as error:
            raise ExportLimitError("export_size_limit") from error
        except sqlite3.Error as error:
            code = getattr(error, "sqlite_errorcode", 0) & 255
            if code in (sqlite3.SQLITE_FULL, sqlite3.SQLITE_NOMEM):
                raise ExportLimitError("export_size_limit") from error
            if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) or (
                code == sqlite3.SQLITE_INTERRUPT and expired()
            ):
                raise ExportLimitError("export_time_limit") from error
            raise

    def export_page(self, session, cursor=None):
        from .history_export import ExportLimitError

        items, gaps, following = self.export_slice(session, cursor)
        try:
            return session.encode(items, gaps, following), following
        except ExportLimitError:
            raise
        except (ValueError, KeyError, TypeError) as error:
            raise StorageError("read_error") from error

    def export_file(self, session):
        from .history_export import ExportContinuityError, ExportLimitError

        try:
            return session.encode_file(self.export_slice)
        except (ExportContinuityError, ExportLimitError):
            raise
        except (ValueError, KeyError, TypeError) as error:
            raise StorageError("read_error") from error

    def export_slice(
        self,
        session,
        cursor=None,
        *,
        include_gaps=True,
        deadline=None,
        read_only=False,
        archive_snapshot=None,
    ):
        from time import monotonic

        from .history_export import ExportContinuityError, ExportLimitError

        position = session.position(cursor)
        start = max(session.start, session.snapshot["retention_cutoff"])
        end = session.end
        placeholders = ",".join("?" for _ in session.roles)
        limit = session.page_size + 1
        upper = session.snapshot["upper"]

        def timed_out():
            return deadline is not None and monotonic() >= deadline

        try:
            if timed_out():
                raise ExportLimitError("export_time_limit")
            connection = (
                nullcontext(archive_snapshot.connection)
                if archive_snapshot is not None
                else self._export_connection(read_only)
            )
            with connection as db:
                if deadline is not None:
                    db.set_progress_handler(timed_out, 1000)
                revision = db.execute(
                    "SELECT value FROM metadata WHERE key='history_revision'"
                ).fetchone()
                if (int(revision[0]) if revision else 0) != session.snapshot[
                    "revision"
                ]:
                    raise ExportContinuityError("export_history_changed")
                streams = []
                if "raw" in session.kinds:
                    # The archive does not run maintenance or flush pending data.
                    # Apply the ordinary raw retention deadline at read time too.
                    raw_retention = "AND t.received>=? " if read_only else ""
                    raw_cutoff = (
                        (
                            retention.timestamp(
                                retention.seconds(session.snapshot["snapshot_at"])
                                - retention.RAW_SECONDS
                            ),
                        )
                        if read_only
                        else ()
                    )
                    raw = db.execute(
                        "SELECT o.*,t.role,t.channel,t.bucket,t.window,t.received,t.state,t.valid_for FROM observations o JOIN observation_tags t USING(seq) "
                        f"WHERE t.role IN ({placeholders}) AND o.stamp>=? AND o.stamp<=? AND o.seq<=? "
                        "AND (o.stamp,o.acquisition_order,0,o.seq)>(?,?,?,?) "
                        f"{raw_retention}"
                        "ORDER BY o.stamp,o.acquisition_order,o.seq LIMIT ?",
                        (
                            *session.roles,
                            start,
                            end,
                            upper["observations"],
                            *position,
                            *raw_cutoff,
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
                                            "raw_only",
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
                        if (identifier, stamp, order, role) != (
                            row["observation_id"],
                            HistoricalObservation(**row).effective_at,
                            row["acquisition_order"],
                            row["role"],
                        ) or not retention.valid_transition_bucket(
                            role, bucket, anchor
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
                        retention.window_of(start, "heater_power"),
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
                    heater_through = retention.legacy_heater_through(db)
                    aggregates = db.execute(
                        "SELECT a.*,s.payload,s.signature,s.role,s.channel FROM aggregates a JOIN aggregate_series s ON s.id=a.series "
                        f"WHERE s.role IN ({placeholders}) AND a.window>=? AND a.window<=? AND a.seq<=? "
                        "AND a.window+CASE WHEN s.role GLOB 'heater_*' THEN ? ELSE ? END>? "
                        "AND (a.window,0,2,a.seq)>(?,?,?,?) ORDER BY a.window,a.seq LIMIT ?",
                        (
                            *session.roles,
                            window_start,
                            retention.seconds(end),
                            upper["aggregates"],
                            retention.HEATER_WINDOW,
                            retention.WINDOW_SECONDS,
                            retention.seconds(start),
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
                                        item[:17],
                                        legacy_through=legacy_through,
                                        heater_through=heater_through,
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
                gaps = (
                    [
                        dict(
                            zip(
                                (
                                    "source_id",
                                    "role",
                                    "start",
                                    "end",
                                    "reason",
                                    "count",
                                ),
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
                                MAX_GAPS + int(read_only),
                            ),
                        )
                    ]
                    if include_gaps
                    else []
                )
                if len(gaps) > MAX_GAPS:
                    raise ExportLimitError("export_row_limit")
                if read_only:
                    for gap in gaps:
                        validate_discontinuity(gap)
            next_cursor = session.cursor(merged[-1][0]) if more else None
            return [item[1] for item in merged], gaps, next_cursor
        except (ExportContinuityError, ExportLimitError):
            raise
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT and timed_out():
                raise ExportLimitError("export_time_limit") from error
            raise StorageError("read_error") from error
        except MemoryError as error:
            if archive_snapshot is not None:
                raise ExportLimitError("export_size_limit") from error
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
            self._airflow_loss_receipts.clear()
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
            raise StorageError("delete_error") from error
