"""Progressively build a private ZIP from the existing SIT export projection."""

import errno
import hashlib
import json
import os
import time
import uuid
import zipfile
from contextlib import suppress
from os import fstatvfs, statvfs

from .airflow import AIRFLOW_ROLES
from .heaters import HEATER_TEXT
from .history_export import ExportLimitError
from .history_store import MAX_BYTES

ARCHIVE_PAGE_SIZE = 500
ARCHIVE_PAGE_LIMIT = 1300
ARCHIVE_BYTES = 512 * 1024 * 1024
ARCHIVE_DISK_BYTES = 520 * 1024 * 1024
# Reserve room for growth of one main database and its rollback journal.
ARCHIVE_RESERVE_PER_ENTRY = 3 * MAX_BYTES
# A main database and its rollback journal can both need new inodes.
ARCHIVE_INODES_PER_ENTRY = 2
ARCHIVE_SECONDS = 90
DOWNLOAD_SECONDS = 300
DOWNLOAD_CHUNK = 128 * 1024


class EmptyArchiveError(ValueError):
    """No retained data matches this archive selection."""


class _ArchiveStorage:
    """Keep the private spool below its cap and away from SQLite's reserve."""

    def __init__(self, file, reserve):
        self.file = file
        self.reserve = reserve
        self.end = 0

    def write(self, data):
        if not data:
            return 0
        end = self.file.tell() + len(data)
        if end > self.end:
            if end > ARCHIVE_DISK_BYTES:
                raise ExportLimitError("export_size_limit")
            space = fstatvfs(self.file.fileno())
            block = space.f_frsize
            growth = ((end + block - 1) // block - self.end // block) * block
            if space.f_bavail * block < self.reserve + growth:
                raise OSError(errno.ENOSPC, "export_space")
        count = self.file.write(data)
        if count != len(data):
            raise OSError(errno.ENOSPC, "export_space")
        self.end = max(self.end, end)
        return count

    def seek(self, offset, whence=0):
        return self.file.seek(offset, whence)

    def tell(self):
        return self.file.tell()

    def flush(self):
        self.file.flush()


class _Member:
    """CSV-compatible text sink with a shared uncompressed budget and digest."""

    def __init__(self, archive, stream):
        self.archive = archive
        self.stream = stream
        self.digest = hashlib.sha256()
        self.size = 0

    def write(self, text):
        self.archive.check_time()
        data = text.encode("utf-8")
        self.archive.byte_count += len(data)
        if self.archive.byte_count > ARCHIVE_BYTES:
            raise ExportLimitError("export_size_limit")
        self.stream.write(data)
        self.digest.update(data)
        self.size += len(data)
        return len(text)


class HistoryArchive:
    """Executor-owned writer; never publish the private file until finalized."""

    def __init__(self):
        self.deadline = time.monotonic() + ARCHIVE_SECONDS
        self.file = None
        self.zip = None
        self.members = []
        self.counts = {}
        self.byte_count = 0
        self.row_count = 0
        self.covered_start = self.covered_end = None
        self.provenance = set()
        self.origins = set()
        self.export_id = uuid.uuid4().hex

    def check_time(self):
        if time.monotonic() >= self.deadline:
            raise ExportLimitError("export_time_limit")

    def open(self, directory, storage_entries=1):
        self.check_time()
        if not hasattr(os, "O_TMPFILE"):
            raise OSError(errno.EOPNOTSUPP, "anonymous_archive_not_supported")
        reserve = ARCHIVE_RESERVE_PER_ENTRY * storage_entries
        reserved_inodes = ARCHIVE_INODES_PER_ENTRY * storage_entries
        before = statvfs(directory)
        if (
            before.f_favail <= reserved_inodes
            or before.f_bavail * before.f_frsize <= reserve
        ):
            raise OSError(errno.ENOSPC, "export_space")
        # No create-then-unlink race on crashes, and no path usable by another
        # request. Refuse on filesystems without anonymous temporary files.
        fd = os.open(directory, os.O_TMPFILE | os.O_RDWR | os.O_EXCL, 0o600)
        try:
            self.file = os.fdopen(fd, "w+b", buffering=0)
        except BaseException:
            with suppress(OSError):
                os.close(fd)
            raise
        if fstatvfs(fd).f_favail < reserved_inodes:
            raise OSError(errno.ENOSPC, "export_space")
        self.zip = zipfile.ZipFile(
            _ArchiveStorage(self.file, reserve),
            mode="w",
            compression=zipfile.ZIP_DEFLATED,
            compresslevel=1,
        )

    def _track(self, first, last, row):
        if self.covered_start is None or first < self.covered_start:
            self.covered_start = first
        if self.covered_end is None or last > self.covered_end:
            self.covered_end = last
        if row.get("provenance") is not None:
            self.provenance.add(row["provenance"])
        if row.get("origin") is not None:
            self.origins.add(row["origin"])

    def _rows(self, session, kind, rows):
        if kind == "discontinuity":
            for gap in session.gaps(rows):
                self._track(gap["start"], gap["end"], gap)
                yield gap
        else:
            for row in session.records(rows):
                if kind == "aggregate":
                    self._track(row["window_start"], row["window_end"], row)
                else:
                    self._track(row["effective_at"], row["effective_at"], row)
                yield row

    def _member(self, session, kind, rows):
        sequence = self.counts.get(kind, 0) + 1
        name = f"{kind}_{sequence:04d}.{session.format}"
        metadata = session.metadata(None)
        del metadata["complete"], metadata["next_cursor"]
        metadata.update(archive_export_id=self.export_id, category=kind)
        records = self._rows(session, kind, rows)
        with self.zip.open(name, "w") as stream:
            output = _Member(self, stream)
            session.write_rows(
                output,
                metadata,
                () if kind == "discontinuity" else records,
                records if kind == "discontinuity" else (),
            )
        self.members.append(
            {
                "name": name,
                "category": kind,
                "records": len(rows),
                "bytes": output.size,
                "sha256": output.digest.hexdigest(),
            }
        )
        self.row_count += len(rows)
        self.counts[kind] = sequence

    def append(self, session, items, gaps):
        for kind in session.kinds:
            if rows := [item for item in items if item[0] == kind]:
                self._member(session, kind, rows)
        if gaps:
            self._member(session, "discontinuity", gaps)

    def finish(self, session, *, version, clock):
        self.check_time()
        if not self.row_count:
            raise EmptyArchiveError
        categories = [*session.kinds, "discontinuity"]
        for kind in categories:
            if kind not in self.counts:
                self._member(session, kind, ())
        manifest = session.metadata(None)
        del manifest["next_cursor"]
        manifest.update(
            archive_revision=1,
            integration_version=version,
            export_id=self.export_id,
            generated_at=manifest["snapshot_at"],
            clock=clock,
            period_requested=(
                {"selection": "all", "start": None, "end": None}
                if session.all_history
                else {
                    "selection": "range",
                    "start": manifest["start"],
                    "end": manifest["end"],
                }
            ),
            period_covered={"start": self.covered_start, "end": self.covered_end},
            data_format=session.format,
            categories=categories,
            units_by_role={
                role: (
                    "W"
                    if role in ("group_power", "heater_power")
                    else None
                    if role in {"state", "hvac_action", *HEATER_TEXT, *AIRFLOW_ROLES}
                    else "°C"
                )
                for role in session.roles
            },
            derived_units={"duration": "s", "estimated_electric_energy_wh": "Wh"},
            provenance=sorted(self.provenance),
            origins=sorted(self.origins),
            files=self.members,
            total_records=self.row_count,
            warnings=[
                "complete_refers_to_matching_retained_rows",
                "raw_transition_aggregate_and_origins_may_overlap",
                "pseudonymization_is_not_anonymization",
            ]
            + (
                ["discontinuity_details_evicted"]
                if manifest["gap_details_evicted"]
                else []
            ),
        )
        with self.zip.open("manifest.json", "w") as stream:
            _Member(self, stream).write(
                json.dumps(manifest, separators=(",", ":"), allow_nan=False)
            )
        self.zip.close()
        self.zip = None
        self.file.flush()
        size = self.file.tell()
        if size > ARCHIVE_DISK_BYTES:
            raise ExportLimitError("export_size_limit")
        self.check_time()
        self.file.seek(0)
        return size

    def read(self):
        return self.file.read(DOWNLOAD_CHUNK)

    def close(self):
        try:
            if self.zip is not None:
                with suppress(OSError, ExportLimitError):
                    self.zip.close()
                self.zip = None
        finally:
            if self.file is not None:
                with suppress(OSError):
                    self.file.close()
                self.file = None
