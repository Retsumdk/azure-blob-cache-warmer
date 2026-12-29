"""The on-disk cache: index, payloads, partials, locks and eviction.

Layout under the cache root::

    <root>/
      index.sqlite3            # entries + schema version, WAL, one connection per thread
      objects/<aa>/<key>.blob  # payloads, content-addressed by key = sha256(container/name)
      partial/<key>.part       # in-flight downloads, resumable with a Range request
      partial/<key>.part.json  # ETag/size of the partial, so a resume cannot cross versions
      locks/<key>.lock         # per-blob advisory lock, honoured across processes

Why SQLite for the index and plain files for the payloads: the index needs transactions,
LRU ordering and crash safety; the payloads need to be readable by other tools and never
loaded into memory. Putting blobs in BLOB columns would make every eviction a rewrite of
the database.

Three invariants this module enforces, because breaking any of them is how a cache
silently starts serving short files:

1. A payload only appears at its final path by ``os.replace`` of a fully written file.
2. A row only exists for a payload whose size (and, by default, digest) was checked
   after the bytes landed.
3. A partial only resumes when the ETag *and* total size match the new listing, so a
   blob that changed mid-download cannot be stitched from two versions.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any

from .errors import CacheCorruptError, ConfigError, IntegrityError, LockTimeout, WarmerError
from .models import BlobRef, normalize_etag

__all__ = [
    "BlobStore",
    "CacheEntry",
    "CacheStats",
    "EvictionResult",
    "PartHandle",
    "VerifyReport",
]

SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS entries (
    key           TEXT PRIMARY KEY,
    container     TEXT NOT NULL,
    name          TEXT NOT NULL,
    path          TEXT NOT NULL,
    size          INTEGER NOT NULL,
    etag          TEXT NOT NULL DEFAULT '',
    sha256        TEXT NOT NULL DEFAULT '',
    last_modified TEXT,
    fetched_at    REAL NOT NULL,
    last_access   REAL NOT NULL,
    hits          INTEGER NOT NULL DEFAULT 0,
    verified_at   REAL
);
CREATE INDEX IF NOT EXISTS entries_lru ON entries(last_access);
CREATE TABLE IF NOT EXISTS meta (
    name  TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


@dataclass(frozen=True, slots=True)
class CacheEntry:
    """One cached object."""

    key: str
    container: str
    name: str
    path: str
    size: int
    etag: str
    sha256: str
    fetched_at: float
    last_access: float
    hits: int = 0
    last_modified: str | None = None
    verified_at: float | None = None

    @property
    def display(self) -> str:
        return f"{self.container}/{self.name}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "container": self.container,
            "name": self.name,
            "path": self.path,
            "size": self.size,
            "etag": self.etag,
            "sha256": self.sha256,
            "fetched_at": self.fetched_at,
            "last_access": self.last_access,
            "hits": self.hits,
            "last_modified": self.last_modified,
            "verified_at": self.verified_at,
        }


@dataclass(frozen=True, slots=True)
class CacheStats:
    """Aggregate view used by ``abw status``."""

    entries: int
    total_bytes: int
    budget_bytes: int | None = None
    partials: int = 0
    oldest_access: float | None = None
    newest_access: float | None = None

    @property
    def utilisation(self) -> float:
        if not self.budget_bytes:
            return 0.0
        return min(1.0, self.total_bytes / self.budget_bytes)

    def to_dict(self) -> dict[str, Any]:
        return {
            "entries": self.entries,
            "total_bytes": self.total_bytes,
            "budget_bytes": self.budget_bytes,
            "partials": self.partials,
            "utilisation": round(self.utilisation, 4),
            "oldest_access": self.oldest_access,
            "newest_access": self.newest_access,
        }


@dataclass(frozen=True, slots=True)
class EvictionResult:
    """What eviction removed (or would remove, when dry-run)."""

    removed: tuple[CacheEntry, ...] = ()
    bytes_freed: int = 0
    remaining_bytes: int = 0
    dry_run: bool = False

    @property
    def count(self) -> int:
        return len(self.removed)

    def to_dict(self) -> dict[str, Any]:
        return {
            "removed": [entry.display for entry in self.removed],
            "count": self.count,
            "bytes_freed": self.bytes_freed,
            "remaining_bytes": self.remaining_bytes,
            "dry_run": self.dry_run,
        }


@dataclass(frozen=True, slots=True)
class VerifyReport:
    """Result of checking index against disk."""

    checked: int = 0
    ok: int = 0
    missing: tuple[str, ...] = ()
    size_mismatch: tuple[str, ...] = ()
    digest_mismatch: tuple[str, ...] = ()
    repaired: int = 0

    @property
    def problems(self) -> int:
        return len(self.missing) + len(self.size_mismatch) + len(self.digest_mismatch)

    def to_dict(self) -> dict[str, Any]:
        return {
            "checked": self.checked,
            "ok": self.ok,
            "missing": list(self.missing),
            "size_mismatch": list(self.size_mismatch),
            "digest_mismatch": list(self.digest_mismatch),
            "problems": self.problems,
            "repaired": self.repaired,
        }


class PartHandle:
    """An open, appendable partial download."""

    __slots__ = ("_stream", "etag", "key", "meta_path", "offset", "path", "total", "written")

    def __init__(
        self,
        key: str,
        path: Path,
        meta_path: Path,
        offset: int,
        total: int,
        etag: str,
        stream: IO[bytes],
    ) -> None:
        self.key = key
        self.path = path
        self.meta_path = meta_path
        self.offset = offset
        self.total = total
        self.etag = etag
        self._stream = stream
        self.written = offset

    def write(self, chunk: bytes) -> None:
        """Append a chunk received from the transport."""
        self._stream.write(chunk)
        self.written += len(chunk)

    def flush(self) -> None:
        if self._stream.closed:
            return
        self._stream.flush()
        os.fsync(self._stream.fileno())

    @property
    def closed(self) -> bool:
        return self._stream.closed

    def close(self) -> None:
        with contextlib.suppress(ValueError, OSError):
            self._stream.close()


class BlobStore:
    """A crash-safe, LRU-evicting cache of blob payloads."""

    def __init__(
        self,
        root: str | Path,
        *,
        budget_bytes: int | None = None,
        clock: Callable[[], float] = time.time,
        verify_digest_on_commit: bool = True,
        lock_timeout: float = 120.0,
    ) -> None:
        self.root = Path(root).expanduser()
        self.budget_bytes = budget_bytes
        self.verify_digest_on_commit = verify_digest_on_commit
        self.lock_timeout = lock_timeout
        self._clock = clock
        self._local = threading.local()
        self._write_lock = threading.Lock()
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            (self.root / "objects").mkdir(exist_ok=True)
            (self.root / "partial").mkdir(exist_ok=True)
            (self.root / "locks").mkdir(exist_ok=True)
        except OSError as exc:
            raise ConfigError(f"cannot create cache directory {self.root}: {exc}") from exc
        self._db_path = self.root / "index.sqlite3"
        self._init_schema()

    # -- connections ---------------------------------------------------------

    def _conn(self) -> sqlite3.Connection:
        connection: sqlite3.Connection | None = getattr(self._local, "connection", None)
        if connection is None:
            connection = sqlite3.connect(self._db_path, timeout=10.0)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=NORMAL")
            connection.execute("PRAGMA busy_timeout=10000")
            self._local.connection = connection
        return connection

    def _init_schema(self) -> None:
        connection = self._conn()
        with connection:
            connection.executescript(_SCHEMA)
            row = connection.execute(
                "SELECT value FROM meta WHERE name = 'schema_version'"
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO meta(name, value) VALUES ('schema_version', ?)",
                    (str(SCHEMA_VERSION),),
                )
            elif int(row["value"]) > SCHEMA_VERSION:
                raise CacheCorruptError(
                    f"cache index schema {row['value']} is newer than this build "
                    f"({SCHEMA_VERSION})",
                    hint="upgrade the tool, or point --cache-dir at a fresh directory",
                )

    def close(self) -> None:
        connection: sqlite3.Connection | None = getattr(self._local, "connection", None)
        if connection is not None:
            connection.close()
            self._local.connection = None

    # -- paths ---------------------------------------------------------------

    def payload_path(self, key: str) -> Path:
        return self.root / "objects" / key[:2] / f"{key}.blob"

    def part_path(self, key: str) -> Path:
        return self.root / "partial" / f"{key}.part"

    def _meta_path(self, key: str) -> Path:
        return self.root / "partial" / f"{key}.part.json"

    # -- lookups -------------------------------------------------------------

    def lookup(self, key: str) -> CacheEntry | None:
        row = self._conn().execute("SELECT * FROM entries WHERE key = ?", (key,)).fetchone()
        if row is None:
            return None
        return self._row_to_entry(row)

    def entry(self, container: str, name: str) -> CacheEntry | None:
        ref = BlobRef(container=container, name=name)
        return self.lookup(ref.key)

    def iter_entries(self) -> Iterator[CacheEntry]:
        cursor = self._conn().execute("SELECT * FROM entries ORDER BY last_access DESC")
        for row in cursor:
            yield self._row_to_entry(row)

    @staticmethod
    def _row_to_entry(row: sqlite3.Row) -> CacheEntry:
        return CacheEntry(
            key=row["key"],
            container=row["container"],
            name=row["name"],
            path=row["path"],
            size=int(row["size"]),
            etag=normalize_etag(row["etag"]),
            sha256=row["sha256"],
            fetched_at=float(row["fetched_at"]),
            last_access=float(row["last_access"]),
            hits=int(row["hits"]),
            last_modified=row["last_modified"],
            verified_at=float(row["verified_at"]) if row["verified_at"] is not None else None,
        )

    def is_fresh(self, ref: BlobRef) -> bool:
        """True when the cache holds this exact version of the blob."""
        entry = self.lookup(ref.key)
        if entry is None:
            return False
        if normalize_etag(ref.etag) and entry.etag != normalize_etag(ref.etag):
            return False
        if ref.size and entry.size != ref.size:
            return False
        path = Path(entry.path)
        try:
            return path.stat().st_size == entry.size
        except OSError:
            return False

    def touch(self, key: str, hits: int = 1) -> None:
        """Record a read: bumps ``last_access`` for LRU ordering."""
        connection = self._conn()
        with self._write_lock, connection:
            connection.execute(
                "UPDATE entries SET last_access = ?, hits = hits + ? WHERE key = ?",
                (self._clock(), hits, key),
            )

    def remove(self, key: str) -> bool:
        """Delete a row and its payload."""
        with self._write_lock:
            connection = self._conn()
            entry = self.lookup(key)
            if entry is None:
                return False
            with connection:
                connection.execute("DELETE FROM entries WHERE key = ?", (key,))
        path = Path(entry.path)
        with contextlib.suppress(FileNotFoundError):
            path.unlink()
        return True

    # -- locking -------------------------------------------------------------

    @contextlib.contextmanager
    def lock(self, key: str, *, timeout: float | None = None) -> Iterator[None]:
        """Hold the cross-process single-flight lock for one blob."""
        wait = self.lock_timeout if timeout is None else timeout
        path = self.root / "locks" / f"{key}.lock"
        handle = path.open("a+b")
        deadline = time.monotonic() + wait
        acquired = False
        try:
            try:
                import fcntl
            except ImportError:  # pragma: no cover - Windows
                yield
                return
            while True:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise LockTimeout(
                            f"another process is fetching {key[:12]}…",
                            hint="wait, or raise --lock-timeout",
                        ) from None
                    time.sleep(0.05)
            yield
        finally:
            if acquired:
                with contextlib.suppress(OSError):
                    import fcntl

                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()

    # -- partial downloads ---------------------------------------------------

    def open_part(self, ref: BlobRef) -> PartHandle:
        """Open (or resume) the partial file for ``ref``."""
        key = ref.key
        part = self.part_path(key)
        sidecar = self._meta_path(key)
        offset = 0
        resume = False
        if ref.etag and part.exists():
            try:
                recorded = json.loads(sidecar.read_text())
            except (OSError, ValueError):
                recorded = {}
            same_version = normalize_etag(recorded.get("etag")) == normalize_etag(ref.etag)
            same_size = int(recorded.get("size", -1)) == ref.size
            on_disk = part.stat().st_size
            if same_version and same_size and 0 < on_disk < max(ref.size, 1):
                offset = on_disk
                resume = True
        if not resume:
            with contextlib.suppress(FileNotFoundError):
                part.unlink()
            offset = 0
        part.parent.mkdir(parents=True, exist_ok=True)
        stream = part.open("ab" if resume else "wb")
        handle = PartHandle(
            key=key,
            path=part,
            meta_path=sidecar,
            offset=offset,
            total=ref.size,
            etag=normalize_etag(ref.etag),
            stream=stream,
        )
        return handle

    def suspend(self, handle: PartHandle) -> None:
        """Close a failed partial, keeping enough state to resume it later."""
        with contextlib.suppress(OSError):
            handle.flush()
        handle.close()
        with contextlib.suppress(OSError):
            handle.meta_path.write_text(
                json.dumps(
                    {
                        "etag": handle.etag,
                        "size": handle.total,
                        "bytes": handle.path.stat().st_size,
                        "at": self._clock(),
                    }
                )
            )

    def discard_part(self, key: str) -> None:
        for path in (self.part_path(key), self._meta_path(key)):
            with contextlib.suppress(FileNotFoundError):
                path.unlink()

    def prune_partials(self, *, max_age: float = 86_400.0) -> int:
        """Delete stale partials (default: older than a day)."""
        now = self._clock()
        removed = 0
        for part in (self.root / "partial").glob("*.part"):
            try:
                age = now - part.stat().st_mtime
            except OSError:
                continue
            if age > max_age:
                self.discard_part(part.name[: -len(".part")])
                removed += 1
        return removed

    # -- commit --------------------------------------------------------------

    def commit(
        self,
        handle: PartHandle,
        ref: BlobRef,
        *,
        digest: str | None = None,
    ) -> CacheEntry:
        """Validate the bytes on disk, then publish the payload atomically."""
        handle.flush()
        handle.close()
        size = handle.path.stat().st_size
        if ref.size and size != ref.size:
            self.suspend(handle)
            raise IntegrityError(
                f"{ref.display}: expected {ref.size} bytes, cache holds {size}",
                hint="re-run to resume from the bytes already downloaded",
            )
        if digest is None and self.verify_digest_on_commit:
            digest = hash_file(handle.path)
        final = self.payload_path(ref.key)
        final.parent.mkdir(parents=True, exist_ok=True)
        os.replace(handle.path, final)
        with contextlib.suppress(FileNotFoundError):
            handle.meta_path.unlink()
        now = self._clock()
        connection = self._conn()
        with self._write_lock, connection:
            connection.execute(
                """
                INSERT INTO entries (key, container, name, path, size, etag, sha256,
                                     last_modified, fetched_at, last_access, hits, verified_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
                ON CONFLICT(key) DO UPDATE SET
                    path = excluded.path,
                    size = excluded.size,
                    etag = excluded.etag,
                    sha256 = excluded.sha256,
                    last_modified = excluded.last_modified,
                    fetched_at = excluded.fetched_at,
                    last_access = excluded.last_access,
                    verified_at = excluded.verified_at
                """,
                (
                    ref.key,
                    ref.container,
                    ref.name,
                    str(final),
                    size,
                    normalize_etag(ref.etag),
                    digest or "",
                    ref.last_modified.isoformat() if ref.last_modified else None,
                    now,
                    now,
                    now if digest else None,
                ),
            )
        entry = self.lookup(ref.key)
        if entry is None:  # pragma: no cover - insert just succeeded
            raise CacheCorruptError(f"entry for {ref.display} vanished immediately after commit")
        return entry

    # -- eviction ------------------------------------------------------------

    def stats(self) -> CacheStats:
        row = (
            self._conn()
            .execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(size), 0) AS total, "
                "MIN(last_access) AS oldest, MAX(last_access) AS newest FROM entries"
            )
            .fetchone()
        )
        partials = len(list((self.root / "partial").glob("*.part")))
        return CacheStats(
            entries=int(row["n"]),
            total_bytes=int(row["total"]),
            budget_bytes=self.budget_bytes,
            partials=partials,
            oldest_access=row["oldest"],
            newest_access=row["newest"],
        )

    def evict(
        self,
        *,
        target_bytes: int | None = None,
        protect: set[str] | None = None,
        dry_run: bool = False,
    ) -> EvictionResult:
        """Evict least-recently-used entries until the cache fits ``target_bytes``."""
        target = self.budget_bytes if target_bytes is None else target_bytes
        stats = self.stats()
        if target is None or stats.total_bytes <= target:
            return EvictionResult(remaining_bytes=stats.total_bytes, dry_run=dry_run)
        protected = protect or set()
        candidates = [
            entry
            for entry in reversed(list(self.iter_entries()))  # oldest access first
            if entry.key not in protected
        ]
        removed: list[CacheEntry] = []
        freed = 0
        remaining = stats.total_bytes
        for entry in candidates:
            if remaining <= target:
                break
            removed.append(entry)
            freed += entry.size
            remaining -= entry.size
            if not dry_run:
                self.remove(entry.key)
        return EvictionResult(
            removed=tuple(removed),
            bytes_freed=freed,
            remaining_bytes=max(0, remaining),
            dry_run=dry_run,
        )

    # -- verification --------------------------------------------------------

    def verify(
        self,
        *,
        repair: bool = False,
        digests: bool = True,
        limit: int | None = None,
    ) -> VerifyReport:
        """Check every entry against the bytes on disk."""
        missing: list[str] = []
        wrong_size: list[str] = []
        wrong_digest: list[str] = []
        checked = 0
        ok = 0
        repaired = 0
        for entry in list(self.iter_entries()):
            if limit is not None and checked >= limit:
                break
            checked += 1
            path = Path(entry.path)
            problem: str | None = None
            if not path.exists():
                missing.append(entry.display)
                problem = "missing"
            elif path.stat().st_size != entry.size:
                wrong_size.append(entry.display)
                problem = "size"
            elif digests and entry.sha256 and hash_file(path) != entry.sha256:
                wrong_digest.append(entry.display)
                problem = "digest"
            if problem is None:
                ok += 1
                continue
            if repair:
                self.remove(entry.key)
                repaired += 1
        return VerifyReport(
            checked=checked,
            ok=ok,
            missing=tuple(missing),
            size_mismatch=tuple(wrong_size),
            digest_mismatch=tuple(wrong_digest),
            repaired=repaired,
        )


def hash_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Streaming SHA-256 of a file."""
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            while True:
                chunk = stream.read(chunk_size)
                if not chunk:
                    break
                digest.update(chunk)
    except OSError as exc:
        raise WarmerError(f"cannot read {path}: {exc}") from exc
    return digest.hexdigest()
