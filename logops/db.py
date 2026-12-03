"""SQLite access layer for the log archive.

Design notes
------------
* The active database is always the single canonical file ``logs.db``.  A
  "slimming" (VACUUM INTO) result is built next to it as ``logs.db.next`` and
  becomes visible through one atomic ``os.replace``.  There is therefore never a
  moment where ``logs.db`` is half-written: crash recovery simply removes the
  ``.next`` orphan and keeps using the last complete file.
* All writes are serialised through one writer thread.  A write is acknowledged
  to the HTTP client only after ``COMMIT`` returns, so "confirmed" means
  durable.
* Readers use short-lived read-only connections.  A reader/exclusive gate lets
  the cutover wait for in-flight queries (milliseconds) without stopping normal
  serving.
* Appends are idempotent on ``request_id`` (UNIQUE + INSERT OR IGNORE).  The
  catch-up copy between the VACUUM snapshot and the cutover can therefore be
  re-run safely and a client may resend anything whose outcome it never saw.
"""
from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Any, Iterable

from .queue import BatchQueue, QueueConfig, TokenBucket


SCHEMA = """
CREATE TABLE IF NOT EXISTS logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id  TEXT    NOT NULL UNIQUE,
    ts          REAL    NOT NULL,
    level       TEXT    NOT NULL,
    source      TEXT    NOT NULL DEFAULT '',
    message     TEXT    NOT NULL,
    meta        TEXT    NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS ix_logs_ts ON logs(ts);
CREATE INDEX IF NOT EXISTS ix_logs_level_ts ON logs(level, ts);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

# Stored in PRAGMA user_version, which VACUUM INTO / VACUUM preserve.
SCHEMA_VERSION = 1
APPLICATION_ID = 0x4C4F474F  # "LOGO"

LEVELS = ("DEBUG", "INFO", "WARN", "ERROR")


class DbError(RuntimeError):
    pass


def connect(path: str, *, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=15.0)
    else:
        conn = sqlite3.connect(path, timeout=15.0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=15000")
    if not readonly:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
    return conn


def init_new_db(path: str, *, page_size: int = 4096, auto_vacuum: str = "NONE") -> None:
    """Create a brand-new database file with an explicit on-disk layout."""
    conn = sqlite3.connect(path, isolation_level=None)
    try:
        conn.execute(f"PRAGMA page_size={int(page_size)}")
        conn.execute(f"PRAGMA auto_vacuum={auto_vacuum}")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
        conn.execute(f"PRAGMA application_id={APPLICATION_ID}")
        conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
    finally:
        conn.close()


def _user_version(conn: sqlite3.Connection) -> int:
    return int(conn.execute("PRAGMA user_version").fetchone()[0])


def _ensure_schema(conn: sqlite3.Connection) -> None:
    version = _user_version(conn)
    if version == SCHEMA_VERSION:
        return
    if version == 0:
        conn.executescript(SCHEMA)
        conn.execute(f"PRAGMA application_id={APPLICATION_ID}")
        conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        return
    raise DbError(f"unsupported schema version {version} (expected {SCHEMA_VERSION})")


@dataclass(frozen=True)
class LogRecord:
    request_id: str
    level: str
    message: str
    source: str = ""
    meta: str = "{}"
    ts: float | None = None


@dataclass(frozen=True)
class WriteResult:
    id: int
    request_id: str
    duplicate: bool


def _insert_many(conn: sqlite3.Connection, records: list[LogRecord]) -> list[WriteResult]:
    """Insert records idempotently on ``request_id``."""
    out: list[WriteResult] = []
    conn.execute("BEGIN IMMEDIATE")
    try:
        for rec in records:
            ts = time.time() if rec.ts is None else float(rec.ts)
            try:
                cur = conn.execute(
                    "INSERT INTO logs(request_id, ts, level, source, message, meta) VALUES(?,?,?,?,?,?)",
                    (rec.request_id, ts, rec.level, rec.source, rec.message, rec.meta),
                )
                out.append(WriteResult(int(cur.lastrowid), rec.request_id, False))
            except sqlite3.IntegrityError:
                row = conn.execute("SELECT id FROM logs WHERE request_id=?", (rec.request_id,)).fetchone()
                if row is None:
                    raise
                out.append(WriteResult(int(row["id"]), rec.request_id, True))
        conn.execute("COMMIT")
    except BaseException:
        with contextlib.suppress(sqlite3.Error):
            conn.execute("ROLLBACK")
        raise
    return out


class LogStore:
    """Owns the active database file and serialises all writes.

    All append batches go through a :class:`~logops.queue.BatchQueue` (FIFO,
    capacity + ERROR reservation, pre-write timeout/rate returns).  The queue's
    single worker thread is the writer thread and owns ``_writer_conn``; the
    slim cutover parks that worker with a pause barrier and swaps the
    connection while it is parked.
    """

    def __init__(
        self,
        data_dir: str,
        state_path: str | None = None,
        *,
        data_file: str = "logs.db",
        queue_config: QueueConfig | None = None,
        rate_limiter: TokenBucket | None = None,
    ):
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.data_file = data_file
        self.active_path = os.path.join(self.data_dir, data_file)
        self.state_path = state_path or os.path.join(self.data_dir, "state.json")

        self._state_lock = threading.RLock()
        self._writer_conn: sqlite3.Connection | None = None
        self._started = False
        self._stopping = False
        self._last_error: str | None = None

        # Batch write pipeline (admission policy, FIFO worker, pause barrier).
        self._queue_config = queue_config or QueueConfig.from_env()
        self._queue = BatchQueue(
            write=self._write_batch_on_worker,
            config=self._queue_config,
            limiter=rate_limiter,
        )

        # reader/exclusive gate
        self._gate = threading.Condition()
        self._active_readers = 0
        self._exclusive = False

        self._cleanup_orphans()
        self._ensure_active()

    # ---------------------------------------------------------------- state
    @property
    def active_name(self) -> str:
        return os.path.basename(self.active_path)
    def _read_state_file(self) -> dict[str, Any]:
        try:
            with open(self.state_path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except FileNotFoundError:
            return {}
        except (OSError, ValueError):
            return {}

    def _write_state(self, **changes: Any) -> None:
        with self._state_lock:
            state = self._read_state_file()
            state.update(changes)
            state["active_db"] = os.path.basename(self.active_path)
            state["updated_at"] = time.time()
            tmp = self.state_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(state, fh, indent=2, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self.state_path)
            _fsync_dir(self.data_dir)

    def state(self) -> dict[str, Any]:
        return self._read_state_file()

    def _cleanup_orphans(self) -> None:
        """Remove half-written init files, but never a resumable ``.next`` build.

        ``logs.db.next`` may be the result of a completed snapshot whose swap
        was interrupted; SlimController decides its fate from its journal.
        """
        for suffix in (".init", ".init-wal", ".init-shm", ".partial"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(self.active_path + suffix)

    def _ensure_active(self) -> None:
        if not os.path.exists(self.active_path):
            tmp = self.active_path + ".init"
            with contextlib.suppress(FileNotFoundError):
                os.remove(tmp)
            init_new_db(tmp)
            os.replace(tmp, self.active_path)
            _fsync_dir(self.data_dir)
        conn = connect(self.active_path)
        try:
            _ensure_schema(conn)
            ok = conn.execute("PRAGMA quick_check").fetchone()[0]
            if ok != "ok":
                raise DbError(f"active database failed quick_check: {ok}")
        finally:
            conn.close()
        self._write_state()

    # ------------------------------------------------------------- lifecycle
    @property
    def queue(self) -> BatchQueue:
        """The shared admission/FIFO batch queue used by form and API."""
        return self._queue

    def _write_batch_on_worker(self, records: list[LogRecord]) -> list[WriteResult]:
        """Synchronous batch write invoked on the BatchQueue writer thread."""
        conn = self._writer_conn
        if conn is None:
            raise DbError("writer connection is closed")
        try:
            results = _insert_many(conn, records)
        except BaseException as exc:
            self._last_error = f"{type(exc).__name__}: {exc}"
            raise
        self._last_error = None
        return results

    def start(self) -> None:
        with self._state_lock:
            if self._started:
                return
            self._writer_conn = connect(self.active_path)
            _ensure_schema(self._writer_conn)
            self._started = True
            self._stopping = False
            self._queue.start()

    def stop(self) -> None:
        with self._state_lock:
            if not self._started:
                return
            self._stopping = True
        # Stop the worker first (it releases a parked pause barrier itself).
        self._queue.stop(timeout=30)
        with self._state_lock:
            if self._writer_conn:
                with contextlib.suppress(sqlite3.Error):
                    self._writer_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    self._writer_conn.close()
            self._writer_conn = None
            self._started = False

    # ---------------------------------------------------------------- writes
    def append(
        self,
        records: Iterable[LogRecord],
        *,
        timeout: float | None = None,
        source: str = "api",
    ) -> list[WriteResult]:
        """Submit one batch to the shared queue and wait for its commit.

        ``timeout``, when given, caps the caller's total wait; the queue's
        own ``queue_timeout`` / ``write_timeout`` config governs the normal
        pre-write return and post-start unknown-outcome classification.
        """
        records = list(records)
        if not records:
            return []
        if not self._started or self._stopping:
            raise DbError("writer is not running")
        return self._queue.submit(records, source=source, wait_timeout=timeout)

    def pick_request_id(self, request_id: str | None) -> str:
        return request_id or f"auto-{time.time_ns()}"

    # ----------------------------------------------------------------- reads
    @contextlib.contextmanager
    def reader_scope(self):
        with self._gate:
            while self._exclusive:
                self._gate.wait()
            self._active_readers += 1
        try:
            yield
        finally:
            with self._gate:
                self._active_readers -= 1
                self._gate.notify_all()

    def query(
        self,
        *,
        limit: int = 100,
        offset: int = 0,
        level: str | None = None,
        q: str | None = None,
        request_id: str | None = None,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 500))
        offset = max(0, int(offset))
        where: list[str] = []
        args: list[Any] = []
        if level:
            where.append("level = ?")
            args.append(level)
        if request_id:
            where.append("request_id = ?")
            args.append(request_id)
        if q:
            where.append("(message LIKE ? OR request_id LIKE ? OR source LIKE ?)")
            like = f"%{q}%"
            args.extend([like, like, like])
        clause = ("WHERE " + " AND ".join(where)) if where else ""
        sql = (
            "SELECT id, request_id, ts, level, source, message, meta FROM logs "
            f"{clause} ORDER BY id DESC LIMIT ? OFFSET ?"
        )
        with self.reader_scope():
            path = self.active_path
            with contextlib.closing(connect(path, readonly=True)) as conn:
                rows = conn.execute(sql, (*args, limit, offset)).fetchall()
        return [dict(r) for r in rows]

    def count(self, *, level: str | None = None, q: str | None = None) -> int:
        where: list[str] = []
        args: list[Any] = []
        if level:
            where.append("level = ?")
            args.append(level)
        if q:
            where.append("(message LIKE ? OR request_id LIKE ? OR source LIKE ?)")
            like = f"%{q}%"
            args.extend([like, like, like])
        clause = ("WHERE " + " AND ".join(where)) if where else ""
        with self.reader_scope():
            with contextlib.closing(connect(self.active_path, readonly=True)) as conn:
                return int(conn.execute(f"SELECT count(*) FROM logs {clause}", args).fetchone()[0])

    def snapshot_marks(self) -> dict[str, Any]:
        """Read the state that a VACUUM INTO snapshot is guaranteed to contain.

        Must be called *before* starting VACUUM INTO.  Rows committed after this
        read may or may not be inside the snapshot, so the catch-up copy starts
        strictly after ``max_id`` and is idempotent.
        """
        with self.reader_scope():
            with contextlib.closing(connect(self.active_path, readonly=True)) as conn:
                row = conn.execute("SELECT count(*) AS n, coalesce(max(id), 0) AS mx FROM logs").fetchone()
        return {"count": int(row["n"]), "max_id": int(row["mx"])}

    def stats(self) -> dict[str, Any]:
        path = self.active_path
        out: dict[str, Any] = {"active_db": path, "read_error": None}
        try:
            with self.reader_scope():
                with contextlib.closing(connect(path, readonly=True)) as conn:
                    out["count"] = int(conn.execute("SELECT count(*) FROM logs").fetchone()[0])
                    out["max_id"] = conn.execute("SELECT max(id) FROM logs").fetchone()[0]
                    out["page_size"] = int(conn.execute("PRAGMA page_size").fetchone()[0])
                    out["page_count"] = int(conn.execute("PRAGMA page_count").fetchone()[0])
                    out["freelist_count"] = int(conn.execute("PRAGMA freelist_count").fetchone()[0])
                    out["journal_mode"] = conn.execute("PRAGMA journal_mode").fetchone()[0]
                    out["auto_vacuum"] = int(conn.execute("PRAGMA auto_vacuum").fetchone()[0])
                    out["schema_version"] = _user_version(conn)
                    out["integrity"] = conn.execute("PRAGMA quick_check").fetchone()[0]
        except sqlite3.Error as exc:  # keep the dashboard alive
            out["read_error"] = f"{type(exc).__name__}: {exc}"
        out["last_error"] = self._last_error
        out["queue"] = self._queue.stats()
        out["files"] = file_usage(path)
        out["state"] = self._read_state_file()
        return out

    # ---------------------------------------------------- cutover primitives
    def suspend_writes(self, timeout: float = 30.0) -> None:
        """Park the queue worker after all already-queued batches are committed.

        Batches submitted while parked stay in the shared queue (subject to
        capacity and queue timeout); returned batches are skipped on resume.
        """
        if not self._started:
            raise DbError("writer is not running")
        self._queue.pause(timeout=timeout)

    def resume_writes(self) -> None:
        self._queue.resume()

    def release_after_failed_maintenance(self) -> None:
        """Make the store usable again after a cutover failed half way."""
        with contextlib.suppress(Exception):
            self.ensure_writer_open()
        self.resume_writes()

    def checkpoint_wal(self, *, timeout: float = 30.0) -> dict[str, Any]:
        """Fold committed frames back into the main file so the WAL can shrink.

        Runs as a control job on the queue's writer thread so it never races an
        in-flight commit.  This is the "WAL is bigger than the DB" fix that does
        not require a full rebuild.
        """

        def _checkpoint() -> dict[str, Any]:
            conn = self._writer_conn
            if conn is None:
                raise DbError("writer connection is closed")
            # PASSIVE never blocks on readers; TRUNCATE then shrinks the WAL
            # file when nothing is reading it.
            passive = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            trunc = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            self._last_error = None
            return {"passive": tuple(passive), "truncate": tuple(trunc)}

        return self._queue.run_control(_checkpoint, timeout=timeout)

    def _enter_exclusive(self, timeout: float = 15.0) -> None:
        deadline = time.monotonic() + timeout
        with self._gate:
            while self._exclusive:
                self._gate.wait(timeout=0.1)
            self._exclusive = True
            while self._active_readers:
                left = deadline - time.monotonic()
                if left <= 0:
                    self._exclusive = False
                    self._gate.notify_all()
                    raise TimeoutError("readers did not drain before cutover")
                self._gate.wait(timeout=min(0.05, left))

    def _exit_exclusive(self) -> None:
        with self._gate:
            self._exclusive = False
            self._gate.notify_all()

    def checkpoint_and_close_writer(self) -> None:
        """Checkpoint + close the old writer so its WAL is folded into the file."""
        with self._state_lock:
            conn = self._writer_conn
            if conn is not None:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                conn.close()
            self._writer_conn = None

    def open_writer(self) -> None:
        with self._state_lock:
            self._writer_conn = connect(self.active_path)
            _ensure_schema(self._writer_conn)
            self._last_error = None

    def ensure_writer_open(self) -> None:
        """Reopen the write connection if a failed cutover closed it."""
        with self._state_lock:
            if self._writer_conn is None:
                self.open_writer()

    def install_active(self, next_path: str) -> dict[str, Any]:
        """Atomically replace the active file with a fully built ``next_path``.

        The caller must have suspended writes and entered exclusive mode.
        """
        before = file_usage(self.active_path)
        self.checkpoint_and_close_writer()
        for suffix in ("-wal", "-shm", "-journal"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(self.active_path + suffix)
        # The ``.next`` file was built in WAL mode, but with no other connection
        # open its frames were folded in and its sidecars removed when the build
        # connection closed.  Clear any residue so we never attach a stale WAL to
        # the renamed main file.
        for suffix in ("-wal", "-shm", "-journal"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(next_path + suffix)
        os.replace(next_path, self.active_path)
        _fsync_dir(self.data_dir)
        self.open_writer()
        after = file_usage(self.active_path)
        return {"before": before, "after": after, "freed_bytes": max(0, before["total"] - after["total"])}

    def begin_maintenance_exclusive(self) -> None:
        self._enter_exclusive()

    def end_maintenance_exclusive(self) -> None:
        self._exit_exclusive()


def file_usage(db_path: str) -> dict[str, Any]:
    """Disk usage for the main file, its SQLite sidecars, and temp spill files.

    ``temp`` counts SQLite temporary artifacts that sit next to the database
    (e.g. ``logs.db-mjXXXX`` statement journals or sorter spill), not the
    ``.next`` build target - that is reported separately as ``other`` so the
    active database's footprint is not inflated by a pending slimming run.
    """
    base: dict[str, Any] = {
        "main": 0,
        "wal": 0,
        "shm": 0,
        "journal": 0,
        "temp": 0,
        "other": 0,
        "total": 0,
        "files": {},
        "other_files": {},
        "exists": os.path.exists(db_path),
    }
    if not base["exists"]:
        return base
    for key, suffix in (("main", ""), ("wal", "-wal"), ("shm", "-shm"), ("journal", "-journal")):
        size = _size(db_path + suffix)
        base[key] = size
        if size:
            base["files"][os.path.basename(db_path) + suffix] = size
    folder = os.path.dirname(db_path) or "."
    name = os.path.basename(db_path)
    known = {name, name + "-wal", name + "-shm", name + "-journal"}
    for entry in _listdir(folder):
        if not entry.startswith(name) or entry in known:
            continue
        full = os.path.join(folder, entry)
        if not os.path.isfile(full):
            continue
        size = _size(full)
        if entry.startswith(name + "-"):
            # SQLite temp sidecars: -mj<random>, -stmtjrnl, -lang, ...
            base["temp"] += size
            if size:
                base["files"][entry] = size
        else:
            # Build artifacts such as logs.db.next / logs.db.init.
            base["other"] += size
            if size:
                base["other_files"][entry] = size
    base["total"] = base["main"] + base["wal"] + base["shm"] + base["journal"] + base["temp"]
    return base


def _size(path: str) -> int:
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def _listdir(path: str) -> list[str]:
    try:
        return os.listdir(path)
    except OSError:
        return []


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
