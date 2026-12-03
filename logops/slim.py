"""Compaction ("slimming") controller.

Phases
------
``snapshot``  record the live ``max_id``, then ``VACUUM INTO logs.db.next``.
              Reads and writes continue on the live DB the whole time.
``ready``     the new file exists.  This is the pre-swap checkpoint: the job can
              be paused here for as long as the operator wants.  While paused,
              queries and appends keep hitting the live DB.
``catchup``   suspend the writer for a moment (queued appends wait, they do not
              fail), copy every row with ``id >`` the recorded mark into the new
              file with ``INSERT OR IGNORE`` (idempotent), and compare counts.
``swap``      checkpoint + close the old writer, atomically ``os.replace`` the
              new file over ``logs.db``, reopen the writer, drop old WAL/shm.
``verify``    recount, ``quick_check``, and record freed bytes.

Crash safety
------------
``slim-state.json`` is fsynced before/after every transition.  ``pending_swap``
is written *before* the rename and cleared after it, so on restart we can tell
whether the swap already happened:

* ``pending_swap`` + ``logs.db.next`` exists  -> swap did not run; old DB is
  still active and the run can be resumed.
* ``pending_swap`` + no ``logs.db.next``      -> the rename consumed it; the new
  DB is complete and active, so just verify and finish.
* no ``pending_swap`` + ``.next`` exists      -> left over from snapshot; resume
  or discard at the operator's choice.

Rows are keyed by a UNIQUE ``request_id`` and ids are copied verbatim, so a
re-run of catch-up can never duplicate or lose a confirmed row.
"""
from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any

from .db import DbError, LogStore, connect, file_usage


JOURNAL_VERSION = 1
AUTO_VACUUM_MAP = {"NONE": 0, "FULL": 1, "INCREMENTAL": 2}


class _SimulatedCrash(BaseException):
    """Raised by the test fault hook to mimic a process that died mid-run."""


def simulated_crash(_point: str) -> None:
    raise _SimulatedCrash("simulated crash")


class SlimController:
    """Single-flight, pausable, resumable maintenance job."""

    def __init__(self, store: LogStore, *, journal_path: str | None = None):
        self.store = store
        self.journal_path = journal_path or os.path.join(store.data_dir, "slim-state.json")
        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None
        self.fault_hook = None
        # Verification/demo hook: extra seconds to keep the write queue parked
        # inside catch-up (after suspend_writes) so queue timeout/rate behaviour
        # can be observed against a real maintenance stop.  LOGOPS_CATCHUP_HOLD_SECONDS
        # is the process-level knob; tests may set the attribute directly.
        try:
            self.catchup_hold_seconds = max(0.0, float(os.environ.get("LOGOPS_CATCHUP_HOLD_SECONDS", "0") or 0))
        except ValueError:
            self.catchup_hold_seconds = 0.0

        self._pause_requested = threading.Event()
        self._continue_ev = threading.Event()

        state = self._read_journal()
        if not state:
            state = {"phase": "idle", "run_id": None, "error": None}
        self._state: dict[str, Any] = state
        self._recover()

    # ------------------------------------------------------------- journal
    def _read_journal(self) -> dict[str, Any] | None:
        try:
            with open(self.journal_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if data.get("journal_version") != JOURNAL_VERSION:
                return None
            return data
        except FileNotFoundError:
            return None
        except (OSError, ValueError):
            return None

    def _write_journal(self, **changes: Any) -> None:
        with self._lock:
            self._state.update(changes)
            self._state["journal_version"] = JOURNAL_VERSION
            self._state["updated_at"] = time.time()
            tmp = self.journal_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(self._state, fh, indent=2, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self.journal_path)
            _fsync_dir(os.path.dirname(self.journal_path))

    # ------------------------------------------------------------ properties
    @property
    def next_path(self) -> str:
        return self.store.active_path + ".next"

    @property
    def phase(self) -> str:
        return self._state.get("phase", "idle")

    def busy(self) -> bool:
        with self._lock:
            return self._thread is not None and self._thread.is_alive()

    def status(self) -> dict[str, Any]:
        with self._lock:
            state = json.loads(json.dumps(self._state))
            busy = self._thread is not None and self._thread.is_alive()
        state["busy"] = busy
        state["phase"] = state.get("phase", "idle")
        state["paused"] = state["phase"] == "paused"
        state["next_file"] = file_usage(self.next_path)
        return state

    # --------------------------------------------------------------- restart
    def _recover(self) -> None:
        """Turn an interrupted journal into a clear, actionable state."""
        state = self._state
        phase = state.get("phase")
        pending = bool(state.get("pending_swap"))
        has_next = os.path.exists(self.next_path)
        state["finish_only"] = False

        if phase in (None, "idle", "done"):
            state["phase"] = "idle"
            state["resumable"] = False
            state["resume_hint"] = None
            self._write_journal(**state)
            return

        if pending and not has_next:
            # Crash between the rename and clearing the flag: the new DB is live.
            state["phase"] = "verify"
            state["finish_only"] = True
            state["pending_swap"] = False
            state["resumable"] = True
            state["resume_hint"] = "上次在换库瞬间中断；新库已生效，将只做校验收尾。"
        elif phase == "verify" and not pending and not has_next:
            # Swap finished and the flag was cleared, but verify did not run.
            state["phase"] = "verify"
            state["finish_only"] = True
            state["resumable"] = True
            state["resume_hint"] = "新库已生效，只差收尾校验。"
        elif has_next:
            state["phase"] = "interrupted"
            state["resumable"] = True
            state["resume_hint"] = "上次瘦身中断；新库文件已备好，可继续完成（不会丢数据）。"
            state["pending_swap"] = False
        else:
            state["phase"] = "interrupted"
            state["resumable"] = True
            state["pending_swap"] = False
            if phase == "failed":
                state["resume_hint"] = state.get("resume_hint") or "上次瘦身失败，可重试。"
            else:
                state["resume_hint"] = "上次瘦身中断且中间文件缺失；重试将从当前生效库重新开始。"
        self._write_journal(**state)

    # --------------------------------------------------------------- control
    def start(
        self,
        *,
        auto_vacuum: str = "INCREMENTAL",
        pause_before_swap: bool = False,
        resume: bool = True,
    ) -> dict[str, Any]:
        auto_vacuum = auto_vacuum.upper()
        if auto_vacuum not in AUTO_VACUUM_MAP:
            raise DbError(f"未知 auto_vacuum 选项: {auto_vacuum}")
        with self._lock:
            if self.busy():
                raise DbError("已有瘦身任务在运行")
            interrupted_finish = bool(self._state.get("finish_only")) and self.phase == "verify"
            can_resume = bool(self._state.get("resumable")) and os.path.exists(self.next_path)
            if interrupted_finish:
                mode = "finish"
            elif resume and can_resume:
                mode = "resume"
            else:
                # No usable build target (first run, retry after failure, or an
                # interrupted run whose .next vanished): start from the live DB.
                mode = "fresh"
                self._clear_next()
            self._pause_requested.clear()
            self._continue_ev.clear()
            if pause_before_swap:
                self._pause_requested.set()

            self._write_journal(
                phase=self.phase if mode == "resume" else ("verify" if mode == "finish" else "snapshot"),
                run_id=uuid.uuid4().hex if mode != "resume" else self._state.get("run_id"),
                error=None,
                started_at=time.time(),
                auto_vacuum=auto_vacuum,
                copied_rows=0,
                paused_ms=0,
                pause_seconds=0.0,
                pending_swap=False,
                result=None,
                resumable=True,
                mode=mode,
                resume_hint=(
                    "瘦身进行中（快照阶段，读写不受影响）。"
                    if mode == "fresh"
                    else "正在收尾校验换库结果。"
                    if mode == "finish"
                    else "正在继续上次未完成的瘦身。"
                ),
            )
            if mode == "fresh":
                self._write_journal(snapshot_count=0, snapshot_max_id=0, snapshot_taken_at=None)
            self._thread = threading.Thread(
                target=self._run, kwargs={"mode": mode, "auto_vacuum": auto_vacuum}, name="logops-slim", daemon=True
            )
            self._thread.start()
        return self.status()

    def pause(self) -> dict[str, Any]:
        with self._lock:
            if not self.busy():
                raise DbError("当前没有运行中的瘦身任务")
            if self.phase not in ("snapshot", "ready", "paused"):
                raise DbError(f"{self.phase} 阶段无法暂停；只有换库前的快照/就绪阶段可以")
            self._pause_requested.set()
            self._continue_ev.clear()
        return self.status()

    def continue_(self) -> dict[str, Any]:
        with self._lock:
            self._pause_requested.clear()
            self._continue_ev.set()
        return self.status()

    def _clear_next(self) -> None:
        for suffix in ("", "-wal", "-shm", "-journal"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(self.next_path + suffix)

    # ------------------------------------------------------------------ run
    def _run(self, *, mode: str, auto_vacuum: str) -> None:
        try:
            self._run_inner(mode=mode, auto_vacuum=auto_vacuum)
        except BaseException as exc:  # noqa: BLE001 - recorded for the operator
            with contextlib.suppress(Exception):
                # Always let the app resume serving writes (and reopen the writer
                # if a failed cutover had closed it).
                self.store.release_after_failed_maintenance()
            if isinstance(exc, _SimulatedCrash):
                raise  # leave the journal exactly at the reached phase
            self._write_journal(
                phase="failed",
                error=f"{type(exc).__name__}: {exc}",
                finished_at=time.time(),
                pending_swap=False,
                resumable=True,
                resume_hint="瘦身失败；原库仍然生效，可重试。",
            )

    def _run_inner(self, *, mode: str, auto_vacuum: str) -> None:
        if mode == "finish":
            self._verify()
            return
        if mode == "fresh" or not os.path.exists(self.next_path):
            self._snapshot(auto_vacuum=auto_vacuum)
        self._fault("after_snapshot")
        self._checkpoint()
        self._fault("before_swap")
        self._catch_up()
        self._swap()
        self._fault("after_swap")
        self._verify()

    def _fault(self, point: str) -> None:
        if self.fault_hook is not None:
            self.fault_hook(point)

    # ------------------------------------------------------------ phase: snapshot
    def _snapshot(self, *, auto_vacuum: str) -> None:
        marks = self.store.snapshot_marks()
        self._write_journal(
            phase="snapshot",
            snapshot_count=marks["count"],
            snapshot_max_id=marks["max_id"],
            snapshot_taken_at=time.time(),
            auto_vacuum=auto_vacuum,
            resume_hint="瘦身快照进行中（读写不受影响）。",
        )
        self._clear_next()
        t0 = time.monotonic()
        # VACUUM INTO writes fresh pages, so the old file's free pages simply do
        # not exist in the copy.
        with contextlib.closing(connect(self.store.active_path, readonly=True)) as src:
            src.execute("VACUUM INTO ?", (self.next_path,))
        elapsed = time.monotonic() - t0
        self._configure_next(auto_vacuum=auto_vacuum)
        size = file_usage(self.next_path)
        self._write_journal(
            phase="ready",
            snapshot_seconds=round(elapsed, 3),
            next_bytes_after_snapshot=size["main"],
            resume_hint="新库已备好；可暂停等待，或继续完成换库。",
        )

    def _configure_next(self, *, auto_vacuum: str) -> None:
        conn = sqlite3.connect(self.next_path, isolation_level=None)
        try:
            conn.execute("PRAGMA busy_timeout=15000")
            current = int(conn.execute("PRAGMA auto_vacuum").fetchone()[0])
            want = AUTO_VACUUM_MAP[auto_vacuum]
            if current != want:
                conn.execute(f"PRAGMA auto_vacuum={want}")
                conn.execute("VACUUM")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
        finally:
            conn.close()

    # ------------------------------------------------------ phase: pre-swap hold
    def _checkpoint(self) -> None:
        """Pre-swap hold.  Reads and appends keep flowing to the live DB."""
        if not self._pause_requested.is_set():
            return
        self._write_journal(
            phase="paused",
            pause_started_at=time.time(),
            resume_hint="瘦身已在新库就绪处暂停；查询与追加不受影响，可随时继续。",
        )
        t0 = time.monotonic()
        while True:
            if self._continue_ev.wait(timeout=0.2):
                break
        paused = time.monotonic() - t0
        self._write_journal(
            phase="ready",
            pause_seconds=round(float(self._state.get("pause_seconds") or 0) + paused, 3),
            pause_started_at=None,
            resume_hint="继续中，准备短暂暂停写入并补齐增量。",
        )

    # ------------------------------------------------------------ phase: catch-up
    def _catch_up(self) -> None:
        self._write_journal(phase="catchup", resume_hint="正在暂停写入并补齐快照之后的增量。")
        t0 = time.monotonic()
        # Appends already queued are committed first; new appends wait in the
        # batch queue behind the pause barrier and are released by _swap()'s
        # finally block.
        self.store.suspend_writes(timeout=30.0)
        if self.catchup_hold_seconds > 0:
            # Deliberate hold for queue behaviour verification; the writer stays
            # parked and the queue's timeout reaper keeps running.
            time.sleep(self.catchup_hold_seconds)
        with contextlib.closing(connect(self.store.active_path, readonly=True)) as src, contextlib.closing(
            connect(self.next_path)
        ) as dst:
            mark = int(self._state.get("snapshot_max_id") or 0)
            total = 0
            while True:
                dst.execute("BEGIN IMMEDIATE")
                try:
                    rows = src.execute(
                        "SELECT id, request_id, ts, level, source, message, meta FROM logs "
                        "WHERE id > ? ORDER BY id LIMIT 500",
                        (mark,),
                    ).fetchall()
                    for row in rows:
                        dst.execute(
                            "INSERT OR IGNORE INTO logs(id, request_id, ts, level, source, message, meta) "
                            "VALUES(?,?,?,?,?,?,?)",
                            tuple(row),
                        )
                        mark = max(mark, int(row["id"]))
                    dst.execute("COMMIT")
                except BaseException:
                    with contextlib.suppress(sqlite3.Error):
                        dst.execute("ROLLBACK")
                    raise
                total += len(rows)
                if len(rows) < 500:
                    break
            # Keep AUTOINCREMENT monotonic across the swap.  sqlite_sequence has
            # no UNIQUE constraint, so update-then-insert.
            seq = src.execute("SELECT name, seq FROM sqlite_sequence").fetchall()
            dst.execute("BEGIN IMMEDIATE")
            try:
                for row in seq:
                    cur = dst.execute(
                        "UPDATE sqlite_sequence SET seq=max(seq, ?) WHERE name=?", (row["seq"], row["name"])
                    )
                    if cur.rowcount == 0:
                        dst.execute("INSERT INTO sqlite_sequence(name, seq) VALUES(?, ?)", (row["name"], row["seq"]))
                dst.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    dst.execute("ROLLBACK")
                raise
            dst.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        elapsed_ms = int((time.monotonic() - t0) * 1000)
        self._write_journal(
            phase="swap",
            copied_rows=total,
            paused_ms=elapsed_ms,
            resume_hint="增量已补齐，准备原子换库。",
        )

    # -------------------------------------------------------------- phase: swap
    def _swap(self) -> None:
        with contextlib.closing(connect(self.next_path)) as chk:
            if chk.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise DbError("新库 quick_check 未通过，放弃换库")
            expected = int(chk.execute("SELECT count(*) FROM logs").fetchone()[0])
        with contextlib.closing(connect(self.store.active_path, readonly=True)) as live:
            live_count = int(live.execute("SELECT count(*) FROM logs").fetchone()[0])
        if live_count != expected:
            raise DbError(f"新旧库行数不一致: live={live_count} next={expected}")

        # The rename is the commit point.  Record intent first.
        self._write_journal(
            phase="swap",
            pending_swap=True,
            expected_rows=expected,
            resume_hint="正在原子换库。",
        )
        t0 = time.monotonic()
        # Drain in-flight readers and keep new ones out for the few milliseconds
        # the rename takes.  Without this, a reader could open the old main file
        # in the window after its WAL is removed but before the rename, and miss
        # committed rows.
        self.store.begin_maintenance_exclusive()
        try:
            info = self.store.install_active(self.next_path)
        finally:
            self.store.end_maintenance_exclusive()
            self.store.resume_writes()
        # Housekeeping after the cutover: fold the fresh writer's frames so the
        # reported footprint is not dominated by the old WAL.  Runs on the
        # (previously parked) writer thread, so it must happen after
        # resume_writes(); PASSIVE never blocks readers.
        with contextlib.suppress(Exception):
            self.store.checkpoint_wal(timeout=10.0)
        info["after"] = file_usage(self.store.active_path)
        info["freed_bytes"] = max(0, info["before"]["total"] - info["after"]["total"])
        # If the process dies between the rename above and this journal write,
        # ``pending_swap`` stays true and ``.next`` is gone: the new DB is live.
        self._fault("after_rename")
        self._write_journal(
            phase="verify",
            pending_swap=False,
            swap_seconds=round(time.monotonic() - t0, 3),
            freed_bytes=info["freed_bytes"],
            before_bytes=info["before"],
            after_bytes=info["after"],
            resume_hint="库已切换，正在校验。",
        )

    # ------------------------------------------------------------ phase: verify
    def _verify(self) -> None:
        expected = int(self._state.get("expected_rows") or 0)
        with contextlib.closing(connect(self.store.active_path, readonly=True)) as conn:
            got = int(conn.execute("SELECT count(*) FROM logs").fetchone()[0])
            integ = conn.execute("PRAGMA quick_check").fetchone()[0]
            free = int(conn.execute("PRAGMA freelist_count").fetchone()[0])
            pages = int(conn.execute("PRAGMA page_count").fetchone()[0])
        if integ != "ok":
            raise DbError(f"换库后 quick_check 失败: {integ}")
        if got < expected:
            raise DbError(f"换库后存在缺失行: expected>={expected}, got={got}")
        self._write_journal(
            phase="done",
            verified_rows=got,
            verified_freelist=free,
            verified_page_count=pages,
            finished_at=time.time(),
            error=None,
            pending_swap=False,
            resumable=False,
            resume_hint=None,
            result={
                "freed_bytes": int(self._state.get("freed_bytes") or 0),
                "after_bytes": self._state.get("after_bytes"),
                "rows": got,
                "mode": self._state.get("mode"),
                "paused_ms": int(self._state.get("paused_ms") or 0),
            },
        )


def _fsync_dir(path: str) -> None:
    with contextlib.suppress(OSError):
        fd = os.open(path, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
