"""Concurrency + crash-recovery self tests.

Run:  python3 -m unittest discover -s tests -v

These tests exercise the real store/controller against temporary data
directories (no Flask server needed).  They are written around the promise that
matters operationally:

* every HTTP-confirmed append survives a swap or an interrupted swap exactly
  once, and
* a swap never changes the set of (request_id, message) pairs that were
  committed.
"""
from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from logops.db import DbError, LogRecord, LogStore, file_usage  # noqa: E402
from logops.slim import SlimController, _SimulatedCrash  # noqa: E402


def wait_idle(ctl: SlimController, timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = ctl.status()
        if not status["busy"]:
            return status
        time.sleep(0.01)
    raise AssertionError("slim job did not finish in time")


def make_free_pages(store: LogStore, keep: int) -> None:
    """Delete oldest rows directly to create freelist pages (the incident)."""
    conn = sqlite3.connect(store.active_path)
    try:
        conn.execute("DELETE FROM logs WHERE id <= (SELECT max(id) FROM logs) - ?", (keep,))
        conn.commit()
    finally:
        conn.close()


class StoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(self.tmp.name)
        self.store.start()

    def tearDown(self) -> None:
        self.store.stop()
        self.tmp.cleanup()

    def test_append_is_idempotent(self) -> None:
        first = self.store.append([LogRecord("r-1", "INFO", "one")])
        second = self.store.append([LogRecord("r-1", "INFO", "one")])
        self.assertFalse(first[0].duplicate)
        self.assertTrue(second[0].duplicate)
        self.assertEqual(first[0].id, second[0].id)
        self.assertEqual(self.store.count(), 1)

    def test_batch_with_one_duplicate_keeps_the_rest(self) -> None:
        self.store.append([LogRecord("a", "INFO", "A")])
        out = self.store.append([LogRecord("a", "INFO", "A"), LogRecord("b", "INFO", "B")])
        self.assertEqual([r.duplicate for r in out], [True, False])
        self.assertEqual(self.store.count(), 2)

    def test_stats_reports_all_files(self) -> None:
        self.store.append([LogRecord("s-1", "INFO", "x" * 2000)])
        stats = self.store.stats()
        self.assertGreater(stats["files"]["main"], 0)
        self.assertGreaterEqual(stats["files"]["wal"], 0)
        self.assertIn("shm", stats["files"])
        self.assertEqual(stats["journal_mode"], "wal")

    def test_checkpoint_shrinks_wal(self) -> None:
        self.store.append([LogRecord(f"cp-{i}", "INFO", "w" * 2000) for i in range(400)])
        before = self.store.stats()["files"]["wal"]
        self.assertGreater(before, 0)
        self.store.checkpoint_wal()
        after = self.store.stats()["files"]["wal"]
        self.assertLess(after, before)
        self.assertEqual(self.store.count(), 400)


class SlimTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(self.tmp.name)
        self.store.start()
        self.store.append([LogRecord(f"seed-{i}", "INFO", "y" * 300) for i in range(1500)])
        make_free_pages(self.store, keep=300)
        self.before = self.store.stats()
        self.ctl = SlimController(self.store)

    def tearDown(self) -> None:
        self.store.stop()
        self.tmp.cleanup()

    def test_shrinks_file_and_reclaims_free_pages(self) -> None:
        self.assertGreater(self.before["freelist_count"], 0)
        self.ctl.start()
        status = wait_idle(self.ctl)
        self.assertEqual(status["phase"], "done", status)
        after = self.store.stats()
        self.assertEqual(after["count"], 300)
        self.assertEqual(after["freelist_count"], 0)
        # The live payload is tiny, so the rebuilt file must be far smaller than
        # the pre-slim main file plus its free pages (page_count * page_size).
        logical_before = self.before["page_count"] * self.before["page_size"]
        self.assertLess(after["files"]["main"], logical_before)
        self.assertLess(after["freelist_count"] * after["page_size"], 0.05 * after["files"]["main"] + 1)
        self.assertEqual(after["auto_vacuum"], 2)  # INCREMENTAL
        self.assertEqual(after["journal_mode"], "wal")

    def test_queries_and_appends_work_while_paused(self) -> None:
        self.ctl.start(pause_before_swap=True)
        deadline = time.monotonic() + 20
        while self.ctl.status()["phase"] != "paused":
            self.assertLess(time.monotonic(), deadline, "never reached paused")
            time.sleep(0.01)
        # Neither query nor append may be blocked by the pause.
        self.assertEqual(len(self.store.query(limit=5)), 5)
        self.store.append([LogRecord("during-pause", "WARN", "written while paused")])
        self.ctl.continue_()
        status = wait_idle(self.ctl)
        self.assertEqual(status["phase"], "done", status)
        rows = self.store.query(request_id="during-pause")
        self.assertEqual(len(rows), 1)

    def test_ids_and_sequence_survive_swap(self) -> None:
        self.store.append([LogRecord("pre-swap", "INFO", "id continuity")])
        max_before = self.store.stats()["max_id"]
        self.ctl.start()
        self.assertEqual(wait_idle(self.ctl)["phase"], "done")
        nxt = self.store.append([LogRecord("post-swap", "INFO", "after")])
        self.assertGreater(nxt[0].id, max_before)
        self.assertEqual(self.store.stats()["max_id"], nxt[0].id)


class CrashRecoveryTest(unittest.TestCase):
    """Simulate a hard stop mid-slim and restart from a fresh process view."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self._boot()

    def _boot(self) -> None:
        self.store = LogStore(self.tmp.name)
        self.store.start()

    def tearDown(self) -> None:
        self.store.stop()
        self.tmp.cleanup()

    def _seed(self, n: int = 1200) -> None:
        self.store.append([LogRecord(f"c-{i}", "INFO", "z" * 300) for i in range(n)])
        make_free_pages(self.store, keep=200)

    def _restart(self) -> SlimController:
        self.store.stop()
        self._boot()
        return SlimController(self.store)

    def _crash_at(self, point: str) -> None:
        def hook(actual: str) -> None:
            if actual == point:
                raise _SimulatedCrash(point)

        self.ctl = SlimController(self.store)
        self.ctl.fault_hook = hook
        self.ctl.start()
        deadline = time.monotonic() + 20
        while self.ctl.busy():
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.01)

    def test_crash_after_snapshot_then_resume(self) -> None:
        self._seed()
        expected = self.store.count()
        self._crash_at("after_snapshot")
        self.assertTrue(os.path.exists(self.store.active_path + ".next"))
        # Writes continue normally against the old DB while interrupted.
        self.store.append([LogRecord("after-crash", "INFO", "still writable")])

        ctl = self._restart()
        status = ctl.status()
        self.assertEqual(status["phase"], "interrupted")
        self.assertTrue(status["resumable"])
        ctl.start()
        status = wait_idle(ctl)
        self.assertEqual(status["phase"], "done", status)
        self.assertEqual(self.store.count(), expected + 1)
        self.assertTrue(self.store.query(request_id="after-crash"))
        self.assertFalse(os.path.exists(self.store.active_path + ".next"))

    def test_crash_before_swap_resumes_writer_and_run(self) -> None:
        self._seed()
        self._crash_at("before_swap")
        # The writer must be released even though the run died.
        self.store.append([LogRecord("after-before-swap", "INFO", "not lost")])
        ctl = self._restart()
        self.assertEqual(ctl.status()["phase"], "interrupted")
        ctl.start()
        status = wait_idle(ctl)
        self.assertEqual(status["phase"], "done", status)
        self.assertTrue(self.store.query(request_id="after-before-swap"))

    def test_crash_after_swap_only_verifies(self) -> None:
        self._seed()
        expected = self.store.count()
        self._crash_at("after_swap")
        ctl = self._restart()
        status = ctl.status()
        self.assertEqual(status["phase"], "verify")
        self.assertTrue(status["finish_only"])
        ctl.start()
        status = wait_idle(ctl)
        self.assertEqual(status["phase"], "done", status)
        self.assertEqual(status.get("verified_rows"), expected)

    def test_crash_after_rename_before_flag_clear(self) -> None:
        """The narrowest window: rename done, journal still says ``swap``."""
        self._seed()

        def hook(point: str) -> None:
            if point == "after_rename":
                raise _SimulatedCrash(point)

        self.ctl = SlimController(self.store)
        self.ctl.fault_hook = hook
        self.ctl.start()
        while self.ctl.busy():
            time.sleep(0.01)
        self.assertFalse(os.path.exists(self.store.active_path + ".next"))

        ctl = self._restart()
        status = ctl.status()
        self.assertEqual(status["phase"], "verify")
        self.assertTrue(status["finish_only"])
        self.assertEqual(self.store.count(), 200)
        ctl.start()
        status = wait_idle(ctl)
        self.assertEqual(status["phase"], "done", status)
        self.assertEqual(status.get("verified_rows"), 200)

    def test_retry_after_failure_is_safe(self) -> None:
        self._seed()

        def boom(point: str) -> None:
            raise RuntimeError("injected failure")

        self.ctl = SlimController(self.store)
        self.ctl.fault_hook = boom
        self.ctl.start()
        status = wait_idle(self.ctl)
        self.assertEqual(status["phase"], "failed", status)
        self.assertTrue(status["resumable"])
        # Appends still work on the untouched live DB.
        self.store.append([LogRecord("after-fail", "INFO", "ok")])
        ctl = SlimController(self.store)
        ctl.start()
        status = wait_idle(ctl)
        self.assertEqual(status["phase"], "done", status)
        self.assertTrue(self.store.query(request_id="after-fail"))


class ConcurrencyTest(unittest.TestCase):
    """Many writers + readers while a slimming run swaps the database."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(self.tmp.name)
        self.store.start()
        self.store.append([LogRecord(f"pre-{i}", "INFO", "p" * 300) for i in range(1000)])
        make_free_pages(self.store, keep=200)

    def tearDown(self) -> None:
        self.store.stop()
        self.tmp.cleanup()

    def test_concurrent_appends_across_swap_lose_nothing(self) -> None:
        writers = 6
        per_writer = 120
        acked: dict[str, int] = {}
        lock = threading.Lock()
        errors: list[BaseException] = []
        stop_readers = threading.Event()
        reader_errors: list[BaseException] = []

        def writer(w: int) -> None:
            try:
                for i in range(per_writer):
                    rec = LogRecord(f"w{w}-{i}", "INFO", f"payload {w}/{i} " + "q" * 60)
                    while True:
                        try:
                            out = self.store.append([rec])
                            break
                        except TimeoutError:
                            # outcome unknown -> resend with same request_id
                            continue
                    with lock:
                        acked[rec.request_id] = out[0].id
                    if i % 17 == 0:
                        time.sleep(0.001)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        def reader() -> None:
            try:
                while not stop_readers.is_set():
                    self.store.query(limit=20)
                    self.store.stats()
                    time.sleep(0.002)
            except BaseException as exc:  # noqa: BLE001
                reader_errors.append(exc)

        reader_threads = [threading.Thread(target=reader) for _ in range(3)]
        for t in reader_threads:
            t.start()
        threads = [threading.Thread(target=writer, args=(w,)) for w in range(writers)]
        for t in threads:
            t.start()

        ctl = SlimController(self.store)
        ctl.start()
        for t in threads:
            t.join(timeout=90)
        status = wait_idle(ctl)
        stop_readers.set()
        for t in reader_threads:
            t.join(timeout=10)

        self.assertFalse(errors, errors)
        self.assertFalse(reader_errors, reader_errors)
        self.assertEqual(status["phase"], "done", status)

        # Every acknowledged row is present exactly once.
        for rid, expected_id in acked.items():
            rows = self.store.query(request_id=rid)
            self.assertEqual(len(rows), 1, f"{rid} missing or duplicated")
            self.assertEqual(rows[0]["id"], expected_id)
        self.assertEqual(self.store.count(), 200 + writers * per_writer)
        self.assertEqual(len(acked), writers * per_writer)


if __name__ == "__main__":
    unittest.main(verbosity=2)
