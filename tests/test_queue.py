"""Tests for the shared write batch queue.

Covers the promises from the queue spec:

* total pending-entry cap + configurable ERROR reservation lane, with
  mixed-level batches treated as ordinary and only one emergency ERROR batch
  guaranteed the reserved lane;
* pre-write queue-timeout / rate-limit returns reject the WHOLE batch, release
  slots immediately, and the returned batch is never executed after resume;
* FIFO write order, whole-batch commit, request_id deduplication;
* post-start acknowledgement timeout is reported as outcome-unknown while the
  batch still commits and a same-request_id resend deduplicates;
* a full queue does not prevent the slim controller from parking writes,
  swapping the database and resuming appends.

Run:  python3 -m unittest tests.test_queue -v
"""
from __future__ import annotations

import os
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from logops.db import LogRecord, LogStore  # noqa: E402
from logops.queue import (  # noqa: E402
    REASON_QUEUE_TIMEOUT,
    REASON_RATE_LIMITED,
    BatchReturned,
    BatchQueue,
    QueueConfig,
    QueueFull,
    TokenBucket,
    WriteOutcomeUnknown,
)
from logops.slim import SlimController  # noqa: E402

try:  # Flask is a runtime dependency (installed in the image / via pyproject).
    from logops.web import create_app  # noqa: E402
except ImportError:  # pragma: no cover - allows core queue tests without Flask
    create_app = None


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def wait_slim_idle(ctl: SlimController, timeout: float = 40.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not ctl.busy():
            return ctl.status()
        time.sleep(0.01)
    raise AssertionError("slim job did not finish in time")


def make_free_pages(store: LogStore, keep: int) -> None:
    import sqlite3

    conn = sqlite3.connect(store.active_path)
    try:
        conn.execute(
            "DELETE FROM logs WHERE id <= (SELECT max(id) FROM logs) - ?", (keep,)
        )
        conn.commit()
    finally:
        conn.close()


def rec(rid: str, level: str = "INFO", message: str | None = None) -> LogRecord:
    return LogRecord(rid, level, message or f"message {rid}")


class AdmissionPolicyTest(unittest.TestCase):
    """Capacity / ERROR reservation policy with the worker stopped."""

    def setUp(self) -> None:
        self.cfg = QueueConfig(max_pending=10, error_reserved=3, queue_timeout=30, write_timeout=20)
        self.q = BatchQueue(write=lambda records: [], config=self.cfg)

    def test_normal_batches_fill_general_lane_then_reject(self) -> None:
        for i in range(7):  # M - R = 7 ordinary slots
            batch = self.q.admit([rec(f"n-{i}")])
            self.assertEqual(batch.state, "queued")
        with self.assertRaises(QueueFull) as caught:
            self.q.admit([rec("n-over")])
        self.assertEqual(caught.exception.reason, "queue_full")
        stats = self.q.stats()
        self.assertEqual(stats["pending_entries"], 7)
        self.assertEqual(stats["pending_batches"], 7)
        self.assertEqual(stats["counts"]["queue_full"], 1)
        # The refused batch occupied nothing.
        self.assertEqual(stats["counts"]["admitted"], 7)

    def test_error_reservation_admits_when_general_lane_full(self) -> None:
        for i in range(7):
            self.q.admit([rec(f"n-{i}")])
        error_batch = self.q.admit([rec("e-0", "ERROR"), rec("e-1", "ERROR"), rec("e-2", "ERROR")])
        self.assertTrue(error_batch.all_error)
        stats = self.q.stats()
        self.assertEqual(stats["pending_entries"], 10)  # 7 ordinary + 3 reserved
        self.assertEqual(stats["error_pending_batches"], 1)
        self.assertEqual(stats["error_pending_entries"], 3)

    def test_second_error_batch_is_treated_as_normal(self) -> None:
        for i in range(7):
            self.q.admit([rec(f"n-{i}")])
        self.q.admit([rec("e-0", "ERROR"), rec("e-1", "ERROR"), rec("e-2", "ERROR")])
        with self.assertRaises(QueueFull):
            self.q.admit([rec("e-extra", "ERROR")])

    def test_mixed_level_batch_is_normal(self) -> None:
        for i in range(7):
            self.q.admit([rec(f"n-{i}")])
        with self.assertRaises(QueueFull):
            self.q.admit([rec("mix-1", "INFO"), rec("mix-2", "ERROR")])

    def test_error_batch_larger_than_reservation_is_normal(self) -> None:
        q = BatchQueue(
            write=lambda records: [],
            config=QueueConfig(max_pending=10, error_reserved=2),
        )
        for i in range(8):  # ordinary lane = 8
            q.admit([rec(f"n-{i}")])
        with self.assertRaises(QueueFull):
            q.admit([rec("big-e-0", "ERROR"), rec("big-e-1", "ERROR"), rec("big-e-2", "ERROR")])

    def test_reservation_zero_disables_lane(self) -> None:
        q = BatchQueue(write=lambda records: [], config=QueueConfig(max_pending=5, error_reserved=0))
        for i in range(5):
            q.admit([rec(f"n-{i}")])
        with self.assertRaises(QueueFull):
            q.admit([rec("e-only", "ERROR")])

    def test_config_validation(self) -> None:
        with self.assertRaises(ValueError):
            QueueConfig(max_pending=0).validate()
        with self.assertRaises(ValueError):
            QueueConfig(max_pending=5, error_reserved=9).validate()
        with self.assertRaises(ValueError):
            QueueConfig(queue_timeout=0).validate()
        with self.assertRaises(ValueError):
            QueueConfig(rate_per_sec=-1).validate()


class QueueLifecycleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(
            self.tmp.name,
            queue_config=QueueConfig(max_pending=100, error_reserved=10, queue_timeout=0.4, write_timeout=2.0),
        )
        self.store.start()

    def tearDown(self) -> None:
        self.store.stop()
        self.tmp.cleanup()

    def test_queue_timeout_returns_batch_and_it_never_executes(self) -> None:
        self.store.suspend_writes(timeout=10)
        try:
            with self.assertRaises(BatchReturned) as caught:
                self.store.append([rec("qt-1", "ERROR", "will time out in queue")], source="form")
            self.assertEqual(caught.exception.reason, REASON_QUEUE_TIMEOUT)

            stats = self.store.queue.stats()
            self.assertEqual(stats["pending_entries"], 0)  # slots released immediately
            self.assertEqual(stats["counts"]["returned_timeout"], 1)
            self.assertEqual(self.store.query(request_id="qt-1"), [])
        finally:
            self.store.resume_writes()

        # The stale job is skipped by the worker after the barrier opens.
        self.assertTrue(wait_until(lambda: self.store.queue.stats()["counts"]["returned_timeout"] == 1))
        time.sleep(0.3)
        self.assertEqual(self.store.query(request_id="qt-1"), [])

        # A retry with the same request_id after recovery writes normally.
        out = self.store.append([rec("qt-1", "ERROR", "retried after recovery")])
        self.assertFalse(out[0].duplicate)
        rows = self.store.query(request_id="qt-1")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["message"], "retried after recovery")

    def test_rate_limited_batch_returned_and_never_executed(self) -> None:
        class DenyAll(TokenBucket):
            def try_acquire(self, now=None) -> bool:  # type: ignore[override]
                return False

        self.store.queue._limiter = DenyAll(0, 1)
        with self.assertRaises(BatchReturned) as caught:
            self.store.append([rec("rl-1", "INFO", "rate gate denies")])
        self.assertEqual(caught.exception.reason, REASON_RATE_LIMITED)
        self.assertEqual(self.store.query(request_id="rl-1"), [])
        self.assertEqual(self.store.queue.stats()["counts"]["returned_rate"], 1)
        self.assertEqual(self.store.queue.stats()["pending_entries"], 0)

        # Clear the gate and retry the same request_id -> committed.
        self.store.queue._limiter = TokenBucket(0, 1)
        out = self.store.append([rec("rl-1", "INFO", "rate gate open")])
        self.assertFalse(out[0].duplicate)
        self.assertEqual(len(self.store.query(request_id="rl-1")), 1)

    def test_fifo_order_matches_admission_order(self) -> None:
        self.store.suspend_writes(timeout=10)
        try:
            batches = [self.store.queue.admit([rec(f"fifo-{i}", "INFO")]) for i in range(6)]
        finally:
            self.store.resume_writes()
        for batch in batches:
            self.assertTrue(batch.event.wait(10), "batch did not finish")
            self.assertIsNone(batch.exc, batch.exc)
        ids = [self.store.query(request_id=f"fifo-{i}")[0]["id"] for i in range(6)]
        self.assertEqual(ids, sorted(ids))
        self.assertEqual(len(set(ids)), 6)

    def test_batch_commit_is_whole_and_request_id_dedup(self) -> None:
        records = [rec("batch-d-1", "INFO", "a"), rec("batch-d-2", "ERROR", "b"), rec("batch-d-3", "WARN", "c")]
        first = self.store.append(records)
        self.assertEqual(len(first), 3)
        self.assertEqual(sum(1 for r in first if r.duplicate), 0)
        # Resend the whole batch: every request_id deduplicates to the same row.
        second = self.store.append(records)
        self.assertEqual(len(second), 3)
        self.assertTrue(all(r.duplicate for r in second))
        self.assertEqual([r.id for r in second], [r.id for r in first])
        self.assertEqual(self.store.count(), 3)

    def test_write_start_timeout_is_unknown_then_commits_and_dedups(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        slow_store = LogStore(
            tmp.name,
            queue_config=QueueConfig(
                max_pending=100,
                error_reserved=10,
                queue_timeout=30,
                write_timeout=0.3,
                write_delay_ms=700,
            ),
        )
        slow_store.start()
        try:
            started = time.monotonic()
            with self.assertRaises(WriteOutcomeUnknown):
                slow_store.append([rec("unk-1", "ERROR", "slow commit")])
            self.assertLess(time.monotonic() - started, 2.5)

            # The worker still completes the delayed commit.
            self.assertTrue(
                wait_until(lambda: bool(slow_store.query(request_id="unk-1")), timeout=10),
                "delayed batch never committed",
            )
            rows = slow_store.query(request_id="unk-1")
            self.assertEqual(len(rows), 1)

            # Same request_id resend is deduplicated.  Turn the delay hook off
            # first so the resend gets a normal acknowledgement.
            slow_store.queue.update_config(write_delay_ms=0)
            out = slow_store.append([rec("unk-1", "ERROR", "slow commit")])
            self.assertTrue(out[0].duplicate)
            self.assertEqual(slow_store.count(), 1)
            self.assertEqual(slow_store.queue.stats()["counts"]["write_unknown"], 1)
        finally:
            slow_store.stop()
            tmp.cleanup()


class SlimFullQueueIntegrationTest(unittest.TestCase):
    """The headline operational requirement: a full queue never blocks slim."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        # Seed with a generous policy first (the seed is a 300-record batch),
        # then shrink to the tiny demo-style caps under test.
        self.store = LogStore(
            self.tmp.name,
            queue_config=QueueConfig(max_pending=100_000, error_reserved=1_000, queue_timeout=60, write_timeout=10),
        )
        self.store.start()
        self.store.append([LogRecord(f"seed-{i}", "INFO", "y" * 200) for i in range(300)])
        make_free_pages(self.store, keep=120)
        self.ctl = SlimController(self.store)
        # Hold the real catch-up write-pause window open long enough to fill
        # the queue deterministically (same hook the demo script uses).
        self.ctl.catchup_hold_seconds = 2.0
        self.store.queue.update_config(max_pending=6, error_reserved=2, queue_timeout=60, write_timeout=10)

    def tearDown(self) -> None:
        self.store.stop()
        self.tmp.cleanup()

    def test_full_queue_still_stops_swaps_and_resumes(self) -> None:
        self.ctl.start()
        self.assertTrue(wait_until(lambda: self.store.queue.paused, timeout=20), "queue never paused")

        with ThreadPoolExecutor(max_workers=8) as pool:
            blocked = [pool.submit(self.store.append, [rec(f"qf-n{i}")], source="api") for i in range(4)]
            self.assertTrue(wait_until(lambda: self.store.queue.stats()["pending_entries"] == 4))

            # General lane (M - R = 4) is full: a fifth ordinary batch is refused.
            with self.assertRaises(QueueFull):
                self.store.append([rec("qf-over")])

            # The reserved all-ERROR batch of exactly R=2 still gets in.
            error_future = pool.submit(
                self.store.append,
                [rec("qf-e0", "ERROR"), rec("qf-e1", "ERROR")],
                source="form",
            )
            self.assertTrue(wait_until(lambda: self.store.queue.stats()["error_pending_batches"] == 1))

            # A second all-ERROR batch now competes in the ordinary lane.
            with self.assertRaises(QueueFull):
                self.store.append([rec("qf-e2", "ERROR")])

            status = wait_slim_idle(self.ctl, timeout=40)
            for future in blocked:
                results = future.result(timeout=10)
                self.assertEqual(len(results), 1)
            error_results = error_future.result(timeout=10)
            self.assertEqual(len(error_results), 2)

        self.assertEqual(status["phase"], "done", status)
        for rid in [f"qf-n{i}" for i in range(4)] + ["qf-e0", "qf-e1"]:
            rows = self.store.query(request_id=rid)
            self.assertEqual(len(rows), 1, f"{rid} missing")
        # Refused (never-admitted) batches are absent.
        self.assertEqual(self.store.query(request_id="qf-over"), [])
        self.assertEqual(self.store.query(request_id="qf-e2"), [])
        # Everything left in the queue drained in FIFO order.
        self.assertEqual(self.store.queue.stats()["pending_entries"], 0)
        # The slim actually rebuilt the database and reclaimed free pages.
        self.assertEqual(self.store.stats()["freelist_count"], 0)
        self.assertFalse(os.path.exists(self.store.active_path + ".next"))


class WebQueueTest(unittest.TestCase):
    def setUp(self) -> None:
        if create_app is None:
            self.skipTest("Flask 未安装，跳过 Web 层测试")
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(
            self.tmp.name,
            queue_config=QueueConfig(max_pending=50, error_reserved=5, queue_timeout=5, write_timeout=3),
        )
        self.store.start()
        self.app = create_app(store=self.store)
        self.client = self.app.test_client()

    def tearDown(self) -> None:
        self.store.stop()
        self.tmp.cleanup()

    def test_queue_api_and_ops_page_render(self) -> None:
        resp = self.client.get("/api/queue")
        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()
        self.assertEqual(data["max_pending"], 50)
        self.assertEqual(data["error_reserved"], 5)
        self.assertIn("recent_returns", data)

        resp = self.client.get("/api/stats")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("queue", resp.get_json()["stats"])

        page = self.client.get("/")
        self.assertEqual(page.status_code, 200)
        self.assertIn("写入队列".encode("utf-8"), page.data)
        self.assertIn(b"q-returns-body", page.data)

    def test_api_append_contract(self) -> None:
        resp = self.client.post("/api/logs", json={"records": [{"request_id": "w1", "level": "ERROR", "message": "x"}]})
        self.assertEqual(resp.status_code, 200, resp.data)
        self.assertEqual(resp.get_json()["written"], 1)
        self.assertTrue(resp.get_json()["committed"])

        resp = self.client.post("/api/logs", json={"records": []})
        self.assertEqual(resp.status_code, 400)

        resp = self.client.post("/api/logs", json={"records": [{"request_id": "w2", "level": "BOGUS"}]})
        self.assertEqual(resp.status_code, 400)

    def test_runtime_config_update_and_validation(self) -> None:
        resp = self.client.post("/api/queue/config", json={"max_pending": 3, "error_reserved": 1})
        self.assertEqual(resp.status_code, 200, resp.data)
        self.assertEqual(resp.get_json()["max_pending"], 3)

        resp = self.client.post("/api/queue/config", json={"error_reserved": 99})
        self.assertEqual(resp.status_code, 400)

        resp = self.client.post("/queue/config", data={"queue_timeout": "2.5", "rate_per_sec": "0.5"})
        self.assertEqual(resp.status_code, 302)
        self.assertAlmostEqual(self.store.queue.config.queue_timeout, 2.5)
        self.assertAlmostEqual(self.store.queue.config.rate_per_sec, 0.5)

    def test_api_queue_full_and_form_failure_page(self) -> None:
        self.store.queue.pause(timeout=10)
        try:
            for i in range(45):  # ordinary lane = 50 - 5
                self.store.queue.admit([rec(f"fill-{i}")])

            resp = self.client.post(
                "/api/logs", json={"records": [{"request_id": "full-1", "level": "INFO", "message": "x"}]}
            )
            self.assertEqual(resp.status_code, 503)
            body = resp.get_json()
            self.assertEqual(body["reason"], "queue_full")
            self.assertTrue(body["retryable"])

            form = self.client.post(
                "/logs", data={"request_id": "form-full", "level": "INFO", "message": "form m"}
            )
            self.assertEqual(form.status_code, 503)
            self.assertIn("队列已满".encode("utf-8"), form.data)
            self.assertIn(b"form-full", form.data)  # prefilled retry form
        finally:
            self.store.queue.resume()

        self.assertTrue(wait_until(lambda: self.store.queue.stats()["pending_entries"] == 0, timeout=15))
        self.assertEqual(self.store.query(request_id="full-1"), [])
        self.assertEqual(self.store.query(request_id="form-full"), [])

    def test_form_queue_timeout_page_shows_reason_and_retry(self) -> None:
        self.store.queue.update_config(queue_timeout=0.3)
        self.store.queue.pause(timeout=10)
        try:
            form = self.client.post(
                "/logs", data={"request_id": "form-to", "level": "ERROR", "message": "slow"}
            )
            self.assertEqual(form.status_code, 503)
            self.assertIn("排队超时".encode("utf-8"), form.data)
            self.assertIn(b"form-to", form.data)
            self.assertIn("重新提交".encode("utf-8"), form.data)
        finally:
            self.store.queue.resume()
        time.sleep(0.3)
        self.assertEqual(self.store.query(request_id="form-to"), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
