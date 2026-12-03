"""Admission-controlled FIFO batch queue with an ERROR reservation lane.

Why this module exists
---------------------
During a slimming / database swap the writer is briefly parked (the catch-up +
rename window).  The append form and ``POST /api/logs`` both submit *batches*
through :class:`BatchQueue`, so the same back-pressure rules apply to both:

* ``max_pending`` caps the total number of **log entries** waiting in queued
  batches (a batch of N records occupies N slots until it starts writing).
* ``error_reserved`` protects ``R`` entries of headroom for an all-ERROR
  batch.  Ordinary batches (including mixed-level batches) may only fill the
  general lane (``max_pending - error_reserved``).  Whenever no all-ERROR
  batch is already queued, one all-ERROR batch of at most ``error_reserved``
  entries is always admitted through the reserved lane -- even when the
  ordinary lane is completely full.  A second all-ERROR batch (or one larger
  than the reservation) is treated as ordinary.
* A batch that reaches the writer before its queue deadline but is refused
  by the rate gate, or one whose queue deadline passes before its write
  starts, is **returned whole** (``BatchReturned``).  Its slots are released
  immediately and the caller is told to retry.  The batch is marked terminal
  and the worker skips its job forever -- a returned batch is never executed,
  even after writes resume.
* Once the worker has started a batch (state ``writing``) the write itself is
  atomic in SQLite (``BEGIN IMMEDIATE`` ... ``COMMIT`` for the whole batch).
  If the caller's acknowledgement wait lapses after start, the outcome is
  reported as *unknown*: the batch may still commit, and the client retries
  with the same ``request_id`` where the UNIQUE constraint deduplicates.
* Batches are executed strictly in FIFO order by the single writer thread and
  a caller is only told success after the whole batch has committed.

The queue owns the writer thread itself; ``LogStore`` supplies the synchronous
write callback (which runs ``_insert_many`` on the store's writer connection)
and routes control jobs (WAL checkpoint) through the same worker so they never
race a commit.  Maintenance suspension is a FIFO barrier: all batches already
ahead of the barrier are committed first, then the worker parks and keeps
reaping timed-out batches while parked.
"""
from __future__ import annotations

import contextlib
import os
import queue as queue_mod
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Callable

if TYPE_CHECKING:  # avoid a circular import: db imports this module
    from .db import LogRecord, WriteResult


# Return / rejection reasons surfaced to callers and the ops page.
REASON_QUEUE_FULL = "queue_full"          # admission refused: capacity policy
REASON_QUEUE_TIMEOUT = "queue_timeout"    # waited too long before write start
REASON_RATE_LIMITED = "rate_limited"      # rate gate refused at write start
REASON_WRITE_ERROR = "write_error"        # the batch's transaction failed
REASON_WRITE_UNKNOWN = "write_unknown"    # ack timeout after write started

REASON_LABELS = {
    REASON_QUEUE_FULL: "队列已满",
    REASON_QUEUE_TIMEOUT: "排队超时",
    REASON_RATE_LIMITED: "触发限流",
    REASON_WRITE_ERROR: "整批写入失败",
    REASON_WRITE_UNKNOWN: "开写后确认超时（结果未知）",
}

_QUEUE_CONFIG_FIELDS = (
    "max_pending",
    "error_reserved",
    "queue_timeout",
    "write_timeout",
    "rate_per_sec",
    "rate_burst",
    "write_delay_ms",
)


class QueueError(RuntimeError):
    """Base class for queue admission / lifecycle errors."""


class QueueFull(QueueError):
    """Raised at admission time when no slot can be granted."""

    reason = REASON_QUEUE_FULL

    def __init__(self, message: str, *, reason: str = REASON_QUEUE_FULL) -> None:
        super().__init__(message)
        self.reason = reason


class BatchReturned(QueueError):
    """An admitted batch was returned before its write started.

    The occupied slots have already been released and the batch will never be
    written.  Callers should retry the same records (same request_ids).
    """

    def __init__(self, reason: str, message: str | None = None, *, batch_id: str | None = None) -> None:
        self.reason = reason
        self.batch_id = batch_id
        label = REASON_LABELS.get(reason, reason)
        super().__init__(message or f"批次在开写前被退回（{label}），名额已释放，请重试")


class WriteOutcomeUnknown(TimeoutError):
    """The batch had started writing but its commit acknowledgement timed out.

    The write may still commit.  The caller must resend with the same
    ``request_id``s; the database UNIQUE constraint makes that idempotent.
    """

    def __init__(self, batch_id: str, waited: float) -> None:
        self.batch_id = batch_id
        self.waited = waited
        super().__init__(
            f"批次 {batch_id} 已开始写入但 {waited:.1f}s 内未收到提交确认，结果未知；"
            "请用相同 request_id 重发，服务端按 request_id 去重"
        )


@dataclass(frozen=True)
class QueueConfig:
    """Tunables for :class:`BatchQueue`.  All values are validated on use."""

    #: Hard cap on entries in queued (not yet started) batches.
    max_pending: int = 20_000
    #: Entries protected for a single eligible all-ERROR emergency batch.
    error_reserved: int = 2_000
    #: Max seconds a batch may wait before its write starts; excess -> returned.
    queue_timeout: float = 30.0
    #: Max seconds the submitting caller waits for acknowledgement after start.
    write_timeout: float = 20.0
    #: Token-bucket batch-start rate (batches/second); 0 disables limiting.
    rate_per_sec: float = 0.0
    #: Token-bucket burst capacity in batches.
    rate_burst: int = 1
    #: Demo/test hook: sleep this many ms after a batch starts, before writing.
    write_delay_ms: int = 0

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "QueueConfig":
        environ = os.environ if env is None else env

        def integer(name: str, default: int) -> int:
            raw = (environ.get(name) or "").strip()
            if not raw:
                return default
            try:
                return int(raw)
            except ValueError as exc:
                raise ValueError(f"环境变量 {name} 必须是整数，得到 {raw!r}") from exc

        def floating(name: str, default: float) -> float:
            raw = (environ.get(name) or "").strip()
            if not raw:
                return default
            try:
                return float(raw)
            except ValueError as exc:
                raise ValueError(f"环境变量 {name} 必须是数字，得到 {raw!r}") from exc

        return cls(
            max_pending=integer("LOGOPS_QUEUE_MAX_PENDING", cls.max_pending),
            error_reserved=integer("LOGOPS_QUEUE_ERROR_RESERVED", cls.error_reserved),
            queue_timeout=floating("LOGOPS_QUEUE_TIMEOUT", cls.queue_timeout),
            write_timeout=floating("LOGOPS_WRITE_TIMEOUT", cls.write_timeout),
            rate_per_sec=floating("LOGOPS_WRITE_RATE_PER_SEC", cls.rate_per_sec),
            rate_burst=integer("LOGOPS_WRITE_RATE_BURST", cls.rate_burst),
            write_delay_ms=integer("LOGOPS_WRITE_DELAY_MS", cls.write_delay_ms),
        )

    def validate(self) -> None:
        if not isinstance(self.max_pending, int) or self.max_pending < 1:
            raise ValueError("max_pending 必须是 >= 1 的整数")
        if not isinstance(self.error_reserved, int) or self.error_reserved < 0:
            raise ValueError("error_reserved 必须是 >= 0 的整数")
        if self.error_reserved > self.max_pending:
            raise ValueError("error_reserved 不能大于 max_pending")
        if self.queue_timeout <= 0:
            raise ValueError("queue_timeout 必须 > 0 秒")
        if self.write_timeout <= 0:
            raise ValueError("write_timeout 必须 > 0 秒")
        if self.rate_per_sec < 0:
            raise ValueError("rate_per_sec 必须 >= 0")
        if not isinstance(self.rate_burst, int) or self.rate_burst < 1:
            raise ValueError("rate_burst 必须是 >= 1 的整数")
        if not isinstance(self.write_delay_ms, int) or self.write_delay_ms < 0:
            raise ValueError("write_delay_ms 必须是 >= 0 的整数")

    def with_changes(self, changes: dict[str, Any]) -> "QueueConfig":
        unknown = set(changes) - set(_QUEUE_CONFIG_FIELDS)
        if unknown:
            raise ValueError(f"未知队列配置项: {sorted(unknown)}")
        cfg = replace(self, **changes)
        cfg.validate()
        return cfg


class TokenBucket:
    """Non-blocking token bucket used as the pre-write rate gate."""

    def __init__(self, rate_per_sec: float = 0.0, burst: int = 1, *, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self.rate_per_sec = 0.0
        self.burst = 1
        self.tokens = 0.0
        self._last = clock()
        self.configure(rate_per_sec, burst)

    def configure(self, rate_per_sec: float, burst: int) -> None:
        with self._lock:
            self.rate_per_sec = max(0.0, float(rate_per_sec))
            self.burst = max(1, int(burst))
            # A freshly (re)configured gate starts full so the configured burst
            # is available immediately; refill then follows the rate.
            self.tokens = float(self.burst) if self.rate_per_sec > 0 else float(self.burst)
            self._last = self._clock()

    def try_acquire(self, now: float | None = None) -> bool:
        with self._lock:
            if self.rate_per_sec <= 0:
                return True
            now = self._clock() if now is None else now
            elapsed = max(0.0, now - self._last)
            self._last = now
            if elapsed:
                self.tokens = min(float(self.burst), self.tokens + elapsed * self.rate_per_sec)
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return True
            return False

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "rate_per_sec": self.rate_per_sec,
                "burst": self.burst,
                "tokens": round(self.tokens, 3) if self.rate_per_sec > 0 else None,
                "enabled": self.rate_per_sec > 0,
            }


@dataclass
class Batch:
    """One atomic append unit (the form sends a one-record batch)."""

    id: str
    records: list["LogRecord"]
    source: str
    size: int
    all_error: bool
    enqueued_wall: float
    enqueued_mono: float
    queue_deadline_mono: float
    state: str = "queued"  # queued | writing | succeeded | returned | failed
    reason: str | None = None
    error: str | None = None
    started_mono: float | None = None
    finished_mono: float | None = None
    event: threading.Event = field(default_factory=threading.Event)
    results: list["WriteResult"] | None = None
    exc: BaseException | None = None


class BatchQueue:
    """FIFO batch queue with capacity policy, timeouts and a writer worker."""

    def __init__(
        self,
        *,
        write: Callable[[list["LogRecord"]], list["WriteResult"]],
        config: QueueConfig | None = None,
        limiter: TokenBucket | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._write = write
        self._clock = clock
        self._wall = wall_clock
        self._cfg = config or QueueConfig()
        self._cfg.validate()
        self._limiter = limiter or TokenBucket(self._cfg.rate_per_sec, self._cfg.rate_burst, clock=clock)

        # Registry / accounting.  ``_order`` mirrors admission FIFO for the
        # batches still active; the actual write order is the ``_jobs`` FIFO.
        self._lock = threading.RLock()
        self._active: dict[str, Batch] = {}
        self._order: deque[str] = deque()
        self._jobs: queue_mod.Queue = queue_mod.Queue()

        # Maintenance pause barrier (same shape as the original writer park).
        self._resume_ev = threading.Event()
        self._resume_ev.set()
        self._parked_ev = threading.Event()
        self._paused = False
        self._stop = False
        self._thread: threading.Thread | None = None

        self._counts: dict[str, int] = {
            "admitted": 0,
            "succeeded_batches": 0,
            "committed_entries": 0,
            "returned_timeout": 0,
            "returned_rate": 0,
            "failed_batches": 0,
            "write_unknown": 0,
            "queue_full": 0,
        }
        # Newest-first? Keep insertion order and surface the tail; ring buffer.
        self._recent: deque[dict[str, Any]] = deque(maxlen=50)

    # ----------------------------------------------------------- lifecycle
    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop = False
            self._thread = threading.Thread(target=self._worker_loop, name="logops-writer", daemon=True)
            self._thread.start()

    def stop(self, timeout: float = 30.0) -> None:
        self._stop = True
        self._resume_ev.set()  # release a parked barrier so the stop item is read
        self._jobs.put(("stop",))
        thread = self._thread
        if thread is not None:
            thread.join(timeout=timeout)
        self._thread = None

    @property
    def config(self) -> QueueConfig:
        with self._lock:
            return self._cfg

    @property
    def paused(self) -> bool:
        return self._paused

    def update_config(self, **changes: Any) -> dict[str, Any]:
        with self._lock:
            new_cfg = self._cfg.with_changes(changes)
            self._cfg = new_cfg
            self._limiter.configure(new_cfg.rate_per_sec, new_cfg.rate_burst)
            return self.stats()

    def clear_recent(self) -> None:
        with self._lock:
            self._recent.clear()

    # ------------------------------------------------------------- admission
    def admit(self, records: list["LogRecord"], *, source: str = "api") -> Batch:
        """Validate capacity/reservation policy and enqueue a batch.

        Raises :class:`QueueFull` immediately when no slot is granted; no slot
        is occupied for a refused batch.
        """
        records = list(records)
        if not records:
            raise ValueError("records 不能为空")
        cfg = self.config
        n = len(records)
        all_error = all(rec.level == "ERROR" for rec in records)
        now_mono = self._clock()
        batch = Batch(
            id=uuid.uuid4().hex[:12],
            records=records,
            source=source,
            size=n,
            all_error=all_error,
            enqueued_wall=self._wall(),
            enqueued_mono=now_mono,
            queue_deadline_mono=now_mono + cfg.queue_timeout,
        )

        with self._lock:
            ordinary_used = 0
            error_queued_batches = 0
            for bid in self._order:
                cur = self._active.get(bid)
                if cur is None or cur.state != "queued":
                    continue
                if cur.all_error:
                    error_queued_batches += 1
                else:
                    ordinary_used += cur.size

            # The reserved lane guarantees one all-ERROR batch of <= R entries
            # whenever no all-ERROR batch is already waiting.  Ordinary traffic
            # is kept out of the protected headroom.
            reserved_eligible = (
                cfg.error_reserved > 0
                and all_error
                and n <= cfg.error_reserved
                and error_queued_batches == 0
            )
            if reserved_eligible:
                total_used = sum(b.size for b in self._active.values() if b.state == "queued")
                if total_used + n > cfg.max_pending:  # defensive; policy invariant prevents it
                    self._refuse_locked(batch, REASON_QUEUE_FULL, f"待写总条数上限 {cfg.max_pending} 已满")
            else:
                ordinary_cap = cfg.max_pending - cfg.error_reserved
                if ordinary_used + n > ordinary_cap:
                    if all_error and n > cfg.error_reserved:
                        detail = f"全 ERROR 批次 {n} 条超过 ERROR 预留 {cfg.error_reserved} 条，按普通批次计"
                    elif all_error and error_queued_batches > 0:
                        detail = "队列中已有全 ERROR 批次占用预留名额，后续 ERROR 批次按普通批次计"
                    else:
                        detail = "普通批次容量已满"
                    msg = (
                        f"待写队列已满：普通通道上限 {ordinary_cap} 条"
                        f"（总上限 {cfg.max_pending}，ERROR 预留 {cfg.error_reserved}）；{detail}，请稍后重试"
                    )
                    self._refuse_locked(batch, REASON_QUEUE_FULL, msg)

            self._active[batch.id] = batch
            self._order.append(batch.id)
            self._counts["admitted"] += 1
            # Enqueue the worker job while holding the registry lock so the
            # job FIFO order is exactly the admission order.  Queue.put on an
            # unbounded queue never blocks and does not call back into us.
            self._jobs.put(("batch", batch))
        return batch

    def _refuse_locked(self, batch: Batch, reason: str, message: str) -> None:
        self._counts["queue_full"] += 1
        self._recent.append(self._event_dict(batch, "rejected", reason, message))
        raise QueueFull(message, reason=reason)

    def submit(self, records: list["LogRecord"], *, source: str = "api", wait_timeout: float | None = None) -> list["WriteResult"]:
        """Admit a batch and block until it commits or is returned.

        Raises :class:`QueueFull` at admission, :class:`BatchReturned` for
        pre-write rejection, and :class:`WriteOutcomeUnknown` (a TimeoutError)
        when the write started but the acknowledgement did not arrive in time.
        """
        batch = self.admit(records, source=source)
        cfg = self.config
        overall = wait_timeout if wait_timeout is not None else cfg.queue_timeout + cfg.write_timeout + 5.0
        deadline = self._clock() + max(0.1, overall)

        while True:
            remaining = deadline - self._clock()
            if batch.event.wait(timeout=min(0.2, max(0.0, remaining)) if remaining > 0 else 0.0):
                if batch.exc is not None:
                    raise batch.exc
                return batch.results or []

            if batch.state == "writing" and batch.started_mono is not None:
                waited = self._clock() - batch.started_mono
                if waited >= cfg.write_timeout:
                    with self._lock:
                        self._counts["write_unknown"] += 1
                        self._recent.append(
                            self._event_dict(batch, "unknown", REASON_WRITE_UNKNOWN, str(batch.error or "ack timeout"))
                        )
                    raise WriteOutcomeUnknown(batch.id, waited)

            if batch.state == "queued" and self._clock() >= batch.queue_deadline_mono + 0.5:
                # The reaper/worker normally does this; force it so a caller
                # never outlives the queue's own timeout contract.
                self._return_batch(batch, REASON_QUEUE_TIMEOUT)
                continue

            if remaining <= 0:
                if batch.state == "writing":
                    with self._lock:
                        self._counts["write_unknown"] += 1
                    raise WriteOutcomeUnknown(batch.id, self._clock() - (batch.started_mono or self._clock()))
                self._return_batch(batch, REASON_QUEUE_TIMEOUT)
                if batch.event.wait(timeout=1.0) and batch.exc is not None:
                    raise batch.exc
                raise BatchReturned(REASON_QUEUE_TIMEOUT, batch_id=batch.id)

    # ------------------------------------------------------------- control
    def pause(self, timeout: float = 30.0) -> None:
        """Enqueue a pause barrier and wait until the worker is parked.

        Every batch already ahead of the barrier is committed first; batches
        submitted afterwards wait behind the barrier (and are timeout-reaped
        while the worker is parked).
        """
        self._resume_ev.clear()
        parked = threading.Event()
        self._jobs.put(("pause", parked))
        if not parked.wait(timeout):
            raise TimeoutError("写入队列暂停超时：writer 未在限定时间内停到屏障")

    def resume(self) -> None:
        self._resume_ev.set()

    def run_control(self, fn: Callable[[], Any], *, timeout: float = 30.0) -> Any:
        """Run ``fn`` on the writer thread (used for WAL checkpoint)."""
        done = threading.Event()
        box: dict[str, Any] = {}
        self._jobs.put(("control", fn, done, box))
        if not done.wait(timeout):
            raise TimeoutError("writer control job timed out")
        if "exc" in box:
            raise box["exc"]
        return box.get("value")

    # --------------------------------------------------------------- stats
    def stats(self) -> dict[str, Any]:
        with self._lock:
            cfg = self._cfg
            pending_entries = pending_batches = 0
            error_pending_batches = error_pending_entries = 0
            writing_batches = writing_entries = 0
            for bid in self._order:
                b = self._active.get(bid)
                if b is None:
                    continue
                if b.state == "queued":
                    pending_batches += 1
                    pending_entries += b.size
                    if b.all_error:
                        error_pending_batches += 1
                        error_pending_entries += b.size
                elif b.state == "writing":
                    writing_batches += 1
                    writing_entries += b.size
            return {
                "paused": self._paused,
                "pending_entries": pending_entries,
                "pending_batches": pending_batches,
                "error_pending_batches": error_pending_batches,
                "error_pending_entries": error_pending_entries,
                "writing_batches": writing_batches,
                "writing_entries": writing_entries,
                "max_pending": cfg.max_pending,
                "error_reserved": cfg.error_reserved,
                "queue_timeout": cfg.queue_timeout,
                "write_timeout": cfg.write_timeout,
                "write_delay_ms": cfg.write_delay_ms,
                "config": {k: getattr(cfg, k) for k in _QUEUE_CONFIG_FIELDS},
                "limiter": self._limiter.snapshot(),
                "counts": dict(self._counts),
                "recent_returns": list(self._recent),
            }

    def recent(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._recent)
        return items[-limit:][::-1]

    # ------------------------------------------------------------- worker
    def _worker_loop(self) -> None:
        while True:
            try:
                item = self._jobs.get(timeout=0.1)
            except queue_mod.Empty:
                self._reap_timeouts()
                continue
            kind = item[0]
            if kind == "stop":
                return
            if kind == "control":
                _, fn, done, box = item
                try:
                    box["value"] = fn()
                except BaseException as exc:  # noqa: BLE001 - delivered to caller
                    box["exc"] = exc
                finally:
                    done.set()
                continue
            if kind == "pause":
                _, parked = item
                self._reap_timeouts()
                with self._lock:
                    self._paused = True
                self._parked_ev.set()
                parked.set()  # pause() caller may proceed: worker is parked
                # Park until resume(); tick the timeout reaper while waiting so
                # queue-timeout returns happen even during a long maintenance
                # window.  Early resume (event already set) is not lost.
                while not self._resume_ev.wait(timeout=0.1):
                    self._reap_timeouts()
                self._resume_ev.clear()
                with self._lock:
                    self._paused = False
                self._parked_ev.clear()
                continue
            if kind == "batch":
                self._handle_batch(item[1])

    def _reap_timeouts(self) -> None:
        now = self._clock()
        with self._lock:
            due = [b for b in self._active.values() if b.state == "queued" and now >= b.queue_deadline_mono]
        for batch in due:
            self._return_batch(batch, REASON_QUEUE_TIMEOUT)

    def _handle_batch(self, batch: Batch) -> None:
        # The reaper (or the submitting caller's force path) may already have
        # returned this batch while it sat behind a pause barrier.
        if batch.state != "queued":
            return
        self._reap_timeouts()
        if batch.state != "queued":
            return

        now = self._clock()
        if now >= batch.queue_deadline_mono:
            self._return_batch(batch, REASON_QUEUE_TIMEOUT)
            return
        if not self._limiter.try_acquire(now):
            self._return_batch(batch, REASON_RATE_LIMITED)
            return

        with self._lock:
            if batch.state != "queued":  # raced with reaper
                return
            batch.state = "writing"
            batch.started_mono = self._clock()

        delay_ms = self._cfg.write_delay_ms
        try:
            if delay_ms > 0:
                # Verification/demo hook: simulate a slow commit so the caller
                # can observe the post-start "outcome unknown" path.
                time.sleep(delay_ms / 1000.0)
            results = self._write(batch.records)
        except BaseException as exc:  # noqa: BLE001 - reported to caller
            self._fail_batch(batch, exc)
            return
        self._succeed_batch(batch, results)

    # ------------------------------------------------------- terminal moves
    def _event_dict(self, batch: Batch, outcome: str, reason: str, detail: str | None) -> dict[str, Any]:
        rids = [rec.request_id for rec in batch.records[:5]]
        first_msg = next((rec.message for rec in batch.records if rec.message), "")
        return {
            "ts": self._wall(),
            "outcome": outcome,  # rejected (admission) | returned (pre-write) | unknown | failed
            "reason": reason,
            "reason_label": REASON_LABELS.get(reason, reason),
            "source": batch.source,
            "size": batch.size,
            "all_error": batch.all_error,
            "request_ids": rids,
            "message": (first_msg[:80] + "…") if len(first_msg) > 80 else first_msg,
            "detail": detail,
            "batch_id": batch.id,
        }

    def _return_batch(self, batch: Batch, reason: str) -> None:
        with self._lock:
            if batch.state != "queued":
                return
            batch.state = "returned"
            batch.reason = reason
            batch.finished_mono = self._clock()
            batch.exc = BatchReturned(reason, batch_id=batch.id)
            self._active.pop(batch.id, None)
            with contextlib.suppress(ValueError):
                self._order.remove(batch.id)
            if reason == REASON_QUEUE_TIMEOUT:
                self._counts["returned_timeout"] += 1
            elif reason == REASON_RATE_LIMITED:
                self._counts["returned_rate"] += 1
            self._recent.append(
                self._event_dict(batch, "returned", reason, str(batch.exc))
            )
        batch.event.set()

    def _succeed_batch(self, batch: Batch, results: list["WriteResult"]) -> None:
        with self._lock:
            batch.state = "succeeded"
            batch.results = results
            batch.finished_mono = self._clock()
            self._active.pop(batch.id, None)
            with contextlib.suppress(ValueError):
                self._order.remove(batch.id)
            self._counts["succeeded_batches"] += 1
            self._counts["committed_entries"] += batch.size
        batch.event.set()

    def _fail_batch(self, batch: Batch, exc: BaseException) -> None:
        with self._lock:
            batch.state = "failed"
            batch.reason = REASON_WRITE_ERROR
            batch.error = f"{type(exc).__name__}: {exc}"
            batch.exc = exc
            batch.finished_mono = self._clock()
            self._active.pop(batch.id, None)
            with contextlib.suppress(ValueError):
                self._order.remove(batch.id)
            self._counts["failed_batches"] += 1
            self._recent.append(
                self._event_dict(batch, "failed", REASON_WRITE_ERROR, batch.error)
            )
        batch.event.set()
