#!/usr/bin/env python3
"""End-to-end walkthrough / live verification of the write-queue features.

This drives the REAL HTTP server (the same ``scripts/entrypoint.py`` process the
Docker image runs) through the exact scenarios from the task:

  S1  queue full of ordinary batches -> the ERROR reservation lane still
      admits a <= reserved all-ERROR batch; mixed/second-ERROR are ordinary;
      the form and the API share the queue; slim stops/swaps/recovers while
      the queue is full.
  S2  queue timeout during the real slim write-pause -> whole batch returned,
      slots released, reason visible on the API and the form failure page;
      returned batches are NOT executed after resume; same request_id retry
      then succeeds.
  S3  rate limiter at write start -> the denied batch is returned with
      reason=rate_limited and never written; disabling the gate and resending
      succeeds; FIFO survivors commit.
  S4  timeout AFTER write start -> 503 outcome-unknown; the delayed commit
      still lands; a same-request_id resend is deduplicated.
  S5  successful form append after recovery (302) and the ops page renders
      the live queue panel with return reasons.

Two modes:

  python3 scripts/demo_queue.py --spawn
      Build a fresh sample data dir, launch the server on 127.0.0.1:<port>
      with small queue caps + LOGOPS_CATCHUP_HOLD_SECONDS=6, run everything.

  python3 scripts/demo_queue.py --base-url http://127.0.0.1:8080
      Run against an already running server.  For the timeout/rate scenarios
      the server must keep the slim write-pause open (use
      docker-compose.demo.yml which sets LOGOPS_CATCHUP_HOLD_SECONDS=6).

The script exits non-zero if any check fails.  It uses only the Python
standard library so it can run inside the shipped container.
"""
from __future__ import annotations

import argparse
import http.client
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# --------------------------------------------------------------------- HTTP
class Http:
    def __init__(self, base_url: str, timeout: float = 60.0):
        self.base = base_url.rstrip("/")
        self.timeout = timeout

    def request(self, method: str, path: str, *, json_body=None, form=None, timeout=None):
        url = self.base + path
        data = None
        headers = {"Accept": "application/json"}
        if json_body is not None:
            data = json.dumps(json_body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        elif form is not None:
            data = urllib.parse.urlencode(form).encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()
        except Exception as exc:  # connection reset etc. -> report as EXC
            return "EXC", repr(exc).encode()

    def get_json(self, path: str, timeout: float = 15.0):
        status, body = self.request("GET", path, timeout=timeout)
        try:
            return status, json.loads(body.decode("utf-8"))
        except Exception:
            return status, {"_raw": body.decode("utf-8", "replace")}

    def post_json(self, path: str, payload: dict, timeout: float = 60.0):
        status, body = self.request("POST", path, json_body=payload, timeout=timeout)
        try:
            return status, json.loads(body.decode("utf-8"))
        except Exception:
            return status, {"_raw": body.decode("utf-8", "replace")}

    def post_form_no_redirect(self, path: str, form: dict, timeout: float = 30.0):
        parsed = urllib.parse.urlparse(self.base)
        conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=timeout)
        body = urllib.parse.urlencode(form)
        conn.request(
            "POST",
            path,
            body=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        resp = conn.getresponse()
        data = resp.read()
        location = resp.getheader("Location")
        conn.close()
        return resp.status, location, data


# ------------------------------------------------------------------- report
class Report:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[str] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        if ok:
            self.passed += 1
            print(f"  [PASS] {name}" + (f" — {detail}" if detail else ""))
        else:
            self.failed += 1
            self.failures.append(f"{name}: {detail}")
            print(f"  [FAIL] {name} — {detail}")
        return ok

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===", flush=True)


def wait_for(predicate, timeout: float = 30.0, interval: float = 0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(interval)
    return predicate() if True else False


def wait_health(http: Http, timeout: float = 45.0) -> bool:
    return wait_for(lambda: http.get_json("/healthz", timeout=3)[0] == 200, timeout=timeout)


def queue_stats(http: Http) -> dict:
    _, data = http.get_json("/api/queue")
    return data if isinstance(data, dict) else {}


def wait_queue_paused(http: Http, timeout: float = 30.0) -> bool:
    return wait_for(lambda: bool(queue_stats(http).get("paused")), timeout=timeout)


def wait_slim_done(http: Http, timeout: float = 90.0) -> dict:
    def done():
        _, status = http.get_json("/api/slim", timeout=5)
        return status if not status.get("busy") else None
    wait_for(done, timeout=timeout)
    _, status = http.get_json("/api/slim", timeout=5)
    return status


def rid_rows(http: Http, rid: str) -> list[dict]:
    q = urllib.parse.urlencode({"request_id": rid})
    _, data = http.get_json(f"/api/logs?{q}")
    return data.get("rows", []) if isinstance(data, dict) else []


def start_slim(http: Http) -> None:
    status, data = http.post_json("/api/slim", {"auto_vacuum": "INCREMENTAL", "pause_before_swap": False})
    print(f"  -> POST /api/slim => {status} phase={data.get('phase')}")
    if status not in (200, 202):
        raise RuntimeError(f"cannot start slim: {status} {data}")


def post_async(http: Http, path: str, payload: dict, sink: dict, key: str, *, form: dict | None = None):
    def worker():
        if form is not None:
            st, body = http.request("POST", path, form=form, timeout=90)
            sink[key] = (st, body)
        else:
            st, body = http.request("POST", path, json_body=payload, timeout=90)
            try:
                sink[key] = (st, json.loads(body.decode("utf-8")))
            except Exception:
                sink[key] = (st, {"_raw": body.decode("utf-8", "replace")})

    thread = threading.Thread(target=worker, name=f"demo-{key}", daemon=True)
    thread.start()
    return thread


def join(threads, timeout: float = 60.0):
    for t in threads:
        t.join(timeout=timeout)


# ------------------------------------------------------------------ scenarios
def scenario_reservation_and_full_queue(http: Http, rep: Report) -> None:
    rep.section("S1 队列满 + ERROR 预留 + 瘦身停写/换库/恢复（表单与 API 共用队列）")
    st, _ = http.post_json("/api/queue/config", {
        "max_pending": 10, "error_reserved": 3, "queue_timeout": 120,
        "write_timeout": 20, "rate_per_sec": 0, "rate_burst": 1, "write_delay_ms": 0,
    })
    rep.check("配置 M=10/R=3 生效", st == 200, f"status={st}")
    http.post_json("/api/queue/returns/clear", {})

    start_slim(http)
    rep.check("瘦身进入真实停写窗口（queue.paused）", wait_queue_paused(http), "worker 停在 catch-up 屏障")

    sink: dict = {}
    threads = []
    for i in range(7):  # ordinary lane = M - R = 7
        threads.append(post_async(
            http, "/api/logs",
            {"records": [{"request_id": f"demo-s1-n{i}", "level": "INFO", "message": f"ordinary {i}"}]},
            sink, f"n{i}",
        ))
    rep.check("7 条普通批次进入待写队列",
              wait_for(lambda: queue_stats(http).get("pending_entries") == 7, timeout=10),
              f"stats={queue_stats(http).get('pending_entries')}")

    st, body = http.post_json("/api/logs",
                              {"records": [{"request_id": "demo-s1-over", "level": "INFO", "message": "overflow"}]})
    rep.check("第 8 条普通批次被满队拒绝 queue_full",
              st == 503 and body.get("reason") == "queue_full", f"status={st} reason={body.get('reason')}")

    threads.append(post_async(
        http, "/api/logs",
        {"records": [
            {"request_id": "demo-s1-e0", "level": "ERROR", "message": "e0"},
            {"request_id": "demo-s1-e1", "level": "ERROR", "message": "e1"},
            {"request_id": "demo-s1-e2", "level": "ERROR", "message": "e2"},
        ]},
        sink, "err",
    ))
    rep.check("全 ERROR 3 条（=预留 R）经预留通道排入",
              wait_for(lambda: queue_stats(http).get("error_pending_entries") == 3, timeout=10))

    st, body = http.post_json("/api/logs",
                              {"records": [{"request_id": "demo-s1-ex", "level": "ERROR", "message": "second error"}]})
    rep.check("已有全 ERROR 批次时，第二个 ERROR 批次按普通批次被拒",
              st == 503 and body.get("reason") == "queue_full", f"status={st} reason={body.get('reason')}")

    # The form shares the queue and gets the same admission policy + HTML reason.
    st, body = http.request("POST", "/logs", form={
        "request_id": "demo-s1-formfull", "level": "INFO", "source": "web", "message": "form overflow"})
    rep.check("表单在队列满时返回 503 且页面含「队列已满」原因",
              st == 503 and "队列已满".encode() in body, f"status={st}")

    status = wait_slim_done(http, timeout=90)
    rep.check("瘦身完成 phase=done（队列满也能停写/换库/恢复）",
              status.get("phase") == "done", f"phase={status.get('phase')} error={status.get('error')}")
    join(threads)

    ok = all(sink.get(f"n{i}", (None, {}))[0] == 200 for i in range(7))
    rep.check("7 个普通批次恢复后全部 200 提交", ok,
              "; ".join(f"n{i}={sink.get(f'n{i}')}" for i in range(7) if sink.get(f"n{i}", (None,))[0] != 200))
    est, edata = sink.get("err", (None, {}))
    rep.check("预留 ERROR 批次整批 200（written=3）",
              est == 200 and edata.get("written") == 3, f"status={est} body={edata}")

    for i in range(7):
        rows = rid_rows(http, f"demo-s1-n{i}")
        rep.check(f"普通批次 demo-s1-n{i} 落库且仅 1 行", len(rows) == 1, f"rows={len(rows)}")
    for rid in ("demo-s1-e0", "demo-s1-e1", "demo-s1-e2"):
        rows = rid_rows(http, rid)
        rep.check(f"ERROR 预留 {rid} 落库且仅 1 行", len(rows) == 1, f"rows={len(rows)}")
    for rid in ("demo-s1-over", "demo-s1-ex", "demo-s1-formfull"):
        rep.check(f"被拒批次 {rid} 从未写入", rid_rows(http, rid) == [], f"rows={rid_rows(http, rid)}")
    rep.check("队列已清空 pending_entries=0", queue_stats(http).get("pending_entries") == 0)


def scenario_timeout_return(http: Http, rep: Report) -> None:
    rep.section("S2 停写时排队超时：整批退回、释放名额、恢复后不执行、同 rid 重试成功")
    st, _ = http.post_json("/api/queue/config", {
        "max_pending": 100, "error_reserved": 10, "queue_timeout": 2,
        "write_timeout": 10, "rate_per_sec": 0, "write_delay_ms": 0,
    })
    rep.check("queue_timeout=2s 生效", st == 200, f"status={st}")

    start_slim(http)
    rep.check("瘦身停写窗口已打开", wait_queue_paused(http), "")

    sink: dict = {}
    threads = []
    for i in range(3):
        threads.append(post_async(
            http, "/api/logs",
            {"records": [{"request_id": f"demo-s2-t{i}", "level": "INFO", "message": f"timeout {i}"}]},
            sink, f"t{i}",
        ))
    form_sink: dict = {}
    threads.append(post_async(
        http, "/logs", None, form_sink, "formto",
        form={"request_id": "demo-s2-formto", "level": "ERROR", "source": "web", "message": "form timeout"},
    ))
    join(threads, timeout=30)

    for i in range(3):
        st, data = sink.get(f"t{i}", ("MISSING", {}))
        rep.check(f"API 批次 demo-s2-t{i} 开写前超时退回 503 queue_timeout",
                  st == 503 and data.get("reason") == "queue_timeout",
                  f"status={st} reason={data.get('reason')}")
    fst, fbody = form_sink.get("formto", ("MISSING", b""))
    rep.check("表单超时返回 503 且失败页含「排队超时」与预填 request_id",
              fst == 503 and "排队超时".encode() in fbody and b"demo-s2-formto" in fbody,
              f"status={fst}")

    for rid in ("demo-s2-t0", "demo-s2-t1", "demo-s2-t2", "demo-s2-formto"):
        rep.check(f"被退回的 {rid} 在停写期间未落库", rid_rows(http, rid) == [])

    status = wait_slim_done(http, timeout=90)
    rep.check("瘦身恢复完成 phase=done", status.get("phase") == "done",
              f"phase={status.get('phase')} error={status.get('error')}")
    time.sleep(0.5)
    for rid in ("demo-s2-t0", "demo-s2-t1", "demo-s2-t2", "demo-s2-formto"):
        rep.check(f"恢复写入后被退回的 {rid} 仍未被执行", rid_rows(http, rid) == [])

    for i in range(3):
        st, data = http.post_json("/api/logs",
                                  {"records": [{"request_id": f"demo-s2-t{i}", "level": "INFO", "message": f"retry {i}"}]})
        rep.check(f"同 request_id 重试 demo-s2-t{i} 成功", st == 200 and data.get("written") == 1,
                  f"status={st} body={data}")
    st, loc, _ = http.post_form_no_redirect("/logs", {
        "request_id": "demo-s2-formto", "level": "ERROR", "source": "web", "message": "form retry"})
    rep.check("表单用同一 request_id 重试 -> 302 重定向", st == 302 and loc and loc.endswith("/"),
              f"status={st} location={loc}")
    for rid in ("demo-s2-t0", "demo-s2-t1", "demo-s2-t2", "demo-s2-formto"):
        rows = rid_rows(http, rid)
        rep.check(f"重试后 {rid} 恰好 1 行（去重）", len(rows) == 1, f"rows={len(rows)}")

    recent = queue_stats(http).get("recent_returns", [])
    reasons = {ev.get("reason") for ev in recent}
    sources = {ev.get("source") for ev in recent}
    rep.check("运维队列事件流记录了 queue_timeout 且含 form/api 来源",
              "queue_timeout" in reasons and {"form", "api"} <= sources,
              f"reasons={reasons} sources={sources}")


def scenario_rate_limit(http: Http, rep: Report) -> None:
    rep.section("S3 开写前限流：被限批次整批退回、不执行；关闸重试成功，其余 FIFO 提交")
    st, _ = http.post_json("/api/queue/config", {
        "queue_timeout": 60, "write_timeout": 10, "rate_per_sec": 0.5, "rate_burst": 1,
    })
    rep.check("限流配置 rate=0.5 批/秒 burst=1 生效", st == 200, f"status={st}")

    start_slim(http)
    rep.check("瘦身停写窗口已打开", wait_queue_paused(http), "")

    sink: dict = {}
    threads = [post_async(
        http, "/api/logs",
        {"records": [{"request_id": f"demo-s3-rl{i}", "level": "INFO", "message": f"rate {i}"}]},
        sink, f"rl{i}",
    ) for i in range(4)]
    status = wait_slim_done(http, timeout=90)
    join(threads, timeout=60)
    rep.check("瘦身完成", status.get("phase") == "done", f"phase={status.get('phase')}")

    ok = [k for k in range(4) if sink.get(f"rl{k}", (None, {}))[0] == 200]
    limited = [k for k in range(4)
               if sink.get(f"rl{k}", (None, {}))[0] == 503
               and sink[f"rl{k}"][1].get("reason") == "rate_limited"]
    rep.check("令牌桶突发 1：恰好 1 批提交、其余 3 批 rate_limited 退回",
              len(ok) == 1 and len(limited) == 3, f"committed={ok} limited={limited}")

    for k in limited:
        rid = f"demo-s3-rl{k}"
        rep.check(f"限流退回的 {rid} 未落库", rid_rows(http, rid) == [])

    st, _ = http.post_json("/api/queue/config", {"rate_per_sec": 0})
    rep.check("关闭限流闸门", st == 200 and queue_stats(http).get("limiter", {}).get("enabled") is False)
    for k in limited:
        rid = f"demo-s3-rl{k}"
        st, data = http.post_json("/api/logs",
                                  {"records": [{"request_id": rid, "level": "INFO", "message": f"rate retry {k}"}]})
        rep.check(f"关闸后重试 {rid} 成功", st == 200 and data.get("written") == 1, f"status={st} {data}")
    for i in range(4):
        rows = rid_rows(http, f"demo-s3-rl{i}")
        rep.check(f"demo-s3-rl{i} 最终恰好 1 行", len(rows) == 1, f"rows={len(rows)}")


def scenario_unknown_after_start(http: Http, rep: Report) -> None:
    rep.section("S4 开写后超时：提示结果未知；批次仍提交；同 request_id 重发去重")
    st, _ = http.post_json("/api/queue/config", {
        "queue_timeout": 30, "write_timeout": 1, "write_delay_ms": 2500, "rate_per_sec": 0,
    })
    rep.check("注入 2.5s 写延迟 + 1s 确认超时", st == 200, f"status={st}")

    t0 = time.monotonic()
    st, data = http.post_json("/api/logs",
                              {"records": [{"request_id": "demo-s4-unk", "level": "ERROR", "message": "slow commit"}]},
                              timeout=15)
    elapsed = time.monotonic() - t0
    rep.check("调用方在开写后约 1s 收到 503 outcome_unknown",
              st == 503 and data.get("code") == "outcome_unknown" and "未知" in data.get("error", ""),
              f"status={st} elapsed={elapsed:.1f}s body={data}")
    rep.check("未知超时发生在写入完成之前（< 2.2s）", elapsed < 2.2, f"elapsed={elapsed:.1f}s")

    landed = wait_for(lambda: len(rid_rows(http, "demo-s4-unk")) == 1, timeout=12)
    rep.check("延迟批次最终仍 COMMIT 落库（不丢）", landed, f"rows={rid_rows(http, 'demo-s4-unk')}")

    # The original delayed batch has committed; switch the injection off so the
    # deduplication resend gets a normal acknowledgement.
    st, _ = http.post_json("/api/queue/config", {"write_delay_ms": 0, "write_timeout": 20})
    rep.check("关闭写延迟注入", st == 200)
    st, data = http.post_json("/api/logs",
                              {"records": [{"request_id": "demo-s4-unk", "level": "ERROR", "message": "slow commit"}]})
    rep.check("同 request_id 重发返回 200 且 duplicates=1（去重）",
              st == 200 and data.get("duplicates") == 1, f"status={st} body={data}")
    rep.check("库中该 request_id 仍只有 1 行", len(rid_rows(http, "demo-s4-unk")) == 1)
    rep.check("队列计数 write_unknown >= 1", queue_stats(http).get("counts", {}).get("write_unknown", 0) >= 1)


def scenario_ops_page(http: Http, rep: Report) -> None:
    rep.section("S5 运维页展示待写条数与退回原因")
    st, body = http.request("GET", "/")
    text = body.decode("utf-8", "replace")
    rep.check("运维页 200 且含队列面板", st == 200 and "写入队列" in text and "q-returns-body" in text,
              f"status={st}")
    rep.check("运维页展示退回原因文案（排队超时/限流）",
              "排队超时" in text and ("限流" in text), "server-rendered reasons missing")
    stats = queue_stats(http)
    rep.check("/api/queue 返回完整计数与配置",
              all(k in stats for k in ("pending_entries", "max_pending", "error_reserved", "counts", "recent_returns")),
              f"keys={sorted(stats.keys())}")
    print("  -> 最终队列统计:", json.dumps({
        "pending": stats.get("pending_entries"),
        "counts": stats.get("counts"),
        "config": stats.get("config"),
    }, ensure_ascii=False))


# -------------------------------------------------------------------- spawn
def spawn_server(workdir: str, port: int, hold: float) -> subprocess.Popen:
    seed_dir = os.path.join(workdir, "seed")
    data_dir = os.path.join(workdir, "data")
    os.makedirs(seed_dir, exist_ok=True)
    make = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "make_sample_db.py"), seed_dir],
                          cwd=ROOT, capture_output=True, text=True, timeout=60)
    if make.returncode != 0:
        raise RuntimeError(f"make_sample_db failed: {make.stderr}")
    log_fh = open(os.path.join(workdir, "server.log"), "wb")
    env = dict(os.environ)
    env.update({
        "LOGOPS_DATA_DIR": data_dir,
        "LOGOPS_SEED_DB": os.path.join(seed_dir, "logs.db"),
        "LOGOPS_HOST": "127.0.0.1",
        "LOGOPS_PORT": str(port),
        "LOGOPS_QUEUE_MAX_PENDING": "10",
        "LOGOPS_QUEUE_ERROR_RESERVED": "3",
        "LOGOPS_QUEUE_TIMEOUT": "30",
        "LOGOPS_WRITE_TIMEOUT": "5",
        "LOGOPS_WRITE_RATE_PER_SEC": "0",
        "LOGOPS_CATCHUP_HOLD_SECONDS": str(hold),
        "LOGOPS_WRITE_DELAY_MS": "0",
        "PYTHONPATH": ROOT + os.pathsep + env.get("PYTHONPATH", ""),
    })
    proc = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "scripts", "entrypoint.py")],
        cwd=ROOT, env=env, stdout=log_fh, stderr=subprocess.STDOUT,
    )
    return proc


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=None, help="run against an existing server")
    parser.add_argument("--spawn", action="store_true", help="spawn a local demo server")
    parser.add_argument("--port", type=int, default=8099)
    parser.add_argument("--hold", type=float, default=6.0, help="catch-up hold seconds (spawn mode)")
    parser.add_argument("--workdir", default=None)
    args = parser.parse_args()

    rep = Report()
    proc = None
    workdir = args.workdir or tempfile.mkdtemp(prefix="logops-demo-")
    try:
        if args.base_url:
            base_url = args.base_url
            print(f"[demo] using existing server {base_url} (workdir={workdir})")
        else:
            if not args.spawn:
                parser.error("pass --spawn to launch a local server, or --base-url URL")
            print(f"[demo] spawning server on 127.0.0.1:{args.port}, workdir={workdir}")
            proc = spawn_server(workdir, args.port, args.hold)
            base_url = f"http://127.0.0.1:{args.port}"

        http = Http(base_url)
        if not wait_health(http):
            print("[demo] server never became healthy; tail of server log:")
            log_path = os.path.join(workdir, "server.log")
            if os.path.exists(log_path):
                with open(log_path, "rb") as fh:
                    print(fh.read().decode("utf-8", "replace")[-4000:])
            return 2
        print(f"[demo] healthy at {base_url}")

        scenario_reservation_and_full_queue(http, rep)
        scenario_timeout_return(http, rep)
        scenario_rate_limit(http, rep)
        scenario_unknown_after_start(http, rep)
        scenario_ops_page(http, rep)
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
            print(f"\n[demo] server log: {os.path.join(workdir, 'server.log')}")

    print("\n" + "=" * 60)
    print(f"RESULT: {rep.passed} passed, {rep.failed} failed")
    if rep.failures:
        print("Failures:")
        for item in rep.failures:
            print(f"  - {item}")
        return 1
    print("ALL DEMO CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
