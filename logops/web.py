"""Flask app: single-instance operations page for the log archive."""
from __future__ import annotations

import contextlib
import json
import os
import sqlite3
from datetime import datetime, timezone

from flask import Flask, flash, jsonify, redirect, render_template, request, url_for

from .db import LEVELS, DbError, LogRecord, LogStore
from .queue import (
    REASON_LABELS,
    BatchReturned,
    QueueConfig,
    QueueFull,
    WriteOutcomeUnknown,
)
from .slim import SlimController

MAX_BATCH = 500
_QUEUE_INT_KEYS = ("max_pending", "error_reserved", "rate_burst", "write_delay_ms")
_QUEUE_FLOAT_KEYS = ("queue_timeout", "write_timeout", "rate_per_sec")


def _human(n: int | float | None) -> str:
    if n is None:
        return "-"
    value = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if value < 1024 or unit == "GiB":
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} GiB"


def _fmt_ts(value: float | None) -> str:
    if value is None:
        return "-"
    return datetime.fromtimestamp(float(value), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _load_secret_key(data_dir: str) -> bytes:
    """Stable session signing key for flash messages.

    The app is single-instance and has no login; the key only signs the short
    lived flash cookie.  ``LOGOPS_SECRET_KEY`` wins; otherwise a random key is
    persisted next to the database (0600) so redirect flashes survive restarts.
    """
    env_key = os.environ.get("LOGOPS_SECRET_KEY")
    if env_key:
        return env_key.encode("utf-8")
    path = os.path.join(data_dir, "secret_key")
    try:
        with open(path, "rb") as fh:
            key = fh.read().strip()
            if key:
                return key
    except OSError:
        pass
    key = os.urandom(32)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, key)
        finally:
            os.close(fd)
    except FileExistsError:
        with contextlib.suppress(OSError):
            with open(path, "rb") as fh:
                existing = fh.read().strip()
                if existing:
                    return existing
    except OSError:
        pass
    return key


def create_app(
    store: LogStore | str | None = None,
    slim: SlimController | None = None,
    queue_config: QueueConfig | None = None,
) -> Flask:
    if isinstance(store, str):
        store = LogStore(store, queue_config=queue_config)
    if store is None:
        data_dir = os.environ.get("LOGOPS_DATA_DIR", "/data")
        store = LogStore(data_dir, queue_config=queue_config or QueueConfig.from_env())
    if slim is None:
        slim = SlimController(store)
    # Fault-injection hook used by the crash-recovery self test: a real process
    # exits hard (no cleanup) at the named phase.  Never set in production.
    fault_at = os.environ.get("LOGOPS_FAULT_AT")
    if fault_at:
        def _hard_crash(point: str) -> None:
            if point == fault_at:
                os._exit(42)

        slim.fault_hook = _hard_crash
    if getattr(store, "_started", False) is False:
        store.start()

    app = Flask(__name__)
    app.config["JSON_SORT_KEYS"] = False
    app.secret_key = _load_secret_key(store.data_dir)

    @app.context_processor
    def _globals():
        return {"human": _human, "fmt_ts": _fmt_ts, "levels": LEVELS}

    @app.get("/")
    def index():
        stats = store.stats()
        status = slim.status()
        q = request.args.get("q", "").strip()
        level = request.args.get("level", "").strip() or None
        try:
            page = max(1, int(request.args.get("page", "1") or 1))
        except ValueError:
            page = 1
        per_page = 50
        rows = store.query(q=q or None, level=level, limit=per_page, offset=(page - 1) * per_page)
        total = store.count(q=q or None, level=level)
        return render_template(
            "index.html",
            stats=stats,
            status=status,
            queue=stats.get("queue") or {},
            rows=rows,
            total=total,
            q=q,
            level=level or "",
            page=page,
            per_page=per_page,
            pages=max(1, (total + per_page - 1) // per_page),
        )

    @app.post("/logs")
    def append_log():
        """Form append (no-JS fallback); shares the batch queue with /api/logs."""
        request_id = (request.form.get("request_id") or "").strip() or store.pick_request_id(None)
        rec = LogRecord(
            request_id=request_id,
            level=(request.form.get("level") or "INFO").upper(),
            message=request.form.get("message") or "",
            source=(request.form.get("source") or "web").strip(),
        )
        try:
            result = store.append([rec], source="form")
        except QueueFull as exc:
            return render_template(
                "append_failed.html",
                error=str(exc),
                record=rec,
                reason=exc.reason,
                reason_label=REASON_LABELS.get(exc.reason, exc.reason),
            ), 503
        except BatchReturned as exc:
            return render_template(
                "append_failed.html",
                error=str(exc),
                record=rec,
                reason=exc.reason,
                reason_label=REASON_LABELS.get(exc.reason, exc.reason),
            ), 503
        except WriteOutcomeUnknown as exc:
            return render_template(
                "append_failed.html",
                error=f"写入已开始但确认超时，结果未知：{exc}",
                record=rec,
                reason="write_unknown",
                reason_label=REASON_LABELS["write_unknown"],
            ), 503
        except (DbError, TimeoutError, sqlite3.Error) as exc:
            return render_template("append_failed.html", error=str(exc), record=rec, reason=None, reason_label=None), 503
        msg = f"已写入 id={result[0].id}" + ("（重复，未新建）" if result[0].duplicate else "")
        flash(msg, "ok")
        return redirect(url_for("index"))

    def _parse_records(payload) -> list[LogRecord]:
        if isinstance(payload, dict) and "records" in payload:
            items = payload["records"]
        elif isinstance(payload, list):
            items = payload
        else:
            raise ValueError("请求体应为 {records:[...]} 或数组")
        if not isinstance(items, list) or not items:
            raise ValueError("records 不能为空")
        if len(items) > MAX_BATCH:
            raise ValueError(f"单批最多 {MAX_BATCH} 条")
        out: list[LogRecord] = []
        seen: set[str] = set()
        for raw in items:
            if not isinstance(raw, dict):
                raise ValueError("每条记录必须是对象")
            rid = str(raw.get("request_id") or "").strip()
            if not rid:
                raise ValueError("每条记录必须带 request_id，以保证重试不重复")
            if rid in seen:
                raise ValueError(f"同一批次内 request_id 重复: {rid}")
            seen.add(rid)
            level = str(raw.get("level") or "INFO").upper()
            if level not in LEVELS:
                raise ValueError(f"未知 level: {level}")
            meta = raw.get("meta") or {}
            out.append(
                LogRecord(
                    request_id=rid,
                    level=level,
                    message=str(raw.get("message") or ""),
                    source=str(raw.get("source") or "api"),
                    meta=json.dumps(meta, ensure_ascii=False) if not isinstance(meta, str) else meta,
                    ts=float(raw["ts"]) if raw.get("ts") is not None else None,
                )
            )
        return out

    @app.post("/api/logs")
    def api_append():
        payload = request.get_json(silent=True)
        try:
            records = _parse_records(payload)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        try:
            results = store.append(records, source="api")
        except QueueFull as exc:
            return jsonify(
                {
                    "error": str(exc),
                    "code": "queue_full",
                    "reason": exc.reason,
                    "retryable": True,
                    "queue": store.queue.stats(),
                }
            ), 503
        except BatchReturned as exc:
            # Pre-write return (queue timeout / rate limit): the whole batch was
            # dropped, its slots released, and it will never be executed.
            return jsonify(
                {
                    "error": str(exc),
                    "code": "batch_returned",
                    "reason": exc.reason,
                    "reason_label": REASON_LABELS.get(exc.reason, exc.reason),
                    "retryable": True,
                    "queue": store.queue.stats(),
                }
            ), 503
        except WriteOutcomeUnknown as exc:
            # Outcome unknown: the batch may have committed; resend with the
            # same request_id and the UNIQUE constraint deduplicates.
            return jsonify(
                {"error": f"写入确认超时，结果未知: {exc}", "code": "outcome_unknown", "retryable": True}
            ), 503
        except TimeoutError as exc:
            return jsonify({"error": f"写入确认超时: {exc}", "code": "outcome_unknown", "retryable": True}), 503
        except (DbError, sqlite3.Error) as exc:
            return jsonify({"error": f"写入失败（整批已回滚）: {exc}", "retryable": True}), 503
        return jsonify(
            {
                "written": len(results),
                "duplicates": sum(1 for r in results if r.duplicate),
                "committed": True,
                "results": [{"id": r.id, "request_id": r.request_id, "duplicate": r.duplicate} for r in results],
            }
        )

    @app.get("/api/logs")
    def api_query():
        q = request.args.get("q") or None
        level = request.args.get("level") or None
        try:
            limit = int(request.args.get("limit", "100"))
            offset = int(request.args.get("offset", "0"))
        except ValueError:
            return jsonify({"error": "limit/offset 必须是整数"}), 400
        rows = store.query(q=q, level=level, limit=limit, offset=offset, request_id=request.args.get("request_id"))
        return jsonify({"rows": rows, "count": len(rows)})

    @app.get("/api/stats")
    def api_stats():
        return jsonify({"stats": store.stats(), "slim": slim.status()})

    @app.get("/api/queue")
    def api_queue():
        """Live batch-queue state: counts, config, limiter and recent returns."""
        return jsonify(store.queue.stats())

    def _coerce_queue_changes(payload: dict) -> dict:
        changes: dict = {}
        for key in _QUEUE_INT_KEYS:
            if key in payload and payload[key] is not None and payload[key] != "":
                try:
                    changes[key] = int(payload[key])
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"{key} 必须是整数") from exc
        for key in _QUEUE_FLOAT_KEYS:
            if key in payload and payload[key] is not None and payload[key] != "":
                try:
                    changes[key] = float(payload[key])
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"{key} 必须是数字") from exc
        return changes

    @app.post("/api/queue/config")
    def api_queue_config():
        payload = request.get_json(silent=True) or {}
        try:
            changes = _coerce_queue_changes(payload)
            queue_stats = store.queue.update_config(**changes)
        except (ValueError, TypeError) as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify(queue_stats)

    @app.post("/queue/config")
    def queue_config_form():
        """No-JS form counterpart of POST /api/queue/config."""
        payload = {key: request.form.get(key) for key in _QUEUE_INT_KEYS + _QUEUE_FLOAT_KEYS}
        try:
            changes = _coerce_queue_changes(payload)
            store.queue.update_config(**changes)
            flash("队列配置已更新并立即生效（重启后恢复为环境变量/默认值）", "ok")
        except (ValueError, TypeError) as exc:
            flash(f"队列配置无效，未修改：{exc}", "error")
        return redirect(url_for("index"))

    @app.post("/api/queue/returns/clear")
    def api_queue_returns_clear():
        store.queue.clear_recent()
        return jsonify({"ok": True})

    @app.post("/queue/returns/clear")
    def queue_returns_clear_form():
        store.queue.clear_recent()
        flash("已清空最近退回记录", "info")
        return redirect(url_for("index"))

    @app.post("/api/slim")
    def api_slim_start():
        payload = request.get_json(silent=True) or {}
        try:
            status = slim.start(
                auto_vacuum=str(payload.get("auto_vacuum") or "INCREMENTAL").upper(),
                pause_before_swap=bool(payload.get("pause_before_swap")),
                resume=bool(payload.get("resume", True)),
            )
        except DbError as exc:
            return jsonify({"error": str(exc)}), 409
        return jsonify(status), 202

    @app.post("/api/slim/pause")
    def api_slim_pause():
        try:
            return jsonify(slim.pause())
        except DbError as exc:
            return jsonify({"error": str(exc)}), 409

    @app.post("/slim/start")
    def slim_start():
        try:
            slim.start(
                auto_vacuum=(request.form.get("auto_vacuum") or "INCREMENTAL").upper(),
                pause_before_swap=bool(request.form.get("pause_before_swap")),
            )
        except DbError as exc:
            return render_template("slim_failed.html", error=str(exc)), 409
        return redirect(url_for("index"))

    @app.post("/wal/checkpoint")
    def wal_checkpoint():
        try:
            store.checkpoint_wal(timeout=30.0)
        except (DbError, TimeoutError, sqlite3.Error) as exc:
            return render_template("slim_failed.html", error=f"WAL 检查点失败: {exc}"), 503
        return redirect(url_for("index"))

    @app.post("/slim/pause")
    def slim_pause():
        try:
            slim.pause()
        except DbError as exc:
            return render_template("slim_failed.html", error=str(exc)), 409
        return redirect(url_for("index"))

    @app.post("/slim/continue")
    def slim_continue():
        slim.continue_()
        return redirect(url_for("index"))

    @app.post("/api/slim/continue")
    def api_slim_continue():
        return jsonify(slim.continue_())

    @app.post("/api/wal/checkpoint")
    def api_wal_checkpoint():
        """Fold the WAL back into the main file (cheap alternative to slimming)."""
        try:
            result = store.checkpoint_wal(timeout=30.0)
        except (DbError, TimeoutError, sqlite3.Error) as exc:
            return jsonify({"error": str(exc)}), 503
        return jsonify({"checkpoint": result, "files": store.stats()["files"]})

    @app.get("/api/slim")
    def api_slim_status():
        return jsonify(slim.status())

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True})

    # ------------------------------------------------------------- templates
    @app.template_filter("pct")
    def _pct(part: float, whole: float) -> str:
        if not whole:
            return "0%"
        return f"{100.0 * (part or 0) / whole:.1f}%"

    @app.template_filter("bytes_of")
    def _bytes_of(value) -> str:
        return _human(value)

    @app.template_filter("reason_label")
    def _reason_label(reason: str | None) -> str:
        if not reason:
            return ""
        return REASON_LABELS.get(reason, reason)

    return app


def _json_default(obj):  # pragma: no cover - defensive
    if isinstance(obj, bytes):
        return obj.decode("utf-8", "replace")
    return str(obj)


def main() -> None:  # pragma: no cover - thin entry point
    try:  # optional faster server for the compose image
        from waitress import serve
    except ImportError:  # pragma: no cover
        serve = None
    app = create_app()
    host = os.environ.get("LOGOPS_HOST", "0.0.0.0")
    port = int(os.environ.get("LOGOPS_PORT", "8080"))
    threads = int(os.environ.get("LOGOPS_WAITRESS_THREADS", "32"))
    if serve is not None:
        serve(app, host=host, port=port, threads=threads)
    else:
        app.run(host=host, port=port, threaded=True)


if __name__ == "__main__":  # pragma: no cover
    main()
