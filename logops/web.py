"""Flask app: single-instance operations page for the log archive."""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone

from flask import Flask, jsonify, redirect, render_template, request, url_for

from .db import LEVELS, DbError, LogRecord, LogStore
from .slim import SlimController

MAX_BATCH = 500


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


def create_app(store: LogStore | str | None = None, slim: SlimController | None = None) -> Flask:
    if isinstance(store, str):
        store = LogStore(store)
    if store is None:
        data_dir = os.environ.get("LOGOPS_DATA_DIR", "/data")
        store = LogStore(data_dir)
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
        """Form append (no-JS fallback)."""
        request_id = (request.form.get("request_id") or "").strip() or store.pick_request_id(None)
        rec = LogRecord(
            request_id=request_id,
            level=(request.form.get("level") or "INFO").upper(),
            message=request.form.get("message") or "",
            source=(request.form.get("source") or "web").strip(),
        )
        try:
            result = store.append([rec])
        except (DbError, TimeoutError, sqlite3.Error) as exc:
            return render_template("append_failed.html", error=str(exc), record=rec), 503
        return redirect(url_for("index", flash=f"已写入 id={result[0].id}" + ("（重复，未新建）" if result[0].duplicate else "")))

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
            results = store.append(records)
        except TimeoutError as exc:
            # Outcome unknown: the caller should resend with the same request_id.
            return jsonify({"error": f"写入确认超时: {exc}", "retryable": True}), 503
        except (DbError, sqlite3.Error) as exc:
            return jsonify({"error": f"写入失败: {exc}", "retryable": True}), 503
        return jsonify(
            {
                "written": len(results),
                "duplicates": sum(1 for r in results if r.duplicate),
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
    if serve is not None:
        serve(app, host=host, port=port, threads=16)
    else:
        app.run(host=host, port=port, threaded=True)


if __name__ == "__main__":  # pragma: no cover
    main()
