#!/usr/bin/env python3
"""Build the sample database shipped with the demo.

Deliberately reproduces the reported situation:

* journal_mode = WAL
* auto_vacuum  = NONE   (no automatic shrink)
* old log rows deleted, so `PRAGMA freelist_count` is well above zero
  and the file is much larger than its live content.

Run:  python3 scripts/make_sample_db.py [out_dir]
"""
from __future__ import annotations

import json
import os
import random
import sqlite3
import sys
import time


def build(out_dir: str) -> dict:
    os.makedirs(out_dir, exist_ok=True)
    for suffix in ("", "-wal", "-shm", "-journal", ".next", ".init"):
        path = os.path.join(out_dir, "logs.db" + suffix)
        if os.path.exists(path):
            os.remove(path)
    db = os.path.join(out_dir, "logs.db")
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("PRAGMA page_size=4096")
    conn.execute("PRAGMA auto_vacuum=NONE")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.executescript(
        """
        CREATE TABLE logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id TEXT NOT NULL UNIQUE,
            ts REAL NOT NULL,
            level TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT '',
            message TEXT NOT NULL,
            meta TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX ix_logs_ts ON logs(ts);
        CREATE INDEX ix_logs_level_ts ON logs(level, ts);
        CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        """
    )
    conn.execute("PRAGMA application_id=1280071503")  # 0x4C4F474F
    conn.execute("PRAGMA user_version=1")

    rng = random.Random(20261203)
    now = time.time()
    levels = ["DEBUG", "INFO", "INFO", "INFO", "WARN", "ERROR"]
    sources = ["gateway", "auth", "billing", "worker", "cron"]
    total = 6000
    for i in range(total):
        ts = now - (total - i) * 37.0
        msg = "request handled path=/api/v%d payload=%s" % (
            i % 7,
            "x" * rng.randint(180, 420),
        )
        conn.execute(
            "INSERT INTO logs(request_id, ts, level, source, message, meta) VALUES(?,?,?,?,?,?)",
            (
                f"seed-{i:06d}",
                ts,
                levels[i % len(levels)],
                sources[i % len(sources)],
                msg,
                json.dumps({"node": f"n{i % 5}", "latency_ms": i % 900}),
            ),
        )
    conn.execute("INSERT INTO meta(key, value) VALUES('note', 'sample: WAL, auto_vacuum=NONE, free pages present')")

    # Simulate the original incident: old deployment logs deleted, file not shrunk.
    conn.execute("DELETE FROM logs WHERE id <= 5200")
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    info = {
        "rows": conn.execute("SELECT count(*) FROM logs").fetchone()[0],
        "page_count": conn.execute("PRAGMA page_count").fetchone()[0],
        "freelist_count": conn.execute("PRAGMA freelist_count").fetchone()[0],
        "journal_mode": conn.execute("PRAGMA journal_mode").fetchone()[0],
        "auto_vacuum": conn.execute("PRAGMA auto_vacuum").fetchone()[0],
    }
    conn.close()

    with open(os.path.join(out_dir, "state.json"), "w", encoding="utf-8") as fh:
        json.dump({"active_db": "logs.db", "created_by": "make_sample_db.py"}, fh, indent=2, sort_keys=True)
    info["main_bytes"] = os.path.getsize(db)
    info["wal_bytes"] = os.path.getsize(db + "-wal") if os.path.exists(db + "-wal") else 0
    return info


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "..", "sample")
    info = build(os.path.abspath(target))
    print(json.dumps(info, indent=2))
