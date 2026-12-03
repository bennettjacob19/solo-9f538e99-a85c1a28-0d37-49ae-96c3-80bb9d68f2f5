#!/usr/bin/env python3
"""Seed/repair the data directory on container start, then serve the web UI.

Keeping this in one entry point means a fresh container with a mounted volume
behaves the same as one started from the shipped sample data.
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from logops.db import LogStore  # noqa: E402
from logops.web import main  # noqa: E402


def bootstrap() -> None:
    data_dir = os.environ.get("LOGOPS_DATA_DIR", "/data")
    os.makedirs(data_dir, exist_ok=True)
    db_path = os.path.join(data_dir, "logs.db")
    seed = os.environ.get("LOGOPS_SEED_DB")
    if not os.path.exists(db_path) and seed and os.path.exists(seed):
        # First start on an empty volume: copy the pre-built sample, which
        # already has WAL mode, auto_vacuum=NONE and free pages to reclaim.
        import shutil

        for suffix in ("", "-wal", "-shm"):
            src = seed + suffix
            if os.path.exists(src):
                shutil.copy2(src, db_path + suffix)
        print(f"[entrypoint] seeded {db_path} from {seed}", flush=True)
    store = LogStore(data_dir)  # creates/validates if still missing
    store.start()
    store.stop()


if __name__ == "__main__":
    bootstrap()
    main()
