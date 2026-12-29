"""Measure indexing and commit separately on disposable rollback databases."""

import hashlib
import json
import secrets
import sqlite3
import time
from pathlib import Path
from shutil import copy
from tempfile import TemporaryDirectory

from inventory_core.claims import Pending, _index, _initialize
from inventory_core.storage import private_connection


def tag(value):
    return hashlib.sha256(str(value).encode()).hexdigest()


def movement(i, review):
    return tag(i), tag(-i - 1), review, tag(2 * i), 0


def measure(path, pending, kib):
    with private_connection(path, write=True) as db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("PRAGMA journal_mode=PERSIST").fetchone() != ("persist",):
            raise RuntimeError("rollback journal unavailable")
        if kib:
            db.execute(f"PRAGMA cache_size=-{kib}")
        if db.execute("PRAGMA synchronous").fetchone() != (2,):
            raise RuntimeError("expected full sync")
        pages = db.execute("PRAGMA page_size").fetchone()[0]
        setting = db.execute("PRAGMA cache_size").fetchone()[0]
        before = path.stat()
        start = time.perf_counter_ns()
        _index(db, pending)
        indexed = time.perf_counter_ns()
        # Changes are direct evidence of file activity. Unchanged metadata
        # cannot establish that a filesystem performed no writes.
        after = path.stat()
        committing = time.perf_counter_ns()
        db.commit()
        finished = time.perf_counter_ns()
    with private_connection(path, write=False) as db:
        stored = db.execute(
            "SELECT * FROM observations WHERE review=? ORDER BY event",
            (pending.review,),
        ).fetchall()
        if stored != pending.observations:
            raise RuntimeError("stored movements differ from the input")
        total = db.execute("SELECT count(*) FROM observations").fetchone()[0]
    return {
        "records": len(stored),
        "observations": total,
        "page_bytes": pages,
        "cache_size": setting,
        "changed_before_commit": (before.st_mtime_ns, before.st_size)
        != (after.st_mtime_ns, after.st_size),
        "index_ms": round((indexed - start) / 1e6, 2),
        "commit_ms": round((finished - committing) / 1e6, 2),
    }


def compare_caches(history, sizes):
    with TemporaryDirectory() as root:
        seed = Path(root) / "seed"
        with private_connection(seed, write=True, create=True) as db:
            db.execute("BEGIN IMMEDIATE")
            _initialize(db, secrets.token_bytes(32))
            db.executemany(
                "INSERT INTO observations VALUES (?,?,?,?,?)",
                (movement(i, tag(i // 8)) for i in range(history)),
            )
            db.commit()
        for size in sizes:
            rid = tag(history + 90001)
            rows = sorted(movement(history + i, rid) for i in range(size))
            pending = Pending(
                rid,
                {"result": "consistent", "exceptions": []},
                rows,
                (tag(0), rid, tag(1)),
            )
            for kib in (0, 16384, 8192):
                with TemporaryDirectory(dir=root) as trial:
                    path = Path(trial) / "index.db"
                    copy(seed, path)
                    result = measure(path, pending, kib)
                    if result["observations"] != history + size:
                        raise RuntimeError("unexpected history length")
                    yield result


if __name__ == "__main__":
    for history in (20000, 60000):
        for result in compare_caches(history, (1800, 300)):
            print(
                json.dumps(
                    {"sqlite": sqlite3.sqlite_version, "history": history, **result}
                ),
                flush=True,
            )
