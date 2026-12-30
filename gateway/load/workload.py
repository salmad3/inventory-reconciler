"""Prepare disposable counts and check the delivery index against the source bytes."""

import hashlib
import hmac
import json
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID


def uid(n):
    return str(UUID(int=n))


def compact(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":")).encode()


def size(i):
    for every, n in ((500, 1800), (100, 300), (10, 16)):
        if i % every == 0:
            return n
    return 1


def stamp(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.000000000Z")


def generate(root, count, peers, source):
    with (source / "messages").open("xb") as stream:
        for i in range(1, count + 1):
            client = (i - 1) % peers
            begin = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=i)
            scope = dict(
                ledger="load",
                site=uid(2000 + client),
                item="filter-12",
                unit="box",
                start=stamp(begin),
                end=stamp(begin + timedelta(minutes=1)),
            )
            expected, records = [], []
            total = 0
            for j in range(size(i)):
                # Some sites report the same scan against different register lines.
                prior = i - 1 if j == 0 and i % 23 == 0 else i
                state = "void" if j == 0 and i % 37 == 0 else "posted"
                delta = 3 if j % 2 == 0 else -2
                line = dict(
                    line=f"row-{i}-{j}", event=f"scan-{prior}-{j}", delta=str(delta)
                )
                expected.append(line)
                records.append(line | dict(state=state, at=scope["start"]))
                if state == "posted":
                    total += delta
            message = compact(dict(scope=scope, records=records, counted=str(total)))
            register = compact(dict(scope=scope, opening="0", expected=expected))
            if max(len(message), len(register)) > 1 << 20:
                raise ValueError("fixture exceeds limit")
            stream.write(message + b"\n")
            directory = root / "registers" / uid(1000 + client)
            directory.mkdir(mode=0o700, exist_ok=True)
            with (directory / (uid(i) + ".json")).open("xb") as handle:
                handle.write(register)
                Path(handle.name).chmod(0o600)


def postgres(root):
    from inventory_core.postgres import Session

    return Session(json.loads((root / "postgres.json").read_bytes()))


def block_writer(root):
    start = time.monotonic_ns()
    if (root / "postgres.json").exists():
        with closing(postgres(root)) as session, session.transaction(True) as db:
            db.execute("LOCK TABLE deliveries IN EXCLUSIVE MODE")
            locked = time.monotonic_ns()
            time.sleep(5)
    else:
        # Give a busy writer time to finish. A failed injection still fails
        # the drill, even when the receiver delivered every review.
        with closing(sqlite3.connect(root / "index.db", timeout=12)) as db:
            db.execute("BEGIN IMMEDIATE")
            locked = time.monotonic_ns()
            time.sleep(5)
    print((locked - start) // 1000, (time.monotonic_ns() - locked) // 1000)


def ensure(ok):
    if not ok:
        raise ValueError("delivery verification failed")


def read_index(db):
    def unique(cursor):
        items = set()
        for item in cursor:
            ensure(item not in items)
            items.add(item)
        return items

    ledger = {}
    for token, digest, receipt, review, outcome, reasons in db.execute(
        "SELECT token,digest,receipt,review,outcome,reasons FROM deliveries"
    ):
        ensure(token not in ledger)
        ledger[token] = digest, receipt, review, outcome, set(json.loads(reasons))
    rows = unique(
        db.execute("SELECT event,line,review,detail,voided FROM observations")
    )
    slots = unique(db.execute("SELECT slot,review FROM counts"))
    return ledger, rows, slots


def snapshot(root):
    # Rebuilding the source evidence can exceed the idle transaction timeout.
    # Read the related tables together, then release the database first.
    from inventory_core.receiver import admin

    if (root / "postgres.json").exists():
        with closing(postgres(root)) as session, session.transaction(False) as db:
            return read_index(db)
    # A killed writer may leave a hot rollback journal. Use the same
    # recovery check as startup before opening the independent reader.
    ensure(admin(root, "check") == {"status": 200})
    with closing(
        sqlite3.connect((root / "index.db").as_uri() + "?mode=ro", uri=True)
    ) as db:
        db.execute("BEGIN")
        ensure(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)])
        return read_index(db)


def verify(root, peers, source, *, interrupted=False):
    from inventory_core.receiver import admin

    key = bytes.fromhex((root / "claims.key").read_text().strip())

    def tag(*fields):
        return hmac.digest(key, b"inventory-v1\0" + compact(fields), "sha256").hex()

    ledger, rows, slots = snapshot(root)
    replies = json.loads((source / "answers").read_bytes())
    counts = Counter()
    counts["movements"] = len(rows)
    voids = set()
    events = defaultdict(set)
    outcomes = {}
    with (source / "messages").open("rb") as stream:
        for i, (line, reply) in enumerate(zip(stream, replies, strict=True), 1):
            raw = line.rstrip(b"\n")
            token = tag("delivery", uid(1000 + (i - 1) % peers), uid(i))
            # An interrupted sender uses null only beyond its durable input
            # position. A receiver row there would contradict that history.
            if interrupted and reply is None:
                ensure(token not in ledger)
                counts["source_only"] += 1
                continue
            ensure(isinstance(reply, str))
            if token not in ledger:
                ensure(not reply)
                counts["uncommitted"] += 1
                continue
            digest, receipt, rid, outcome, codes = ledger.pop(token)
            ensure(digest == tag("payload", token, hashlib.sha256(raw).hexdigest()))
            ensure(receipt == tag("ack", token, digest, rid))
            ensure(not reply or receipt == reply)
            counts["acknowledged" if reply else "uncertain_commit"] += 1
            ensure(rid not in outcomes)
            outcomes[rid] = (outcome, codes)
            data = json.loads(raw)
            slot = tag("window", data["scope"])
            ensure((slot, rid) in slots)
            slots.remove((slot, rid))
            for row in data["records"]:
                event = tag("event", "load", row["event"])
                ref = tag("line", "load", row["line"])
                void = row["state"] == "void"
                detail = tag("detail", slot, int(row["delta"]) * 10**9, row["at"])
                movement = (event, ref, rid, detail, int(void))
                ensure(movement in rows)
                rows.remove(movement)
                events[event].add(rid)
                if void:
                    voids.add(event)
                    ensure("void_event" in codes)
    ensure(not ledger and (interrupted or counts["acknowledged"] > 0))
    ensure(not rows and not slots)

    expected = set()
    allowed = defaultdict(set)
    for event, reviews in events.items():
        codes = set()
        if len(reviews) > 1:
            counts["shared_events"] += 1
            codes.update(("event_reused", "event_changed"))
            ensure(any(codes <= outcomes[r][1] for r in reviews))
        if event in voids:
            codes.add("event_void_recorded")
        if codes:
            for rid in reviews:
                expected.add((event, rid, frozenset(codes)))
                allowed[rid].update(
                    codes | ({"void_event"} if event in voids else set())
                )
    listing = admin(root, "conflicts")
    ensure(not listing["truncated"])
    actual = {
        (r["subject"], r["review"], frozenset(r["codes"])) for r in listing["conflicts"]
    }
    ensure(actual == expected)
    for rid, (outcome, codes) in outcomes.items():
        ensure(
            codes <= allowed[rid] and outcome == ("review" if codes else "consistent")
        )
    counts["void_events"] = len(voids)
    counts["conflict_rows"] = len(expected)
    print(json.dumps(counts, sort_keys=True))


if __name__ == "__main__":
    op, location, count, peers, source = sys.argv[1:]
    if op == "generate":
        generate(Path(location), int(count), int(peers), Path(source))
    elif op == "lock":
        block_writer(Path(location))
    elif op in ("verify", "interrupted"):
        verify(
            Path(location), int(peers), Path(source), interrupted=op == "interrupted"
        )
    else:
        raise ValueError("unknown operation")
