"""Index immutable observations across reviews without storing raw identifiers."""

import hmac
from dataclasses import dataclass

from .postgres import Session
from .reconcile import Review
from .storage import private_db, read_key
from .values import canonical, require

TABLES = {"identity", "observations", "counts", "deliveries"}
LIMIT = 10_000


def _tag(key, *fields):
    return hmac.digest(
        key, b"inventory-v1\0" + canonical(fields).encode(), "sha256"
    ).hex()


def _initialize(db, key):
    check = _tag(key, "key-check")
    if isinstance(db, Session):
        db.initialize(check)
        db.check_tables(TABLES)
    elif not db.execute("SELECT 1 FROM sqlite_schema WHERE type='table'").fetchone():
        db.execute("PRAGMA user_version=1")
        db.execute("CREATE TABLE identity (check_key TEXT PRIMARY KEY) STRICT")
        db.execute("INSERT INTO identity VALUES (?)", (check,))
        db.execute("""CREATE TABLE observations (
            event TEXT NOT NULL, line TEXT NOT NULL, review TEXT NOT NULL,
            detail TEXT NOT NULL, voided INTEGER NOT NULL CHECK(voided IN (0,1)),
            PRIMARY KEY(event,review), UNIQUE(line,review)
        ) STRICT""")
        db.execute("CREATE INDEX by_review ON observations(review)")
        db.execute("""CREATE TABLE counts (
            slot TEXT NOT NULL, review TEXT PRIMARY KEY, detail TEXT NOT NULL
        ) STRICT""")
        db.execute("CREATE INDEX by_slot ON counts(slot)")
        db.execute("""CREATE TABLE deliveries (
            token TEXT PRIMARY KEY, digest TEXT NOT NULL, receipt TEXT UNIQUE NOT NULL,
            review TEXT NOT NULL, outcome TEXT NOT NULL, reasons TEXT NOT NULL,
            received_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        ) STRICT""")
    _verify_key(db, key)


def _verify_key(db, key):
    query = (
        "SELECT version FROM identity"
        if isinstance(db, Session)
        else "PRAGMA user_version"
    )
    require(db.execute(query).fetchone() == (1,), "unsupported index version")
    require(
        db.execute("SELECT check_key FROM identity LIMIT 2").fetchall()
        == [(_tag(key, "key-check"),)],
        "unexpected index key",
    )


def _conflicts(db, *, review=None):
    # Restrict only the outer rows. Each probe must see the full history,
    # including an older void or a concurrent claimant from a different site.
    focus = "WHERE a.review=?" if review is not None else ""
    args = (review, review, LIMIT + 1) if review is not None else (LIMIT + 1,)
    items = db.execute(
        f"""
      WITH flags AS (
        SELECT a.review, a.event AS subject,
          EXISTS (SELECT 1 FROM observations b WHERE b.event=a.event AND b.voided=1) AS voided,
          EXISTS (SELECT 1 FROM observations b WHERE b.event=a.event AND b.line<>a.line) AS reused,
          EXISTS (SELECT 1 FROM observations b WHERE b.line=a.line AND b.event<>a.event) AS rebound,
          EXISTS (SELECT 1 FROM observations b WHERE b.event=a.event AND b.detail<>a.detail) AS changed,
          FALSE AS revised
        FROM observations a {focus}
        UNION ALL
        SELECT a.review,a.slot,FALSE,FALSE,FALSE,FALSE,
          EXISTS (SELECT 1 FROM counts b WHERE b.slot=a.slot AND b.detail<>a.detail)
        FROM counts a {focus}
      )
      SELECT * FROM flags WHERE voided OR reused OR rebound OR changed OR revised
      ORDER BY subject, review LIMIT ?
    """,
        args,
    ).fetchall()
    names = (
        "event_void_recorded",
        "event_reused",
        "line_reassigned",
        "event_changed",
        "window_revised",
    )
    problems = [
        {
            "review": rid,
            "subject": subject,
            "codes": [name for name, flag in zip(names, flags, strict=True) if flag],
        }
        for rid, subject, *flags in items[:LIMIT]
    ]
    return {"conflicts": problems, "truncated": len(items) > LIMIT}


@dataclass(frozen=True, slots=True)
class Pending:
    review: str
    result: dict
    observations: list[tuple[str, str, str, str, int]]
    count: tuple[str, str, str]


def _stage(key, case: Review):
    scope = case.register.scope
    ledger = scope["ledger"]
    data = case.normalized()
    rid = _tag(key, "review", data)
    slot = _tag(key, "window", scope)
    detail = _tag(key, "count", slot, data["register"], case.counted)
    observations = [
        (
            _tag(key, "event", ledger, row.event),
            _tag(key, "line", ledger, row.line),
            rid,
            _tag(key, "detail", slot, row.delta, row.at),
            int(row.state == "void"),
        )
        for row in case.movements.values()
    ]
    return Pending(rid, case.report(), sorted(observations), (slot, rid, detail))


def _index(db, pending):
    db.execute("INSERT INTO counts VALUES(?,?,?) ON CONFLICT DO NOTHING", pending.count)
    if isinstance(db, Session):
        db.insert_observations(pending.observations)
        db.focus_on_indexes()
    else:
        db.executemany(
            "INSERT INTO observations VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING",
            pending.observations,
        )
    summary = _conflicts(db, review=pending.review)
    # Never carry an exception from a rolled-back serialization attempt.
    result = pending.result.copy()
    codes = {code for row in summary["conflicts"] for code in row["codes"]}
    if codes:
        result["result"] = "review"
        result["exceptions"] = result["exceptions"] + [
            dict(code=c) for c in sorted(codes)
        ]
    return (
        result | summary | {"review_id": pending.review, "cross_review_checked": True}
    )


def conflicts(path):
    key = read_key("INVENTORY_CORE_KEY")
    with private_db(path, write=False, tables=TABLES) as db:
        _verify_key(db, key)
        summary = _conflicts(db)
    return summary | {"result": "review" if summary["conflicts"] else "consistent"}


def audit(path, case):
    key = read_key("INVENTORY_CORE_KEY")
    pending = _stage(key, case)
    with private_db(path, write=True, tables=TABLES) as db:
        _initialize(db, key)
        return _index(db, pending)
