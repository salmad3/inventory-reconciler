"""Process authenticated reviews on a private gateway pipe."""

import argparse
import hashlib
import hmac
import io
import json
import os
import random
import re
import sqlite3
import stat
import sys
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

from .claims import (
    TABLES,
    Pending,
    _conflicts,
    _index,
    _initialize,
    _stage,
    _tag,
    _verify_key,
)
from .postgres import (
    DeliveryLock,
    DeliveryLockTimeout,
    PairConnectTimeout,
    RetryTransaction,
    Session,
    StandbyNotReady,
)
from .reconcile import (
    DIMENSIONS,
    MAX_ROWS,
    compare,
    dimensions,
    read_register,
    scope_of,
)
from .replication import wait_for_standby
from .storage import InvalidStore, StoreFault, private_connection, private_db
from .values import MAX_BYTES, Invalid, canonical, decode, obj, require, uid

MAX_BODY = MAX_BYTES
RETRY_BUDGET = 7.5
PIN = re.compile(r"[a-f0-9]{64}")


class Denied(Exception):
    """The connection or message is outside the operator's grant."""


class Unavailable(Exception):
    """Local state is missing, unreadable or invalid."""


def private_directory(directory):
    meta = directory.lstat()
    if (
        not stat.S_ISDIR(meta.st_mode)
        or meta.st_uid != os.geteuid()
        or meta.st_mode & 0o077
    ):
        raise Unavailable


def private_file(path, limit):
    private_directory(path.parent)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as handle:
        meta = os.fstat(fd)
        if (
            not stat.S_ISREG(meta.st_mode)
            or meta.st_nlink != 1
            or meta.st_uid != os.geteuid()
            or meta.st_mode & 0o077
        ):
            raise Unavailable
        raw = handle.read(limit + 1)
        if len(raw) > limit:
            raise Unavailable
        return raw


def secret(root):
    raw = private_file(root / "claims.key", 65).removesuffix(b"\n")
    if not re.fullmatch(rb"[0-9a-fA-F]{64}", raw):
        raise Unavailable
    return bytes.fromhex(raw.decode("ascii"))


def policy(root, pin):
    if not PIN.fullmatch(pin):
        raise Denied
    try:
        rule = obj(decode(private_file(root / "partners" / f"{pin}.json", 4096)))
        if set(rule) != {"partner", *DIMENSIONS}:
            raise Unavailable
        return uid(rule, "partner"), dimensions(rule)
    except FileNotFoundError:
        raise Denied from None
    except Invalid:
        raise Unavailable from None


def approved(root, partner, message, batch):
    directory = root / "registers"
    path = directory / partner / f"{message}.json"
    try:
        private_directory(directory)
        register = read_register(decode(private_file(path, MAX_BODY)))
    except FileNotFoundError:
        raise Denied from None
    except Invalid:
        raise Unavailable from None
    if register.scope != scope_of(batch["scope"]):
        raise Denied
    case = compare(batch, register)
    # A sender cannot claim an arbitrary identity in the operator's index.
    for line, movement in case.movements.items():
        expected = register.lines.get(line)
        if expected is None or expected.event != movement.event:
            raise Denied
    return case


def lookup(db, token, digest):
    stored = db.execute(
        "SELECT digest,receipt FROM deliveries WHERE token=?", (token,)
    ).fetchone()
    return _match(stored, digest)


def _match(stored, digest):
    if not stored:
        return None
    if not hmac.compare_digest(stored[0], digest):
        return {"status": 409}
    return {"status": 200, "receipt": stored[1]}


def verify_store(db, key):
    try:
        _verify_key(db, key)
    except Invalid:
        raise Unavailable from None


def database_config(root):
    try:
        raw = private_file(root / "postgres.json", 4096)
    except FileNotFoundError:
        return None
    if os.path.lexists(root / "index.db"):
        raise Unavailable
    try:
        return obj(decode(raw))
    except Invalid:
        raise Unavailable from None


@contextmanager
def transaction(
    root,
    *,
    write,
    create=False,
    session=None,
    administrative=False,
    lock=DeliveryLock.CONCURRENT,
    lock_deadline=None,
):
    config = database_config(root)
    if session is not None:
        if session.config != config:
            raise Unavailable
        with session.transaction(
            write, delivery=not administrative, lock=lock, lock_deadline=lock_deadline
        ) as db:
            yield db
    elif config is not None:
        # A delivery must retain both connections through the receipt check.
        # Never pick up a newly installed pair halfway through a local request.
        if "primary" in config and not administrative:
            raise Unavailable
        with (
            closing(Session(config)) as store,
            store.transaction(write, delivery=not administrative, lock=lock) as db,
        ):
            yield db
    else:
        with private_db(
            root / "index.db",
            write=write,
            recover=not write,
            create=create,
            tables=TABLES,
        ) as db:
            yield db


def receive(root, pin, message, raw, *, before_write=None, session=None):
    if session is None:
        config = database_config(root)
        if config is not None and "primary" in config:
            with closing(Session(config)) as store:
                return receive(
                    root, pin, message, raw, before_write=before_write, session=store
                )
    began = time.monotonic()
    row = _identify(root, pin, message, raw)
    (existing,), ordered = _probe(root, [row], session)
    review = row.prepare(root, session, existing, ordered)
    if not isinstance(review, Prepared):
        return review
    if before_write is not None and session is None:
        before_write()
    (result,) = _commit(root, [review], session, began)
    return review.confirm(root, session, result)


@dataclass(frozen=True, slots=True, repr=False)
class Prepared:
    pin: str
    partner: str
    grant: tuple
    key: bytes
    token: str
    digest: str
    ordered: bool
    pending: Pending | None

    def confirm(self, root, session, response, deadline=None):
        def check_grant():
            if database_config(root) != session.config or policy(root, self.pin) != (
                self.partner,
                self.grant,
            ):
                raise Unavailable

        if session is not None and session.pair is not None:
            check_grant()
            if session.confirm(self.token, self.digest, response, deadline=deadline):
                check_grant()
        return response

    def write(self, root, db):
        if policy(root, self.pin) != (self.partner, self.grant):
            raise Denied
        existing = lookup(db, self.token, self.digest)
        if existing:
            return existing
        report = _index(db, self.pending)
        receipt = _tag(self.key, "ack", self.token, self.digest, report["review_id"])
        reasons = sorted({issue["code"] for issue in report["exceptions"]})
        db.execute(
            """INSERT INTO deliveries
            (token,digest,receipt,review,outcome,reasons) VALUES(?,?,?,?,?,?)""",
            (
                self.token,
                self.digest,
                receipt,
                report["review_id"],
                report["result"],
                canonical(reasons),
            ),
        )
        return {"status": 201, "receipt": receipt}


@dataclass(frozen=True, slots=True, repr=False)
class Submission:
    pin: str
    partner: str
    grant: tuple
    key: bytes
    token: str
    digest: str
    message: str
    batch: dict

    def prepare(self, root, session, existing, ordered):
        # A retry remains valid after the operator archives its register.
        pending = None
        if existing is None:
            case = approved(root, self.partner, self.message, self.batch)
            pending = _stage(self.key, case)
        review = Prepared(
            self.pin,
            self.partner,
            self.grant,
            self.key,
            self.token,
            self.digest,
            ordered,
            pending,
        )
        if existing is not None:
            return review.confirm(root, session, existing)
        return review


def _identify(root, pin, message, raw):
    partner, grant = policy(root, pin)
    require(message == uid({"id": message}, "id"), "invalid message ID")
    require(0 < len(raw) <= MAX_BODY, "invalid batch length")
    batch = obj(decode(raw))
    scope = scope_of(batch.get("scope"))
    if dimensions(scope) != grant:
        raise Denied
    require(
        type(batch.get("records")) is list and len(batch["records"]) <= MAX_ROWS,
        "invalid record count",
    )
    key = secret(root)
    token = _tag(key, "delivery", partner, message)
    digest = _tag(key, "payload", token, hashlib.sha256(raw).hexdigest())

    return Submission(pin, partner, grant, key, token, digest, message, batch)


def _probe(root, rows, session):
    # Release the snapshot before reading registers, checking the standby
    # or waiting for a writer. The write transaction repeats each lookup.
    with transaction(root, write=False, session=session) as db:
        for key in {row.key for row in rows}:
            verify_store(db, key)
        if isinstance(db, Session) and len(rows) > 1:
            # Only the read snapshot can share results. A write can change
            # what the next occurrence of the same token should return.
            stored = db.execute(
                "SELECT token,digest,receipt FROM deliveries WHERE token=ANY(?::text[])",
                (list(dict.fromkeys(row.token for row in rows)),),
            ).fetchall()
            by_token = {token: (digest, receipt) for token, digest, receipt in stored}
            matches = [_match(by_token.get(row.token), row.digest) for row in rows]
        else:
            matches = [lookup(db, row.token, row.digest) for row in rows]
        ordered = None in matches and isinstance(db, Session) and db.order_writes()
    return matches, ordered


def _require_rollback(db):
    if not isinstance(db, sqlite3.Connection) or db.execute(
        "PRAGMA main.journal_mode"
    ).fetchone() != ("delete",):
        raise Unavailable


def _commit(root, reviews, session, began, *, grouped=False, persist_journal=False):
    ordered = any(r.ordered for r in reviews)
    # Decide before the first write. Never downgrade a waiting lock. Every retry
    # rechecks the grant and redoes the entire serializable transaction.
    serializations = 0
    attempt = 0
    paired = session is not None and session.pair is not None
    lock_retries = 7 if paired else 1
    lock_deadline = None
    standby_delay = 0.05
    while True:
        lock = DeliveryLock.CONCURRENT
        if serializations == 4:
            # Ordinary writers can still invalidate an ordered retry. Reserve
            # the stronger lock for four consecutive serialization failures.
            lock = DeliveryLock.FINAL
        elif ordered or attempt >= 2:
            lock = DeliveryLock.ORDERED
        try:
            with transaction(
                root,
                write=True,
                session=session,
                lock=lock,
                lock_deadline=lock_deadline,
            ) as db:
                if persist_journal:
                    # BEGIN IMMEDIATE pins the journal mode. Select a rollback
                    # strategy on this connection only, before the first write.
                    _require_rollback(db)
                    if db.execute("PRAGMA main.journal_mode=PERSIST").fetchone() != (
                        "persist",
                    ):
                        raise Unavailable
                    # A large review touches both the line and event indexes.
                    # Give the single grouped writer room for dirty pages
                    # before commit. Keep spill enabled for larger histories.
                    db.execute("PRAGMA main.cache_size=-16384")
                # The identity table is immutable within a delivery. Check
                # each distinct key once in this snapshot, including retries.
                for key in {review.key for review in reviews}:
                    verify_store(db, key)
                if isinstance(db, Session):
                    db.focus_on_indexes()
                # Never retain a decision from a rolled-back attempt. A
                # revoked grant is detected before that review can write.
                results = []
                for review in reviews:
                    try:
                        results.append(review.write(root, db))
                    except Denied:
                        if not grouped:
                            raise
                        results.append({"status": 403})
            return results
        except StandbyNotReady:
            # No lock survives the wait. Recheck configuration, roles, grant
            # and delivery ID in the next transaction, at the same lock level.
            if (
                not grouped
                or not paired
                or not wait_for_standby(standby_delay, began + RETRY_BUDGET)
            ):
                raise
            standby_delay = min(standby_delay * 2, 0.5)
        except DeliveryLockTimeout:
            # Only a rolled-back LOCK before the snapshot qualifies. Keep
            # the same lock strength, even on the last serializable attempt.
            # A paired worker can shorten the next lock wait to the time
            # left in the original budget. Never restart the clock.
            if session is None or lock_retries == 0:
                raise
            deadline = began + RETRY_BUDGET
            if paired:
                if time.monotonic() >= deadline:
                    raise
                lock_deadline = deadline
            elif time.monotonic() + 3.0 > deadline:
                raise
            lock_retries -= 1
        except RetryTransaction as conflict:
            if conflict.cause == "serialization":
                serializations += 1
                if paired:
                    session.note_serialization()
                    ordered = True
            if attempt == 4:
                raise
            if session is not None:
                session.retries += 1
            # Sleep after rollback. Stagger writers that lost the same race.
            # Four waits centered on 2, 8, 32 and 128 ms cost at most 255 ms.
            time.sleep(random.uniform(0.5, 1.5) * 0.002 * 4**attempt)
            attempt += 1


def admin(root, action, receipt=None, *, persist_journal=False):
    if persist_journal and (action != "check" or database_config(root) is not None):
        raise Unavailable
    key = secret(root)
    path = root / "index.db"
    if action == "enable-wal":
        if database_config(root) is not None:
            raise Unavailable
        # Explicit, offline migration. Never switch an unverified index or
        # infer that a missing store should be created.
        admin(root, "check")
        with private_connection(path, write=True) as db:
            verify_store(db, key)
            if db.execute("PRAGMA journal_mode=WAL").fetchone() != ("wal",):
                raise Unavailable
            return {"status": 200, "journal_mode": "wal"}
    create = action == "init"
    with transaction(root, write=create, create=create, administrative=True) as db:
        if persist_journal:
            _require_rollback(db)
        if create:
            _initialize(db, key)
        else:
            _verify_key(db, key)
        if action == "check" and isinstance(db, Session):
            db.check_tables(TABLES)
        elif action == "check" and db.execute("PRAGMA quick_check(1)").fetchall() != [
            ("ok",)
        ]:
            raise Unavailable
        if action == "conflicts":
            return _conflicts(db)
        if action == "inspect":
            require(receipt and PIN.fullmatch(receipt), "invalid receipt")
            row = db.execute(
                "SELECT review,outcome,reasons,received_at FROM deliveries WHERE receipt=?",
                (receipt,),
            ).fetchone()
            require(row, "unknown receipt")
            return {
                "review_id": row[0],
                "initial_result": row[1],
                "initial_codes": json.loads(row[2]),
                "received_utc": row[3],
            }
        return {"status": 200}


def _read_review(stream):
    header = stream.readline(128)
    match = re.fullmatch(rb"([0-9a-f]{64}) ([a-f0-9-]{36})\n", header)
    if not match:
        raise Denied
    return match[1].decode(), match[2].decode(), stream.read(MAX_BODY + 1)


def worker(root, stream, before_write=None, session=None):
    return receive(
        root,
        *_read_review(stream),
        before_write=before_write,
        session=session,
    )


def handle(root, stream, before_write=None, session=None, *, diagnostic=False):
    return _decision(worker, root, stream, before_write, session, diagnostic=diagnostic)


def _decision(action, *args, diagnostic=True):
    def unavailable(cause):
        return {"status": 503, "cause": cause} if diagnostic else {"status": 503}

    try:
        return action(*args)
    except Denied:
        return {"status": 403}
    except StoreFault as error:
        return unavailable(error.cause)
    except InvalidStore:
        return unavailable("store_check")
    except Invalid:
        return {"status": 422}
    except (
        OSError,
        sqlite3.Error,
        Unavailable,
        ValueError,
        TypeError,
        RecursionError,
        OverflowError,
    ):
        return unavailable("local_state")


MAX_GROUP = 8


def _deliver_group(root, frames, reserve, session, *, persist_journal):
    # Resolve malformed input, denials and existing receipts independently.
    # A new delivery can only be confirmed after the entire commit succeeds.
    began = time.monotonic()

    def identify(frame):
        return _identify(root, *_read_review(io.BytesIO(frame)))

    answers = [_decision(identify, frame) for frame in frames]
    eligible = [i for i, row in enumerate(answers) if isinstance(row, Submission)]
    if not eligible:
        return answers, 0
    probe = _decision(_probe, root, [answers[i] for i in eligible], session)
    if isinstance(probe, dict):
        # Only this read-only snapshot precedes both preparation and the
        # writer permit. Never label a failed commit or receipt check this way.
        if probe.get("cause") == "standby_guard":
            probe["cause"] = "standby_lookup"
        elif probe.get("cause") == "database_connection":
            probe["cause"] = "connection_lookup"
        for i in eligible:
            answers[i] = probe.copy()
        return answers, eligible[0]
    matches, ordered = probe
    for i, existing in zip(eligible, matches, strict=True):
        answers[i] = _decision(answers[i].prepare, root, session, existing, ordered)
    fresh = [i for i, row in enumerate(answers) if isinstance(row, Prepared)]
    if not fresh:
        return answers, 0
    if reserve:
        reserve()
    reviews = [answers[i] for i in fresh]
    results = _decision(
        lambda: _commit(
            root,
            reviews,
            session,
            began,
            grouped=True,
            persist_journal=persist_journal,
        )
    )
    if isinstance(results, dict):
        # A storage failure cannot permanently reject other callers' IDs.
        failure = (
            results
            if results["status"] == 503
            else {"status": 503, "cause": "local_state"}
        )
        for i in fresh:
            answers[i] = failure.copy()
        return answers, fresh[0]
    for i, response in zip(fresh, results, strict=True):
        review = answers[i]
        if response["status"] == 403:
            answers[i] = response
        else:
            # Share the original lock retry cutoff across the entire group.
            # The gateway still enforces its independent worker deadline.
            answers[i] = _decision(
                review.confirm, root, session, response, began + RETRY_BUDGET
            )
    return answers, fresh[0]


# Read a complete group before staging anything. A broken frame ends the
# session. Only an explicitly negotiated pipe carries a one-byte count.
def stream_reviews(
    root,
    source,
    sink,
    *,
    coordinated=False,
    session=None,
    grouped=False,
    persist_journal=False,
):
    if persist_journal and (not grouped or session is not None):
        raise Unavailable

    def reserve_writer():
        sink.write(b"write\n")
        sink.flush()
        if source.read(1) != b"+":
            raise EOFError

    sequence = 0
    while prefix := source.read(1 if grouped else 4):
        count = prefix[0] if grouped else 1
        if not 1 <= count <= MAX_GROUP:
            return 1
        frames = []
        remaining = MAX_BODY
        for _ in range(count):
            size = source.read(4) if grouped else prefix
            length = int.from_bytes(size, "big")
            if len(size) != 4 or not 102 < length <= remaining + 102:
                return 1
            frame = source.read(length)
            if len(frame) != length:
                return 1
            frames.append(frame)
            remaining -= length - 102
        if session is not None:
            session.retries = 0
            session.lock_waits.clear()
        try:
            reserve = reserve_writer if coordinated else None
            if grouped:
                responses, owner = _deliver_group(
                    root, frames, reserve, session, persist_journal=persist_journal
                )
            else:
                owner = 0
                responses = [
                    handle(root, io.BytesIO(frame), reserve, session, diagnostic=True)
                ]
        except EOFError:
            return 1
        # Count transaction retries and lock waits only once per group.
        if session is not None and session.retries:
            responses[owner]["retries"] = session.retries
        if session is not None and session.lock_waits:
            responses[owner]["lock_waits"] = session.lock_waits
        for response in responses:
            sequence += 1
            sink.write(
                (canonical(response | {"sequence": sequence}) + "\n").encode("ascii")
            )
        sink.flush()
        del frame, frames, responses, response
    return 0


def _startup_check(root, check):
    """Retry only a read-only readiness check on an unchanged pair."""
    cfg = database_config(root)
    deadline = time.monotonic() + RETRY_BUDGET
    attempts = timeouts = 0
    while True:
        try:
            return check()
        except StoreFault as error:
            # The first retry covers transient connections. Allow one
            # more only if neither handshake established the pair.
            attempts += 1
            if isinstance(error, PairConnectTimeout):
                timeouts += 1
            retry = attempts == 1 or attempts == timeouts == 2
            if (
                not cfg
                or "primary" not in cfg
                or error.cause not in ("database_connection", "database_starting")
                or not retry
                or time.monotonic() + 0.15 >= deadline
            ):
                raise
            time.sleep(0.15)
            if database_config(root) != cfg or time.monotonic() >= deadline:
                raise


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "action",
        choices=[
            "init",
            "check",
            "enable-wal",
            "inspect",
            "conflicts",
            "receive",
            "stream",
            "coordinated",
        ],
    )
    p.add_argument("directory", type=Path)
    p.add_argument("--receipt")
    p.add_argument("--announce", action="store_true")
    p.add_argument("--groups", action="store_true")
    p.add_argument("--persist-journal", action="store_true")
    args = p.parse_args()
    if args.groups and args.action not in ("check", "coordinated"):
        p.error("--groups requires check or coordinated")

    if args.persist_journal and not args.groups:
        p.error("--persist-journal requires --groups")

    def announce():
        sys.stdout.buffer.write(b"groups 2\n" if args.groups else b"ready 2\n")
        sys.stdout.buffer.flush()

    if args.action == "coordinated":
        config = database_config(args.directory)
        if config is not None:
            if args.persist_journal:
                return 1
            with closing(Session(config)) as session:
                if args.announce:

                    def verify_session():
                        with transaction(
                            args.directory, write=False, session=session
                        ) as db:
                            verify_store(db, secret(args.directory))

                    _startup_check(args.directory, verify_session)
                    announce()
                return stream_reviews(
                    args.directory,
                    sys.stdin.buffer,
                    sys.stdout.buffer,
                    session=session,
                    grouped=args.groups,
                )
        # An idle handle keeps WAL state alive across short transactions.
        # No snapshot, key or authorization survives a request.
        with private_connection(args.directory / "index.db", write=True) as anchor:
            if args.persist_journal:
                _require_rollback(anchor)
            else:
                anchor.execute("PRAGMA journal_mode").fetchone()
            if args.announce:
                verify_store(anchor, secret(args.directory))
                announce()
            return stream_reviews(
                args.directory,
                sys.stdin.buffer,
                sys.stdout.buffer,
                coordinated=True,
                grouped=args.groups,
                persist_journal=args.persist_journal,
            )
    if args.action == "stream":
        return stream_reviews(args.directory, sys.stdin.buffer, sys.stdout.buffer)
    if args.action == "receive":
        result = handle(args.directory, sys.stdin.buffer)
    else:

        def run_admin():
            return admin(
                args.directory,
                args.action,
                args.receipt,
                persist_journal=args.persist_journal,
            )

        try:
            if args.action == "check":
                result = _startup_check(args.directory, run_admin)
            else:
                result = run_admin()
        except StoreFault as error:
            if args.action == "check" and isinstance(error, PairConnectTimeout):
                print("database_connect_timeout", file=sys.stderr)
            elif args.action == "check" and error.cause in (
                "database_connection",
                "database_starting",
                "database_shutdown",
                "database_error",
                "statement_cancelled",
                "lock_timeout",
                "connection_limit",
                "primary_guard",
                "standby_guard",
            ):
                print(error.cause, file=sys.stderr)
            return 1
        except (Invalid, Unavailable, OSError, sqlite3.Error):
            return 1
        if args.action == "check":
            result["protocol"] = 2
            if args.groups:
                result["group_size"] = MAX_GROUP
                if args.persist_journal:
                    result["persist_journal"] = True
    print(canonical(result))
    if args.action != "receive" and result.get("status", 200) != 200:
        return 1
    return int(bool(result.get("conflicts")))


if __name__ == "__main__":
    raise SystemExit(main())
