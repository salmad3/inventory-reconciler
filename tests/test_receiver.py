"""The service uses the same durable history as operator audits."""

import io
import json
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from inventory_core.claims import _stage, conflicts
from inventory_core.postgres import PairConnectTimeout, classify
from inventory_core.receiver import (
    Denied,
    Unavailable,
    _startup_check,
    admin,
    handle,
    main,
    receive,
    stream_reviews,
    worker,
)
from inventory_core.storage import StoreFault
from inventory_core.values import Invalid
from tests.cases import ident, review

PIN = "9e" * 32
PARTNER = ident(120)
MESSAGE = ident(99)


def provision(path, obj):
    path.write_text(json.dumps(obj))
    path.chmod(0o600)


class StartupChecks(TestCase):
    def test_check_restricts_its_diagnostics_to_known_categories(self):
        for cause, expected in (
            ("database_connection", "database_connection\n"),
            ("standby_guard", "standby_guard\n"),
            ("private\nprimary_guard", ""),
        ):
            with (
                self.subTest(cause=cause),
                patch.object(sys, "argv", ["receiver", "check", "."]),
                patch(
                    "inventory_core.receiver._startup_check",
                    side_effect=StoreFault(cause),
                ),
                redirect_stderr(io.StringIO()) as err,
            ):
                self.assertEqual(main(), 1)
                self.assertEqual(err.getvalue(), expected)

    def test_only_consecutive_handshake_timeouts_get_one_last_attempt(self):
        cfg = {"primary": "first"}
        slow = PairConnectTimeout()
        connection = StoreFault("database_connection")
        for causes, after, expected in (
            ([slow, slow, slow], cfg, 3),
            ([connection, slow], cfg, 2),
            ([slow, connection], cfg, 2),
            ([slow, slow], {"primary": "different"}, 2),
            ([slow, StoreFault("standby_guard")], cfg, 2),
        ):
            probe = Mock(side_effect=causes)
            with (
                patch(
                    "inventory_core.receiver.database_config",
                    side_effect=[cfg, cfg, after],
                ),
                patch("inventory_core.receiver.time.sleep"),
                self.assertRaises(StoreFault),
            ):
                _startup_check(None, probe)
            self.assertEqual(probe.call_count, expected)

    def test_late_preflight_cannot_start_another_handshake(self):
        probe = Mock(side_effect=PairConnectTimeout())
        with (
            patch(
                "inventory_core.receiver.database_config",
                return_value={"primary": "first"},
            ),
            patch("inventory_core.receiver.time") as clock,
            self.assertRaises(PairConnectTimeout),
        ):
            clock.monotonic.side_effect = [0, 2, 2.15, 5, 8]
            _startup_check(None, probe)
        self.assertEqual(probe.call_count, 2)

    def test_transient_probe_retries_once_on_the_same_pair(self):
        cfg = {"primary": "first"}
        for cause in ("database_connection", "database_starting"):
            probe = Mock(side_effect=[StoreFault(cause), {"status": 200}])
            with (
                patch("inventory_core.receiver.database_config", return_value=cfg),
                patch("inventory_core.receiver.time.sleep") as pause,
            ):
                self.assertEqual(_startup_check(None, probe), {"status": 200})
                pause.assert_called_once()
                self.assertEqual(probe.call_count, 2)

    def test_probe_fails_closed_on_configuration_change_or_permanent_error(self):
        cfg = {"primary": "first"}
        for cause, after, attempts in (
            ("primary_guard", cfg, 1),
            ("standby_guard", cfg, 1),
            ("statement_cancelled", cfg, 1),
            ("database_connection", {"primary": "other"}, 1),
            ("database_connection", cfg, 2),
        ):
            probe = Mock(side_effect=StoreFault(cause))
            with (
                self.subTest(cause=cause, after=after),
                patch(
                    "inventory_core.receiver.database_config", side_effect=[cfg, after]
                ),
                patch("inventory_core.receiver.time.sleep"),
                self.assertRaises(StoreFault),
            ):
                _startup_check(None, probe)
            self.assertEqual(probe.call_count, attempts)


class Receiver(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        for d in ("registers", "partners", f"registers/{PARTNER}"):
            (self.root / d).mkdir(mode=0o700)
        self.rule = self.root / "partners" / f"{PIN}.json"
        self.reg = self.root / "registers" / PARTNER / f"{MESSAGE}.json"
        self.db = self.root / "index.db"
        self.secret = self.root / "claims.key"
        self.secret.write_text("ad" * 32 + "\n")
        self.secret.chmod(0o600)
        first, reg = review()
        self.data = json.dumps(first).encode()
        self.policy = {
            "partner": PARTNER,
            **{k: first["scope"][k] for k in ("ledger", "site", "item", "unit")},
        }
        provision(self.rule, self.policy)
        provision(self.reg, reg)
        admin(self.root, "init")

    def send(self, raw):
        return receive(self.root, PIN, MESSAGE, raw)

    def count(self):
        db = sqlite3.connect(self.db)
        try:
            return tuple(
                db.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
                for name in ("observations", "deliveries")
            )
        finally:
            db.close()

    def test_worker_classifies_storage_errors_without_driver_text(self):
        error = Exception("sensitive connection metadata")
        error.sqlstate = "40001"
        self.assertEqual(classify(error), "serialization")
        error.sqlstate = "unexpected"
        self.assertEqual(classify(error), "database_error")
        with patch(
            "inventory_core.receiver.worker", side_effect=StoreFault("serialization")
        ):
            self.assertEqual(handle(self.root, None), {"status": 503})
            self.assertEqual(
                handle(self.root, None, diagnostic=True),
                {"status": 503, "cause": "serialization"},
            )

    def test_pair_installed_between_lookup_and_write_requires_new_session(self):
        def replace_store():
            self.db.rename(self.root / "old.db")
            provision(self.root / "postgres.json", {"primary": {}})

        with (
            # Keep Session available for backend type checks during lookup.
            patch(
                "inventory_core.receiver.Session.__init__", return_value=None
            ) as session,
            self.assertRaises(Unavailable),
        ):
            receive(self.root, PIN, MESSAGE, self.data, before_write=replace_store)
        session.assert_not_called()

    def test_exact_retry_after_register_archival_and_rotation(self):
        first = self.send(self.data)
        self.assertEqual(set(first), {"status", "receipt"})
        self.assertEqual(first["status"], 201)
        info = admin(self.root, "inspect", first["receipt"])
        self.assertEqual(info["initial_result"], "consistent")
        self.reg.unlink()
        new = "cd" * 32
        self.rule.rename(self.rule.with_name(f"{new}.json"))
        with self.assertRaises(Denied):
            self.send(self.data)
        replay = receive(self.root, new, MESSAGE, self.data)
        self.assertEqual(replay, first | {"status": 200})
        self.assertEqual(
            receive(self.root, new, MESSAGE, self.data + b" "), {"status": 409}
        )
        self.assertEqual(self.count(), (2, 1))
        raw = self.db.read_bytes()
        for secret in (
            PIN,
            PARTNER,
            MESSAGE,
            "filter-12",
            "warehouse",
            "scan-11",
        ):
            self.assertNotIn(secret.encode(), raw)

    def test_staging_leaves_writer_available_and_rechecks_the_grant(self):
        def revoke(*args):
            db = sqlite3.connect(self.db, timeout=0)
            try:
                db.execute("BEGIN IMMEDIATE")
                pending = _stage(*args)
                self.rule.unlink()
                return pending
            finally:
                db.close()

        with (
            patch("inventory_core.receiver._stage", side_effect=revoke),
            self.assertRaises(Denied),
        ):
            self.send(self.data)
        self.assertEqual(self.count(), (0, 0))
        provision(self.rule, self.policy)
        self.assertEqual(self.send(self.data)["status"], 201)

    def test_no_duplicate_effect_under_racing_retries(self):
        with ThreadPoolExecutor(8) as pool:
            results = list(pool.map(self.send, [self.data, self.data + b" "] * 10))
        self.assertEqual(sum(r["status"] == 201 for r in results), 1)
        self.assertEqual(sum(r["status"] == 409 for r in results), 10)
        self.assertEqual(len({r["receipt"] for r in results if "receipt" in r}), 1)
        self.assertEqual(self.count(), (2, 1))

    def test_failure_between_audit_and_ack_rolls_back_both(self):
        db = sqlite3.connect(self.db)
        db.execute("""CREATE TRIGGER fail BEFORE INSERT ON deliveries
                      BEGIN SELECT raise(ABORT,'failure'); END""")
        db.close()
        with self.assertRaises(sqlite3.Error):
            self.send(self.data)
        self.assertEqual(self.count(), (0, 0))
        db = sqlite3.connect(self.db)
        db.execute("DROP TRIGGER fail")
        db.close()
        self.assertEqual(self.send(self.data)["status"], 201)

    def test_historical_ack_does_not_clear_a_void(self):
        first = self.send(self.data)
        second, reg = review(state="void")
        provision(self.reg.with_name(ident(100) + ".json"), reg)
        other = receive(self.root, PIN, ident(100), json.dumps(second).encode())
        self.assertEqual(set(other), {"status", "receipt"})
        self.assertEqual(
            admin(self.root, "inspect", other["receipt"])["initial_result"], "review"
        )
        self.assertEqual(self.send(self.data)["receipt"], first["receipt"])
        with patch.dict("os.environ", INVENTORY_CORE_KEY="ad" * 32):
            rows = conflicts(self.db)["conflicts"]
            self.assertEqual(len(rows), 4)
            self.assertEqual(admin(self.root, "conflicts")["conflicts"], rows)
            self.assertEqual(sum("event_void_recorded" in x["codes"] for x in rows), 2)

    def test_no_remote_self_attestation_or_foreign_scope(self):
        for key, value in (
            ("ledger", "west"),
            ("site", "south"),
            ("item", "OTHER"),
            ("unit", "carton"),
        ):
            batch = json.loads(self.data)
            batch["scope"][key] = value
            with self.assertRaises(Denied):
                self.send(json.dumps(batch).encode())
        for kw in ({"line": "line-X"}, {"event": "scan-X"}):
            with self.assertRaises(Denied):
                self.send(json.dumps(review(**kw)[0]).encode())
        with self.assertRaises(Invalid):
            self.send(
                json.dumps(json.loads(self.data) | {"register": review()[1]}).encode()
            )
        self.reg.unlink()
        with self.assertRaises(Denied):
            self.send(self.data)
        self.assertEqual(self.count(), (0, 0))

    def interrupt_writer(self):
        # Force dirty pages to disk without committing. A read-only connection
        # would otherwise hit SQLITE_READONLY_ROLLBACK on the next request.
        program = """import os,sqlite3,sys
db=sqlite3.connect(sys.argv[1])
db.execute("PRAGMA cache_size=2")
db.execute("BEGIN IMMEDIATE")
db.execute("DELETE FROM deliveries")
for i in range(2000):
    db.execute("INSERT INTO observations VALUES(?,?,?,?,0)",
               (str(i)*24,str(i),"row","revision"))
os._exit(10)
"""
        child = subprocess.run(
            [sys.executable, "-I", "-B", "-c", program, str(self.db)],
            timeout=10,
            check=False,
        )
        self.assertEqual(child.returncode, 10)
        self.assertTrue(self.db.with_name("index.db-journal").exists())

    def test_load_audit_recovers_before_reading_receipts(self):
        from gateway.load.workload import generate, uid, verify

        source = self.root / "input"
        source.mkdir(mode=0o700)
        generate(self.root, 1, 1, source)
        raw = (source / "messages").read_bytes().rstrip(b"\n")
        scope = json.loads(raw)["scope"]
        provision(
            self.rule,
            {
                "partner": uid(1000),
                **{k: scope[k] for k in ("ledger", "site", "item", "unit")},
            },
        )
        reply = receive(self.root, PIN, uid(1), raw)
        self.assertEqual(reply["status"], 201)
        provision(source / "answers", [reply["receipt"]])
        self.interrupt_writer()
        result = io.StringIO()
        with redirect_stdout(result):
            verify(self.root, 1, source)
        self.assertEqual(json.loads(result.getvalue())["acknowledged"], 1)
        self.assertEqual(self.count(), (1, 1))
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("DELETE FROM observations")
        with self.assertRaisesRegex(ValueError, "delivery verification failed"):
            verify(self.root, 1, source)

    def test_load_snapshot_rejects_duplicate_rows(self):
        from gateway.load.workload import read_index

        with closing(sqlite3.connect(":memory:")) as db:
            db.execute(
                "CREATE TABLE deliveries(token,digest,receipt,review,outcome,reasons)"
            )
            db.execute("CREATE TABLE observations(event,line,review,detail,voided)")
            db.execute("CREATE TABLE counts(slot,review)")
            db.execute("INSERT INTO counts VALUES ('one','a'), ('one','a')")
            with self.assertRaisesRegex(ValueError, "delivery verification failed"):
                read_index(db)

    def test_recover_an_interrupted_writer_before_lookup_and_preflight(self):
        first = self.send(self.data)
        for restart in (False, True):
            self.interrupt_writer()
            if restart:
                self.assertEqual(admin(self.root, "check"), {"status": 200})
            self.assertEqual(self.send(self.data), first | {"status": 200})
            self.assertEqual(self.count(), (2, 1))

    def test_existing_receipt_does_not_reserve_the_writer(self):
        first = self.send(self.data)
        for mode in ("delete", "wal"):
            if mode == "wal":
                self.assertEqual(admin(self.root, "enable-wal")["journal_mode"], mode)
            db = sqlite3.connect(self.db, timeout=0)
            try:
                self.assertEqual(db.execute("PRAGMA journal_mode").fetchone(), (mode,))
                db.execute("BEGIN IMMEDIATE")
                db.execute("DELETE FROM deliveries")
                self.assertEqual(self.send(self.data), first | {"status": 200})
                self.assertEqual(self.send(self.data + b" "), {"status": 409})
            finally:
                db.close()
        self.assertEqual(self.count(), (2, 1))

    def test_migration_requires_an_existing_verified_index(self):
        self.secret.write_text("ac" * 32)
        with self.assertRaises(Invalid):
            admin(self.root, "enable-wal")
        db = sqlite3.connect(self.db)
        try:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone(), ("delete",))
        finally:
            db.close()
        self.db.unlink()
        with self.assertRaises(FileNotFoundError):
            admin(self.root, "enable-wal")
        self.assertFalse(self.db.exists())

    def test_writer_permission_precedes_the_transaction(self):
        frame = f"{PIN} {MESSAGE}\n".encode() + self.data
        request = len(frame).to_bytes(4, "big") + frame
        for suffix in (b"", b"-"):
            sink = io.BytesIO()
            self.assertEqual(
                stream_reviews(
                    self.root, io.BytesIO(request + suffix), sink, coordinated=True
                ),
                1,
            )
            self.assertEqual(sink.getvalue(), b"write\n")
            self.assertEqual(self.count(), (0, 0))
        source = io.BytesIO(request + b"+" + request)
        sink = io.BytesIO()
        self.assertEqual(stream_reviews(self.root, source, sink, coordinated=True), 0)
        token, new, same = sink.getvalue().splitlines()
        self.assertEqual(token, b"write")
        self.assertEqual(json.loads(new)["status"], 201)
        self.assertEqual(json.loads(same)["status"], 200)
        self.assertEqual(json.loads(same)["receipt"], json.loads(new)["receipt"])

    def test_damaged_store_does_not_blame_or_consume_the_batch(self):
        def status(data):
            return handle(self.root, io.BytesIO(f"{PIN} {MESSAGE}\n".encode() + data))[
                "status"
            ]

        self.assertEqual(status(b"{"), 422)
        self.db.chmod(0o644)
        self.assertEqual(status(self.data), 503)
        self.db.chmod(0o600)
        backup = self.root / "original.db"
        self.db.rename(backup)
        self.db.touch(mode=0o600)
        self.assertEqual(status(self.data), 503)
        self.assertEqual(self.db.stat().st_size, 0)
        backup.replace(self.db)
        self.assertEqual(status(self.data), 201)
        self.assertEqual(status(self.data), 200)

    def framed(self, *rows):
        buf = bytearray([len(rows)])
        for pin, message, data in rows:
            frame = f"{pin} {message}\n".encode() + data
            buf += len(frame).to_bytes(4, "big") + frame
        return bytes(buf)

    def persistent_group(self, *rows):
        stream = io.BytesIO(self.framed(*rows) + b"+")
        out = io.BytesIO()
        self.assertEqual(
            stream_reviews(
                self.root,
                stream,
                out,
                coordinated=True,
                grouped=True,
                persist_journal=True,
            ),
            0,
        )
        permit, *answers = out.getvalue().splitlines()
        self.assertEqual(permit, b"write")
        return list(map(json.loads, answers))

    def test_reused_journal_cache_is_local_to_the_writer(self):
        from inventory_core import receiver

        def settings(db):
            return tuple(
                db.execute(f"PRAGMA {name}").fetchone()[0]
                for name in ("cache_size", "synchronous", "cache_spill")
            )

        def defaults():
            with receiver.private_connection(self.db, write=True) as db:
                return settings(db)

        original = defaults()
        index = receiver._index
        seen = []

        def capture(db, pending):
            seen.append(settings(db))
            return index(db, pending)

        with patch.object(receiver, "_index", capture):
            (result,) = self.persistent_group((PIN, MESSAGE, self.data))
        self.assertEqual(result["status"], 201)
        self.assertEqual(len(seen), 1)
        cache, sync, spill = seen[0]
        self.assertEqual(cache, -16384)
        self.assertEqual(sync, 2)
        self.assertGreater(spill, 0)
        self.assertEqual(defaults(), original)

    def test_journal_reuse_only_for_explicit_rollback_writes(self):
        journal = self.db.with_name("index.db-journal")
        self.send(self.data)
        self.assertFalse(journal.exists())
        first = None
        for n in range(2):
            message = ident(810 + n)
            provision(
                self.reg.with_name(message + ".json"), json.loads(self.reg.read_text())
            )
            row = PIN, message, self.data
            created, replayed = self.persistent_group(row, row)
            self.assertEqual([created["status"], replayed["status"]], [201, 200])
            self.assertEqual(created["receipt"], replayed["receipt"])
            info = journal.stat()
            self.assertGreater(info.st_size, 512)
            with journal.open("rb") as stream:
                self.assertEqual(stream.read(28), bytes(28))
            self.assertEqual(info.st_mode & 0o077, 0)
            if first is not None:
                self.assertEqual(info.st_ino, first)
            first = info.st_ino
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone(), ("delete",))
        self.assertEqual(self.count()[1], 3)

    def test_journal_reuse_recovers_a_crash_mid_group(self):
        first = PIN, MESSAGE, self.data
        second = PIN, ident(815), self.data
        provision(
            self.reg.with_name(second[1] + ".json"), json.loads(self.reg.read_text())
        )
        # The first member has staged a receipt. Force dirty pages out of the
        # cache and exit without running rollback or writing a reply.
        program = """import os, sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from inventory_core.receiver import Prepared, stream_reviews
write = Prepared.write
def interrupt(self, root, db):
    assert db.execute("PRAGMA synchronous").fetchone() == (2,)
    assert db.execute("PRAGMA journal_mode").fetchone() == ("persist",)
    db.execute("PRAGMA cache_size=2")
    assert write(self, root, db)["status"] == 201
    for i in range(2000):
        db.execute("INSERT INTO observations VALUES(?,?,?,?,0)",
                   (str(i)*24,str(i),"row","revision"))
    os._exit(10)
Prepared.write = interrupt
stream_reviews(Path(sys.argv[2]), sys.stdin.buffer, sys.stdout.buffer,
               grouped=True, coordinated=True, persist_journal=True)
"""
        child = subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-c",
                program,
                str(Path(__file__).resolve().parents[1]),
                str(self.root),
            ],
            input=self.framed(first, second) + b"+",
            stdout=subprocess.PIPE,
            timeout=15,
            check=False,
        )
        self.assertEqual(child.returncode, 10)
        self.assertEqual(child.stdout, b"write\n")
        self.assertGreater(self.db.with_name("index.db-journal").stat().st_size, 512)
        self.assertEqual(
            admin(self.root, "check", persist_journal=True), {"status": 200}
        )
        self.assertEqual(self.count(), (0, 0))
        created = self.persistent_group(first, second)
        self.assertEqual([row["status"] for row in created], [201, 201])
        self.assertEqual(self.count(), (2, 2))
        self.assertEqual([row["sequence"] for row in created], [1, 2])
        self.assertEqual(
            self.send(self.data), {"status": 200, "receipt": created[0]["receipt"]}
        )

    def test_journal_reuse_refuses_wal_without_migration(self):
        admin(self.root, "enable-wal")
        (result,) = self.persistent_group((PIN, MESSAGE, self.data))
        self.assertEqual(result["status"], 503)
        self.assertNotIn("receipt", result)
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone(), ("wal",))
        self.assertEqual(self.count(), (0, 0))
        self.assertEqual(self.send(self.data)["status"], 201)

    def test_journal_reuse_refuses_unsafe_sidecars(self):
        journal = self.db.with_name("index.db-journal")
        target = self.root / "unrelated"
        target.write_bytes(b"preserve")
        target.chmod(0o600)
        for kind in ("hardlink", "symlink", "permissions"):
            with self.subTest(kind=kind):
                if kind == "hardlink":
                    journal.hardlink_to(target)
                elif kind == "symlink":
                    journal.symlink_to(target)
                else:
                    journal.touch()
                    journal.chmod(0o644)
                out = io.BytesIO()
                raw = self.framed((PIN, MESSAGE, self.data))
                self.assertEqual(
                    stream_reviews(
                        self.root,
                        io.BytesIO(raw),
                        out,
                        grouped=True,
                        coordinated=True,
                        persist_journal=True,
                    ),
                    0,
                )
                self.assertNotIn(b"write", out.getvalue())
                result = json.loads(out.getvalue())
                self.assertEqual(result["status"], 503)
                self.assertNotIn("receipt", result)
                self.assertEqual(target.read_bytes(), b"preserve")
                journal.unlink()
                self.assertEqual(self.count(), (0, 0))

    def test_grouped_replies_preserve_order_and_duplicate_semantics(self):
        first = PIN, MESSAGE, self.data
        second = PIN, ident(802), self.data
        provision(
            self.reg.with_name(second[1] + ".json"), json.loads(self.reg.read_text())
        )
        group = self.framed(
            first,
            (PIN, MESSAGE, b"{"),
            second,
            first,
            ("af" * 32, MESSAGE, self.data),
            (PIN, MESSAGE, self.data + b" "),
        )
        sink = io.BytesIO()
        statements = []
        connect = sqlite3.connect

        def trace(*args, **kw):
            conn = connect(*args, **kw)
            conn.set_trace_callback(
                lambda sql: statements.append(sql) if sql == "BEGIN IMMEDIATE" else None
            )
            return conn

        with patch("sqlite3.connect", trace):
            self.assertEqual(
                stream_reviews(
                    self.root,
                    io.BytesIO(group + b"+" + self.framed(first)),
                    sink,
                    coordinated=True,
                    grouped=True,
                ),
                0,
            )
        self.assertEqual(len(statements), 1)
        permit, *answers = sink.getvalue().splitlines()
        self.assertEqual(permit, b"write")
        rows = list(map(json.loads, answers))
        self.assertEqual([r["sequence"] for r in rows], list(range(1, 8)))
        self.assertEqual(
            [r["status"] for r in rows], [201, 422, 201, 200, 403, 409, 200]
        )
        self.assertEqual(rows[0]["receipt"], rows[3]["receipt"])
        self.assertEqual(rows[0]["receipt"], rows[6]["receipt"])
        self.assertNotEqual(rows[0]["receipt"], rows[2]["receipt"])
        self.assertEqual(self.count()[1], 2)

    def test_group_identifies_only_read_failures_before_writer_reservation(self):
        raw = self.framed((PIN, MESSAGE, self.data))
        for phase, cause, expected in (
            ("_probe", "standby_guard", "standby_lookup"),
            ("_probe", "database_connection", "connection_lookup"),
            ("_probe", "primary_guard", "primary_guard"),
            ("_commit", "standby_guard", "standby_guard"),
            ("_commit", "database_connection", "database_connection"),
        ):
            out = io.BytesIO()
            with patch(
                f"inventory_core.receiver.{phase}", side_effect=StoreFault(cause)
            ):
                self.assertEqual(
                    stream_reviews(
                        self.root,
                        io.BytesIO(raw + (b"+" if phase == "_commit" else b"")),
                        out,
                        coordinated=True,
                        grouped=True,
                    ),
                    0,
                )
            *grant, response = out.getvalue().splitlines()
            self.assertEqual(grant, [] if phase == "_probe" else [b"write"])
            self.assertEqual(
                json.loads(response), {"status": 503, "cause": expected, "sequence": 1}
            )
        self.assertEqual(self.count()[1], 0)

    def test_group_reads_receipts_in_one_snapshot_before_reserving_writer(self):
        first = PIN, MESSAGE, self.data
        new = ident(809)
        provision(self.reg.with_name(new + ".json"), json.loads(self.reg.read_text()))
        original = self.send(self.data)
        self.reg.unlink()
        raw = self.framed(first, (PIN, MESSAGE, b"{"), (PIN, new, self.data), first)
        log = []
        connect = sqlite3.connect

        def trace(*args, **kwargs):
            db = connect(*args, **kwargs)
            db.set_trace_callback(
                lambda sql: (
                    log.append(sql)
                    if sql in ("BEGIN", "BEGIN IMMEDIATE", "COMMIT")
                    else None
                )
            )
            return db

        out = io.BytesIO()
        with patch("sqlite3.connect", trace):
            self.assertEqual(
                stream_reviews(
                    self.root,
                    io.BytesIO(raw + b"+"),
                    out,
                    coordinated=True,
                    grouped=True,
                ),
                0,
            )
        self.assertEqual(log, ["BEGIN", "COMMIT", "BEGIN IMMEDIATE", "COMMIT"])
        permit, *answers = out.getvalue().splitlines()
        self.assertEqual(permit, b"write")
        rows = list(map(json.loads, answers))
        self.assertEqual([r["status"] for r in rows], [200, 422, 201, 200])
        for i in (0, 3):
            self.assertEqual(rows[i]["receipt"], original["receipt"])

    def test_group_failure_rolls_back_all_new_receipts(self):
        second = ident(803)
        provision(
            self.reg.with_name(second + ".json"), json.loads(self.reg.read_text())
        )
        with closing(sqlite3.connect(self.db)) as c, c:
            c.execute("""CREATE TRIGGER fail_second BEFORE INSERT ON deliveries
                         WHEN (SELECT COUNT(*) FROM deliveries)=1
                         BEGIN SELECT RAISE(ABORT, 'test rollback'); END""")
        for persist in (False, True):
            sink = io.BytesIO()
            raw = self.framed((PIN, MESSAGE, self.data), (PIN, second, self.data))
            self.assertEqual(
                stream_reviews(
                    self.root,
                    io.BytesIO(raw + b"+"),
                    sink,
                    coordinated=True,
                    grouped=True,
                    persist_journal=persist,
                ),
                0,
            )
            rows = [json.loads(line) for line in sink.getvalue().splitlines()[1:]]
            self.assertEqual([r["status"] for r in rows], [503, 503])
            self.assertTrue(all("receipt" not in r for r in rows))
            self.assertEqual(self.count(), (0, 0))

    def test_incomplete_or_oversized_group_never_reserves_the_writer(self):
        one = (PIN, MESSAGE, self.data)
        for raw in (
            b"\x00",
            b"\x09",
            self.framed(one, one)[:-1],
            self.framed(one, (PIN, MESSAGE, b" " * 1048576)),
        ):
            out = io.BytesIO()
            self.assertEqual(
                stream_reviews(
                    self.root, io.BytesIO(raw), out, grouped=True, coordinated=True
                ),
                1,
            )
            self.assertEqual(out.getvalue(), b"")
            self.assertEqual(self.count(), (0, 0))

    def test_group_rechecks_each_grant_at_write_time(self):
        alternate = "ac" * 32
        second = ident(804)
        provision(self.rule.with_name(alternate + ".json"), self.policy)
        provision(
            self.reg.with_name(second + ".json"), json.loads(self.reg.read_text())
        )
        rule = self.rule

        class Revoked(io.BytesIO):
            def flush(self):
                if self.getvalue() == b"write\n":
                    rule.unlink()

        for other, expected in (
            ((PIN, MESSAGE, b"{"), 422),
            ((alternate, second, self.data), 201),
        ):
            with self.subTest(other=expected):
                provision(rule, self.policy)
                raw = self.framed((PIN, MESSAGE, self.data), other)
                out = Revoked()
                self.assertEqual(
                    stream_reviews(
                        self.root,
                        io.BytesIO(raw + b"+"),
                        out,
                        coordinated=True,
                        grouped=True,
                    ),
                    0,
                )
                self.assertEqual(
                    [json.loads(s)["status"] for s in out.getvalue().splitlines()[1:]],
                    [403, expected],
                )
                self.assertEqual(self.count()[1], int(expected == 201))

    def test_worker_frames_are_independent_and_bounded(self):
        def frame(pin, data):
            raw = f"{pin} {MESSAGE}\n".encode() + data
            return len(raw).to_bytes(4, "big") + raw

        valid = frame(PIN, self.data)
        frames = [
            frame(PIN, b"{"),
            valid,
            frame("aa" * 32, self.data),
            frame(PIN, self.data + b" "),
            valid,
        ]
        out = io.BytesIO()
        self.assertEqual(
            stream_reviews(self.root, io.BytesIO(b"".join(frames)), out), 0
        )
        results = [json.loads(row) for row in out.getvalue().splitlines()]
        self.assertEqual([r["sequence"] for r in results], [1, 2, 3, 4, 5])
        self.assertEqual([r["status"] for r in results], [422, 201, 403, 409, 200])
        self.assertEqual(results[1]["receipt"], results[4]["receipt"])
        for bad in (valid[:2], valid[:-1], bytes(4) + valid, b"\xff" * 4 + valid):
            out = io.BytesIO()
            self.assertEqual(stream_reviews(self.root, io.BytesIO(bad), out), 1)
            self.assertEqual(out.getvalue(), b"")
        self.assertEqual(self.count(), (2, 1))

    def test_strict_framing_and_missing_database(self):
        for prefix in ("", "../", "a" * 140, f"{PIN} ../../xx"):
            with self.assertRaises(Denied):
                worker(self.root, io.BytesIO(prefix.encode() + b"\n" + self.data))
        with self.assertRaises(Invalid):
            self.send(b'{"scope":null,"scope":null}')
        self.db.unlink()
        with self.assertRaises(FileNotFoundError):
            self.send(self.data)
        self.assertFalse(self.db.exists())

    def test_untrusted_files_and_key_change_fail_closed(self):
        self.reg.chmod(0o644)
        with self.assertRaises(Unavailable):
            self.send(self.data)
        self.reg.unlink()
        self.reg.symlink_to(self.rule)
        with self.assertRaises(OSError):
            self.send(self.data)
        self.secret.write_text("ac" * 32)
        with self.assertRaises(Unavailable):
            self.send(self.data)
        self.assertEqual(self.count(), (0, 0))
