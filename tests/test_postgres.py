"""Real transaction races on a disposable PostgreSQL cluster."""

import io
import json
import os
import shutil
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest import TestCase, skipUnless
from unittest.mock import patch

from inventory_core.postgres import DeliveryLock, RetryTransaction, Session, settings
from inventory_core.receiver import Unavailable, admin, handle, receive, stream_reviews
from inventory_core.storage import InvalidStore, StoreFault
from tests.cases import ident, review
from tests.cluster import WaitSampler, wait_for
from tests.pgstore import fresh
from tests.test_receiver import MESSAGE, PARTNER, PIN, provision


class LocalConfiguration(TestCase):
    def test_reject_remote_or_ambiguous_settings(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        expected = dict(socket=str(root), port=5432, database="reviews")
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(settings(expected), expected)
            for delta in (
                dict(socket="localhost"),
                dict(database="reviews host=localhost"),
                dict(port=True),
                dict(port=0),
                dict(port=65536),
                dict(user="other"),
                dict(password="secret"),
            ):
                with (
                    self.subTest(field=next(iter(delta))),
                    self.assertRaises(InvalidStore),
                ):
                    settings(expected | delta)
            for name in (
                "PGSERVICE",
                "PGHOSTADDR",
                "PGOPTIONS",
                "PGPASSWORD",
                "PGPASSFILE",
            ):
                with (
                    patch.dict(os.environ, {name: "override"}),
                    self.assertRaises(InvalidStore),
                ):
                    settings(expected)
            root.chmod(0o755)
            with self.assertRaises(InvalidStore):
                settings(expected)


@skipUnless(
    os.environ.get("TEST_PG_SOCKET"), "requires a disposable local PostgreSQL cluster"
)
class Postgres(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        for name in ("partners", "registers", "registers/" + PARTNER):
            (self.root / name).mkdir(mode=0o700)
        self.config = fresh()
        provision(self.root / "postgres.json", self.config)
        secret = self.root / "claims.key"
        secret.write_text("ac" * 32)
        secret.chmod(0o600)
        case, reg = review()
        self.body = json.dumps(case).encode()
        self.register(MESSAGE, reg)
        provision(
            self.root / "partners" / (PIN + ".json"),
            dict(
                partner=PARTNER,
                **{k: case["scope"][k] for k in ("ledger", "site", "item", "unit")},
            ),
        )
        admin(self.root, "init")

    def register(self, message, reg):
        provision(self.root / "registers" / PARTNER / (message + ".json"), reg)

    def send(self, pair):
        return receive(self.root, PIN, *pair)

    def test_load_audit_releases_snapshot_before_recomputing_evidence(self):
        from gateway.load import workload

        source = self.root / "input"
        source.mkdir(mode=0o700)
        workload.generate(self.root, 1, 1, source)
        provision(source / "answers", [""])
        session = self.enterContext(closing(Session(self.config)))
        session.connect()
        compact = workload.compact

        def check_closed(fields):
            self.assertTrue(session.conn is None or session.conn.closed)
            return compact(fields)

        with (
            patch.object(workload, "postgres", return_value=session),
            patch.object(workload, "compact", side_effect=check_closed) as encode,
            redirect_stdout(io.StringIO()) as result,
        ):
            workload.verify(self.root, 1, source, interrupted=True)
        encode.assert_called()
        self.assertEqual(json.loads(result.getvalue())["uncommitted"], 1)

    def test_wait_samples_distinguish_log_flushes_and_relation_growth(self):
        events = """WITH pg_stat_activity AS (
            SELECT 'reviewer' AS usename, 'active' AS state, * FROM (VALUES
                ('IO','WalSync'), ('IO','WalWrite'), ('IO','WALSync'), ('IO','WALWrite'),
                ('LWLock','WALWrite'), ('LWLock','WalWrite'), ('IO','DataFileExtend'),
                ('IO','DataFileRead'), ('IO','DataFileWrite'), ('IO','other'),
                ('Lock','relation'), ('IPC','SyncRep')
            ) AS events(wait_event_type,wait_event)
        ) """
        with closing(Session(self.config)) as session, session.transaction(False) as db:
            counts = dict(db.execute(events + WaitSampler.sql).fetchall())
        self.assertEqual(
            counts,
            dict(
                wal_io=4,
                wal_lock=2,
                extend=1,
                relation_io=2,
                other_io=1,
                lock=1,
                replica=1,
            ),
        )

    def test_provisioning_budget_does_not_apply_to_delivery(self):
        with (
            closing(Session(self.config)) as session,
            session.transaction(True, delivery=True) as db,
        ):
            limits = db.execute(
                """SELECT current_setting('statement_timeout'),
                              current_setting('lock_timeout'),
                              current_setting('synchronous_commit')"""
            ).fetchone()
            self.assertEqual(limits, ("6s", "3s", "on"))

    def test_replay_race_and_key_isolation(self):
        with ThreadPoolExecutor(4) as pool:
            responses = list(
                pool.map(
                    self.send, [(MESSAGE, self.body), (MESSAGE, self.body + b" ")] * 4
                )
            )
        self.assertEqual(
            sorted(r["status"] for r in responses), [200] * 3 + [201] + [409] * 4
        )
        self.assertEqual(len({r["receipt"] for r in responses if "receipt" in r}), 1)
        (self.root / "claims.key").write_text("ab" * 32)
        with self.assertRaises(Unavailable):
            self.send((MESSAGE, self.body))
        self.assertFalse((self.root / "index.db").exists())

    def test_concurrent_claims_do_not_both_pass(self):
        alt, reg = review(event="scan-58")
        self.register(ident(128), reg)
        gate = Barrier(2)

        def race(item):
            return receive(
                self.root, PIN, *item, before_write=lambda: gate.wait(timeout=5)
            )

        with ThreadPoolExecutor(2) as pool:
            responses = list(
                pool.map(
                    race, [(MESSAGE, self.body), (ident(128), json.dumps(alt).encode())]
                )
            )
        states = [
            admin(self.root, "inspect", r["receipt"])["initial_result"]
            for r in responses
        ]
        self.assertEqual(sorted(states), ["consistent", "review"])
        self.assertTrue(
            any(
                "line_reassigned" in item["codes"]
                for item in admin(self.root, "conflicts")["conflicts"]
            )
        )

    def test_history_matches_sqlite_after_reassignment_and_void(self):
        other = Path(self.enterContext(TemporaryDirectory()))
        shutil.copytree(
            self.root,
            other,
            dirs_exist_ok=True,
            ignore=shutil.ignore_patterns("postgres.json"),
        )
        admin(other, "init")
        cases = [
            review(state="void"),
            review(),
            review(line="out-84"),
            review(event="scan-20"),
            review(site="south"),
            review(line="out-86", event="scan-21"),
            review(ledger="separate"),
            review(ledger="another"),
        ]
        for i, (evidence, reg) in enumerate(cases):
            with self.subTest(index=i):
                message = ident(450 + i)
                observed = []
                for root in (self.root, other):
                    grant = {
                        k: reg["scope"][k] for k in ("ledger", "site", "item", "unit")
                    }
                    provision(
                        root / "partners" / (PIN + ".json"),
                        grant | {"partner": PARTNER},
                    )
                    provision(root / "registers" / PARTNER / (message + ".json"), reg)
                    response = receive(
                        root, PIN, message, json.dumps(evidence).encode()
                    )
                    saved = admin(root, "inspect", response["receipt"])
                    del saved["received_utc"]
                    observed.append((response, saved, admin(root, "conflicts")))
                self.assertEqual(*observed)
                codes = observed[0][1]["initial_codes"]
                if i in (1, 2):
                    self.assertIn("event_void_recorded", codes)
                if i >= 6:
                    self.assertEqual(codes, [])

    def grow_index(self):
        # Grow a real B-tree without assuming a server block size or fill factor.
        with closing(Session(self.config)) as s, s.transaction(True):
            self.assertTrue(s.starting())
            s.execute(
                """INSERT INTO deliveries(token,digest,receipt,review,outcome,reasons)
                    SELECT lpad(i::text,64,'0'),'test',i::text,'test','test','[]'
                    FROM generate_series(1,8192) i"""
            )
            self.assertFalse(s.starting())
        return 8192

    def test_startup_orders_writes_before_taking_a_snapshot(self):
        with (
            closing(Session(self.config)) as first,
            closing(Session(self.config)) as second,
            ThreadPoolExecutor(1) as pool,
        ):
            pid = second.connect().info.backend_pid
            with first.transaction(True, delivery=True, lock=DeliveryLock.ORDERED):
                waiting = pool.submit(
                    receive, self.root, PIN, MESSAGE, self.body, session=second
                )
                wait_for(
                    lambda: first.conn.execute(
                        "SELECT pg_backend_pid()=ANY(pg_blocking_pids(%s))", (pid,)
                    ).fetchone()[0],
                    seconds=2,
                )
            result = waiting.result(3)
            self.assertEqual(result["status"], 201)
            self.assertEqual(self.send((MESSAGE, self.body)), result | {"status": 200})

    def test_retry_lock_does_not_block_an_unrelated_delivery(self):
        self.grow_index()
        with (
            closing(Session(self.config)) as slow,
            closing(Session(self.config)) as peer,
        ):
            peer.connect().execute("SET lock_timeout='100ms'")
            raw = f"{PIN} {MESSAGE}\n".encode() + self.body
            with slow.transaction(True, delivery=True, lock=DeliveryLock.ORDERED):
                response = handle(
                    self.root, io.BytesIO(raw), session=peer, diagnostic=True
                )
                self.assertEqual(response["status"], 201, response)
            self.assertEqual(
                self.send((MESSAGE, self.body)), response | {"status": 200}
            )

    def test_retries_serialize_while_ordinary_writes_and_receipt_reads_proceed(self):
        with (
            closing(Session(self.config)) as writer,
            closing(Session(self.config)) as retry,
            closing(Session(self.config)) as peer,
            ThreadPoolExecutor(1) as pool,
        ):
            pid = retry.connect().info.backend_pid

            def read_after_wait():
                with retry.transaction(
                    True, delivery=True, lock=DeliveryLock.ORDERED
                ) as db:
                    return db.execute("SELECT count(*) FROM counts").fetchone()

            with writer.transaction(True, delivery=True, lock=DeliveryLock.ORDERED):
                writer.execute("INSERT INTO counts VALUES ('a','b','c')")
                future = pool.submit(read_after_wait)
                wait_for(
                    lambda: (
                        peer.connect()
                        .execute(
                            "SELECT %s=ANY(pg_blocking_pids(%s))",
                            (writer.conn.info.backend_pid, pid),
                        )
                        .fetchone()[0]
                    ),
                    seconds=2,
                )
                # Even a queued second retry must let ordinary writers through.
                peer.connect().execute("SET lock_timeout='100ms'")
                with peer.transaction(True, delivery=True):
                    peer.execute("INSERT INTO counts VALUES ('d','e','f')")
                with peer.transaction(False, delivery=True):
                    self.assertEqual(
                        peer.execute("SELECT count(*) FROM counts").fetchone(), (1,)
                    )
            self.assertEqual(future.result(3), (2,))

    def test_rolled_back_delivery_retries_before_reusing_any_work(self):
        prior = self.grow_index()
        with closing(Session(self.config)) as session:
            original = session.execute
            attempts = []

            def conflict(sql, args=()):
                result = original(sql, args)
                if "INSERT INTO deliveries" in sql:
                    attempts.append(
                        session.conn.execute(
                            "SELECT mode FROM pg_locks WHERE relation='inventory.deliveries'::regclass "
                            "AND pid=pg_backend_pid() AND mode='ShareUpdateExclusiveLock'"
                        ).fetchone()
                        is not None
                    )
                    if len(attempts) <= 2:
                        raise RetryTransaction("serialization")
                return result

            with patch.object(session, "execute", conflict):
                receipt = receive(self.root, PIN, MESSAGE, self.body, session=session)
            self.assertEqual(attempts, [False, False, True])
            self.assertEqual(session.retries, 2)
            self.assertEqual(self.send((MESSAGE, self.body)), receipt | {"status": 200})
            self.assertEqual(
                session.execute("SELECT count(*) FROM deliveries").fetchone(),
                (prior + 1,),
            )

    def test_fifth_attempt_excludes_a_writer_that_changed_every_snapshot(self):
        prior = self.grow_index()
        with (
            closing(Session(self.config)) as receiver,
            closing(Session(self.config)) as peer,
        ):
            peer.connect().execute("SET lock_timeout='75ms'")
            execute = receiver.execute
            conflicts = []

            def contend(sql, args=()):
                result = execute(sql, args)
                if "INSERT INTO deliveries" in sql:
                    # Commit a real row version after the receiver's snapshot.
                    # Updating that same row now must abort the stale transaction.
                    touch = "UPDATE deliveries SET digest=digest WHERE token=?"
                    key = ("1".zfill(64),)
                    try:
                        with peer.transaction(True, delivery=True):
                            self.assertEqual(peer.execute(touch, key).rowcount, 1)
                    except StoreFault as exc:
                        self.assertEqual(exc.cause, "delivery_lock_timeout")
                        with peer.transaction(False, delivery=True):
                            self.assertEqual(
                                peer.execute(
                                    "SELECT count(*) FROM deliveries"
                                ).fetchone(),
                                (prior,),
                            )
                        conflicts.append(False)
                    else:
                        conflicts.append(True)
                        execute(touch, key)
                return result

            with patch.object(receiver, "execute", contend):
                result = receive(self.root, PIN, MESSAGE, self.body, session=receiver)
            self.assertEqual(conflicts, [True, True, True, True, False])
            self.assertEqual(receiver.retries, 4)
            self.assertEqual(result["status"], 201)
            self.assertEqual(self.send((MESSAGE, self.body)), result | {"status": 200})
            self.assertEqual(
                receiver.execute("SELECT count(*) FROM deliveries").fetchone(),
                (prior + 1,),
            )

    def test_mixed_retry_causes_do_not_exclude_ordinary_writers(self):
        self.grow_index()
        with closing(Session(self.config)) as s:
            execute = s.execute
            attempts = 0

            def conflict(sql, args=()):
                nonlocal attempts
                result = execute(sql, args)
                if "INSERT INTO deliveries" in sql:
                    modes = execute(
                        "SELECT mode FROM pg_locks WHERE relation='inventory.deliveries'::regclass "
                        "AND pid=pg_backend_pid() AND granted"
                    ).fetchall()
                    self.assertNotIn(("ShareRowExclusiveLock",), modes)
                    attempts += 1
                    if attempts <= 4:
                        raise RetryTransaction(
                            "deadlock" if attempts == 3 else "serialization"
                        )
                return result

            with patch.object(s, "execute", conflict):
                result = receive(self.root, PIN, MESSAGE, self.body, session=s)
            self.assertEqual(attempts, 5)
            self.assertEqual(result["status"], 201)
            self.assertEqual(s.retries, 4)

    def test_retry_only_after_rollback_and_recheck_grant(self):
        with (
            closing(Session(self.config)) as blocker,
            closing(Session(self.config)) as waiting,
            ThreadPoolExecutor(1) as pool,
        ):
            waiting.connect().execute("SET lock_timeout='250ms'")
            raw = f"{PIN} {MESSAGE}\n".encode() + self.body
            grant = self.root / "partners" / (PIN + ".json")
            allowed = grant.read_bytes()
            for revoke in (True, False):
                waiting.lock_waits.clear()
                with blocker.transaction(True):
                    blocker.execute(
                        "LOCK TABLE inventory.deliveries IN SHARE ROW EXCLUSIVE MODE"
                    )
                    result = pool.submit(
                        handle, self.root, io.BytesIO(raw), session=waiting
                    )
                    wait_for(lambda: bool(waiting.lock_waits), 3)
                    if revoke:
                        grant.unlink()
                self.assertEqual(result.result(3)["status"], 403 if revoke else 201)
                self.assertEqual(waiting.lock_waits, {"ORDERED": 1})
                self.assertEqual(waiting.retries, 0)
                self.assertEqual(
                    blocker.execute("SELECT count(*) FROM deliveries").fetchone(),
                    (0 if revoke else 1,),
                )
                if revoke:
                    grant.write_bytes(allowed)
                    grant.chmod(0o600)

    def test_row_lock_failure_never_restarts_the_review(self):
        with closing(Session(self.config)) as waiting:
            original = waiting.execute
            attempts = 0

            def timeout(sql, args=()):
                nonlocal attempts
                if "INSERT INTO deliveries" in sql:
                    attempts += 1
                    original(
                        "DO $$ BEGIN RAISE EXCEPTION 'late lock' USING ERRCODE = '55P03'; END $$"
                    )
                return original(sql, args)

            raw = f"{PIN} {MESSAGE}\n".encode() + self.body
            with patch.object(waiting, "execute", timeout):
                answer = handle(
                    self.root, io.BytesIO(raw), session=waiting, diagnostic=True
                )
            self.assertEqual(answer, {"status": 503, "cause": "lock_timeout"})
            self.assertEqual((attempts, waiting.lock_waits), (1, {}))
            self.assertEqual(
                waiting.connect().execute("SELECT count(*) FROM deliveries").fetchone(),
                (0,),
            )

    def test_delivery_lock_timeout_leaves_the_original_id_available(self):
        with (
            closing(Session(self.config)) as blocker,
            closing(Session(self.config)) as waiting,
        ):
            waiting.connect().execute("SET lock_timeout='50ms'")
            raw = f"{PIN} {MESSAGE}\n".encode() + self.body
            with blocker.transaction(True):
                blocker.execute(
                    "LOCK TABLE inventory.deliveries IN SHARE ROW EXCLUSIVE MODE"
                )
                answer = handle(
                    self.root, io.BytesIO(raw), session=waiting, diagnostic=True
                )
                self.assertEqual(
                    answer, {"status": 503, "cause": "delivery_lock_timeout"}
                )
                self.assertEqual(waiting.lock_waits, {"ORDERED": 2})
                self.assertEqual(
                    blocker.execute("SELECT count(*) FROM deliveries").fetchone(), (0,)
                )
            self.assertEqual(
                handle(self.root, io.BytesIO(raw), session=waiting)["status"], 201
            )

    def test_lock_retry_must_fit_and_counts_reset_after_refusal(self):
        with (
            closing(Session(self.config)) as blocker,
            closing(Session(self.config)) as worker,
        ):
            worker.connect().execute("SET lock_timeout='50ms'")
            raw = f"{PIN} {MESSAGE}\n".encode() + self.body
            frame = len(raw).to_bytes(4, "big") + raw

            def run_frame():
                output = io.BytesIO()
                self.assertEqual(
                    stream_reviews(
                        self.root, io.BytesIO(frame), output, session=worker
                    ),
                    0,
                )
                return json.loads(output.getvalue())

            with blocker.transaction(True):
                blocker.execute(
                    "LOCK TABLE inventory.deliveries IN SHARE ROW EXCLUSIVE MODE"
                )
                with patch("inventory_core.receiver.time") as clock:
                    clock.monotonic.side_effect = (10, 15)
                    self.assertEqual(
                        run_frame(),
                        {
                            "sequence": 1,
                            "status": 503,
                            "cause": "delivery_lock_timeout",
                            "lock_waits": {"ORDERED": 1},
                        },
                    )
            saved = run_frame()
            self.assertEqual(saved["status"], 201)
            self.assertNotIn("lock_waits", saved)
            self.assertEqual(run_frame()["receipt"], saved["receipt"])

    def test_retry_budget_and_category_reset_between_worker_frames(self):
        with closing(Session(self.config)) as session:
            original = session.execute
            blocked = 0

            def conflict(sql, args=()):
                nonlocal blocked
                result = original(sql, args)
                if "INSERT INTO deliveries" in sql and blocked < 5:
                    blocked += 1
                    original(
                        "DO $$ BEGIN RAISE EXCEPTION 'private detail' USING ERRCODE = '40001'; END $$"
                    )
                return result

            raw = f"{PIN} {MESSAGE}\n".encode() + self.body
            frame = len(raw).to_bytes(4, "big") + raw
            output = io.BytesIO()
            delays = []

            def record_delay(seconds):
                self.assertEqual(session.conn.info.transaction_status.name, "IDLE")
                delays.append(round(seconds * 1000))

            with (
                patch.object(session, "execute", conflict),
                patch(
                    "inventory_core.receiver.random.uniform",
                    side_effect=[0.5, 1.5, 0.5, 1.5],
                ),
                patch("inventory_core.receiver.time.sleep", side_effect=record_delay),
            ):
                self.assertEqual(
                    stream_reviews(
                        self.root, io.BytesIO(frame * 2), output, session=session
                    ),
                    0,
                )
            self.assertEqual(delays, [1, 12, 16, 192])
            failed, saved = map(json.loads, output.getvalue().splitlines())
            self.assertEqual(
                failed,
                {"status": 503, "cause": "serialization", "retries": 4, "sequence": 1},
            )
            self.assertEqual(set(saved), {"status", "sequence", "receipt"})
            self.assertEqual((saved["status"], saved["sequence"]), (201, 2))
            self.assertEqual(
                session.execute("SELECT count(*) FROM deliveries").fetchone(), (1,)
            )

    def test_plan_settings_end_with_the_transaction(self):
        with closing(Session(self.config)) as session:
            with session.transaction(True) as db:
                previous = db.execute("SHOW enable_seqscan").fetchone()
                plan = db.execute("SHOW enable_bitmapscan").fetchone()
                db.focus_on_indexes()
                self.assertEqual(db.execute("SHOW enable_seqscan").fetchone(), ("off",))
                self.assertEqual(
                    db.execute("SHOW enable_bitmapscan").fetchone(),
                    ("off",),
                )
            with session.transaction(False) as db:
                self.assertEqual(db.execute("SHOW enable_seqscan").fetchone(), previous)
                self.assertEqual(db.execute("SHOW enable_bitmapscan").fetchone(), plan)

    def test_worker_refuses_store_switch(self):
        with closing(Session(self.config)) as session:
            saved = receive(self.root, PIN, MESSAGE, self.body, session=session)
            config_file = self.root / "postgres.json"
            provision(config_file, self.config | {"database": "other"})
            with self.assertRaises(Unavailable):
                receive(self.root, PIN, MESSAGE, self.body, session=session)
            config_file.unlink()
            with self.assertRaises(Unavailable):
                receive(self.root, PIN, MESSAGE, self.body, session=session)
            self.assertFalse((self.root / "index.db").exists())
            provision(config_file, self.config)
            self.assertEqual(
                receive(self.root, PIN, MESSAGE, self.body, session=session),
                saved | {"status": 200},
            )

    def test_rollback_and_recovery(self):
        with closing(Session(self.config)) as s:
            conn = s.connect()
            conn.execute("ALTER TABLE deliveries ADD CONSTRAINT blocked CHECK(false)")
            with self.assertRaises(InvalidStore):
                self.send((MESSAGE, self.body))
            self.assertEqual(
                conn.execute("SELECT count(*) FROM observations").fetchone(), (0,)
            )
            conn.execute("ALTER TABLE deliveries DROP CONSTRAINT blocked")
        self.assertEqual(self.send((MESSAGE, self.body))["status"], 201)
        with self.assertRaises(Unavailable):
            admin(self.root, "enable-wal")
        with self.assertRaises(Unavailable):
            admin(self.root, "check", persist_journal=True)
        (self.root / "index.db").touch()
        with self.assertRaises(Unavailable):
            admin(self.root, "check")

    def test_reconnect_after_backend_loss(self):
        with closing(Session(self.config)) as session:
            saved = receive(self.root, PIN, MESSAGE, self.body, session=session)
            with closing(Session(self.config)) as other:
                other.connect().execute(
                    "SELECT pg_terminate_backend(%s,3000)",
                    (session.connect().info.backend_pid,),
                )
            with self.assertRaises(InvalidStore):
                receive(self.root, PIN, MESSAGE, self.body, session=session)
            replay = receive(self.root, PIN, MESSAGE, self.body, session=session)
            self.assertEqual(replay, saved | {"status": 200})
