"""Receipt safety while WAL replay is paused and a writer is replaced."""

import io
import json
import os
import signal
import socket
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

from inventory_core.postgres import DeliveryLock, Session
from inventory_core.receiver import (
    Prepared,
    Unavailable,
    _commit,
    _startup_check,
    admin,
    handle,
    receive,
    stream_reviews,
)
from inventory_core.replication import Pair, validate
from inventory_core.storage import InvalidStore, StoreFault
from tests.cases import ident, review
from tests.cluster import Lab, WaitSampler, temporary_cluster, wait_for, wal_compression
from tests.test_receiver import MESSAGE, PARTNER, PIN, provision


class ReceiptChecks(TestCase):
    def setUp(self):
        self.primary = Mock()
        self.pair = Pair.__new__(Pair)
        self.pair.config = {
            "system_id": "1",
            "primary": {"name": "alpha", "port": 1001},
            "standby": {"name": "bravo", "port": 1002},
        }
        self.pair.replica = Mock()
        self.row = (True, "digest", "receipt", "review", "outcome", "[]", "time")
        self.primary.execute.return_value.fetchone.return_value = self.row
        self.standby = self.pair.replica.execute.return_value.fetchone
        self.standby.return_value = self.row

    def confirm(self, digest="digest", status=201):
        response = {"status": status}
        if status != 409:
            response["receipt"] = "receipt"
        self.pair.confirm(self.primary, "token", digest, response)

    def test_an_ordinary_standby_error_cannot_retry_a_write(self):
        session = Mock()
        with (
            patch(
                "inventory_core.receiver.transaction",
                side_effect=StoreFault("standby_guard"),
            ) as begin,
            self.assertRaises(StoreFault),
        ):
            _commit(None, [Mock()], session, 0, grouped=True)
        begin.assert_called_once()

    def test_one_guarded_read_per_node_for_every_result(self):
        self.confirm()
        self.confirm(status=200)
        self.confirm("changed", 409)
        for node in (self.primary, self.pair.replica):
            self.assertEqual(node.execute.call_count, 3)
            for call in node.execute.call_args_list:
                self.assertIn("review_guard.ready", call.args[0])
                self.assertIn("inventory.deliveries", call.args[0])
                self.assertIn("token", call.args[1])
        with self.assertRaises(InvalidStore):
            self.confirm("digest", 409)
        with self.assertRaises(InvalidStore):
            self.confirm("changed", 200)

    def test_only_a_standby_guard_can_delay_confirmation(self):
        for cause in ("database_connection", "primary_guard", "replica_mismatch"):
            with (
                self.subTest(cause=cause),
                patch.object(
                    self.pair, "confirm", side_effect=StoreFault(cause)
                ) as read,
                patch("inventory_core.replication.time") as clock,
            ):
                clock.monotonic.return_value = 0.0
                with self.assertRaises(StoreFault) as caught:
                    self.pair.confirm_group(self.primary, "token", "digest", {}, 7.5)
                self.assertEqual(caught.exception.cause, cause)
                read.assert_called_once()
                clock.sleep.assert_not_called()

    def test_standby_wait_does_not_reset_or_retry_past_deadline(self):
        self.standby.return_value = (False,) + (None,) * 6
        with patch("inventory_core.replication.time") as clock:
            clock.monotonic.side_effect = [1.0, 9.0]
            with self.assertRaises(StoreFault) as caught:
                self.pair.confirm_group(self.primary, "token", "digest", {}, 7.5)
            self.assertEqual(caught.exception.cause, "standby_guard")
            self.standby.assert_called_once()
            clock.sleep.assert_called_once()
            clock.monotonic.side_effect = [8.0]
            with self.assertRaises(StoreFault):
                self.pair.confirm_group(self.primary, "other", "digest", {}, 7.5)
            clock.sleep.assert_called_once()

    def test_standby_recovery_rereads_both_complete_delivery_rows(self):
        self.standby.side_effect = [(False,) + (None,) * 6, self.row]
        self.primary.execute.return_value.fetchone.side_effect = [
            self.row,
            (*self.row[:-1], "changed"),
        ]
        with patch("inventory_core.replication.time") as clock:
            clock.monotonic.return_value = 1.0
            with self.assertRaises(StoreFault) as caught:
                self.pair.confirm_group(self.primary, "token", "digest", {}, 7.5)
            self.assertEqual(caught.exception.cause, "replica_mismatch")
            self.assertEqual(self.primary.execute.call_count, 2)
            self.assertEqual(self.pair.replica.execute.call_count, 2)

    def test_recheck_grant_and_configuration_after_a_wait(self):
        prepared = Prepared(PIN, PARTNER, (), b"", "token", "digest", False, None)
        session = Mock(config={"primary": "alpha"})
        session.confirm.return_value = True
        grant = (PARTNER, ())
        for endpoint, current in (
            (session.config, ("changed", ())),
            ({"primary": "bravo"}, grant),
        ):
            with (
                self.subTest(endpoint=endpoint),
                patch(
                    "inventory_core.receiver.database_config",
                    side_effect=[session.config, endpoint],
                ),
                patch("inventory_core.receiver.policy", side_effect=[grant, current]),
                self.assertRaises(Unavailable),
            ):
                prepared.confirm(None, session, {"status": 201}, deadline=7.5)

    def test_guard_failure_takes_precedence_over_missing_row(self):
        self.standby.return_value = (False,) + (None,) * 6
        with self.assertRaises(StoreFault) as caught:
            self.confirm()
        self.assertEqual(caught.exception.cause, "standby_guard")
        self.primary.execute.return_value.fetchone.return_value = (False,) + (None,) * 6
        with self.assertRaises(StoreFault) as caught:
            self.confirm()
        self.assertEqual(caught.exception.cause, "primary_guard")
        self.assertEqual(self.standby.call_count, 1)

    def test_missing_delivery_or_changed_replica_metadata_blocks_success(self):
        for index in range(1, len(self.row)):
            with self.subTest(index=index), self.assertRaises(StoreFault) as caught:
                row = list(self.row)
                row[index] = "different"
                self.standby.return_value = tuple(row)
                self.confirm()
            self.assertEqual(caught.exception.cause, "replica_mismatch")
        missing = (True,) + (None,) * 6
        self.standby.return_value = missing
        self.primary.execute.return_value.fetchone.return_value = missing
        with self.assertRaises(StoreFault) as caught:
            self.confirm()
        self.assertEqual(caught.exception.cause, "replica_mismatch")


class StorageSamples(TestCase):
    def test_wal_counters_follow_the_current_writer(self):
        sample = WaitSampler(None)
        for name in ("wal_records", "full_page_images", "wal_buffers_full"):
            self.assertIn(name, sample.counters)
        for version in (160000, 170000, 180000):
            sql = sample.io_sql(version)
            self.assertIn("wal_records, wal_fpi, wal_buffers_full", sql)

    def test_lab_wal_compression_is_explicit(self):
        with patch.dict(os.environ):
            os.environ.pop("LAB_WAL_COMPRESSION", None)
            self.assertEqual(wal_compression(), "off")
            for name in ("off", "pglz"):
                os.environ["LAB_WAL_COMPRESSION"] = name
                self.assertEqual(wal_compression(), name)
            for name in ("", "on", "pglz\nfsync=off"):
                os.environ["LAB_WAL_COMPRESSION"] = name
                with self.assertRaisesRegex(ValueError, "LAB_WAL_COMPRESSION"):
                    wal_compression()

    def test_reread_inconsistent_positions_once(self):
        sample = WaitSampler(None)
        counts = (3,) * len(sample.counters)
        invalid = (*counts, 0, 0, -1, 0)
        valid = (*counts, 0, 5, 0, 1)
        db = Mock()
        db.info.server_version = 180000
        read = db.execute.return_value.fetchone
        read.side_effect = (invalid, valid, invalid, invalid)
        sample.read_io(db, 0, "alpha")
        self.assertEqual(sample.storage[0]["samples"], 1)
        self.assertEqual(sample.storage[0]["position_rechecks"], 1)
        self.assertEqual(sample.storage[0]["send_peak_bytes"], 5)
        with self.assertRaisesRegex(RuntimeError, "WAL positions"):
            sample.read_io(db, 5, "alpha")
        self.assertEqual(read.call_count, 4)
        self.assertEqual(sample.storage[5]["samples"], 0)

    def test_promotion_restarts_the_baseline_and_preserves_peaks(self):
        sample = WaitSampler(None)
        first = (10,) * len(sample.counters)
        second = (13,) * len(sample.counters)
        sample.record_io(0, "alpha", (*first, 0, 200, 0, 31))
        sample.record_io(0, "alpha", (*second, 2, 1, 51, 0))
        sample.record_io(0, "bravo", (*first, 0, None, None, None))
        sample.record_io(5, "bravo", (*second, 0, 0, 0, 0))
        for name in sample.counters:
            self.assertEqual(sample.storage[0][name], 3)
            self.assertEqual(sample.storage[5][name], 3)
        self.assertEqual(sample.storage[0]["samples"], 3)
        self.assertEqual(sample.storage[0]["autovacuum"], 2)
        self.assertEqual(sample.storage[0]["send_behind"], 2)
        self.assertEqual(sample.storage[0]["send_peak_bytes"], 200)
        self.assertEqual(sample.storage[0]["flush_peak_bytes"], 51)
        self.assertEqual(sample.storage[0]["replay_peak_bytes"], 31)
        self.assertEqual(sample.storage[0]["missing_peer"], 1)
        self.assertEqual(sample.storage[5]["replay_behind"], 0)

    def test_reject_inconsistent_measurements(self):
        sample = WaitSampler(None)
        initial = (1,) * len(sample.counters)
        sample.record_io(0, "alpha", (*initial, 0, 0, 0, 0))
        with self.assertRaisesRegex(RuntimeError, "statistics reset"):
            sample.record_io(0, "alpha", (0, *initial[1:], 0, 0, 0, 0))
        with self.assertRaisesRegex(RuntimeError, "WAL positions"):
            sample.record_io(5, "alpha", (*initial, 0, 0, -42, 0))


class Bootstrap(TestCase):
    def test_expired_initializer_stops_its_helpers(self):
        with TemporaryDirectory() as parent:
            root = Path(parent)
            with (
                patch("tests.cluster.subprocess.Popen") as spawn,
                patch("tests.cluster.os.killpg") as stop,
            ):
                child = spawn.return_value.__enter__.return_value
                child.wait.side_effect = [subprocess.TimeoutExpired("initdb", 35), -9]
                stop.side_effect = [None, PermissionError(), None, ProcessLookupError()]
                with self.assertRaises(subprocess.TimeoutExpired):
                    Lab.initialize([root / "initdb"], root, 35)
                self.assertTrue(spawn.call_args.kwargs["start_new_session"])
                self.assertEqual(
                    [args for args, _ in stop.call_args_list],
                    [
                        (child.pid, signal.SIGKILL),
                        (child.pid, 0),
                        (child.pid, 0),
                        (child.pid, 0),
                    ],
                )
                self.assertEqual(child.wait.call_count, 2)


class Topology(TestCase):
    def test_only_explicit_private_endpoints_and_private_keys(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        for name in ("ca.pem", "cert.pem", "key.pem"):
            provision(root / name, {})
        primary = dict(name="alpha", address="127.0.0.1", port=5432)
        standby = dict(name="bravo", address="10.1.2.3", port=5432)
        cfg = dict(
            system_id="123",
            primary=primary,
            standby=standby,
            database="reviews",
            user="reviewer",
            identity=str(root),
        )
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(validate(cfg), cfg)
            for override in [
                {"standby": primary},
                {"standby": standby | {"name": "alpha"}},
                {"standby": standby | {"address": "127.0.0.1"}},
                {"primary": primary | {"address": "example.org"}},
                {"primary": primary | {"address": "8.8.8.8"}},
                {"primary": primary | {"port": True}},
                {"password": "forbidden"},
                {"system_id": ""},
                {"socket": str(root)},
            ]:
                with self.assertRaises(InvalidStore):
                    validate(cfg | override)
            with (
                patch.dict(os.environ, PGSSLMODE="disable"),
                self.assertRaises(InvalidStore),
            ):
                validate(cfg)
            (root / "key.pem").chmod(0o640)
            with self.assertRaises(InvalidStore):
                validate(cfg)


@skipUnless(os.environ.get("LAB_PG_BIN"), "requires disposable PostgreSQL binaries")
class Streaming(TestCase):
    def test_setup_reuses_one_session_and_never_replays_statements(self):
        import psycopg

        lab = Lab(Path(self.enterContext(TemporaryDirectory())))
        with patch("psycopg.connect") as connect:
            session = connect.return_value
            connect.side_effect = [psycopg.errors.ConnectionTimeout(), session]
            lab.configure_primary()
            self.assertEqual(connect.call_count, 2)
            for args in connect.call_args_list:
                self.assertEqual(args.kwargs["dbname"], "template1")
                self.assertEqual(args.kwargs["connect_timeout"], 2)
            calls = session.__enter__.return_value.execute.call_args_list
            self.assertEqual(
                [call.args[0] for call in calls],
                [
                    "ALTER DATABASE postgres RENAME TO reviews",
                    "CREATE ROLE bravo LOGIN REPLICATION",
                    "CREATE ROLE charlie LOGIN REPLICATION",
                    "CREATE ROLE reviewer LOGIN",
                    "ALTER DATABASE reviews OWNER TO reviewer",
                ],
            )
            session.__exit__.assert_called_once()

        with patch("psycopg.connect") as connect:
            execute = connect.return_value.__enter__.return_value.execute
            execute.side_effect = [None, psycopg.errors.ConnectionTimeout()]
            with self.assertRaises(psycopg.errors.ConnectionTimeout):
                lab.configure_primary()
            connect.assert_called_once()
            self.assertEqual(execute.call_count, 2)

        for error, attempts in (
            (psycopg.OperationalError, 1),
            (psycopg.errors.ConnectionTimeout, 2),
        ):
            with patch("psycopg.connect", side_effect=error()) as connect:
                with self.assertRaises(error):
                    lab.configure_primary()
                self.assertEqual(connect.call_count, attempts)

    def test_link_check_retries_only_connection_timeouts(self):
        import psycopg

        lab = Lab(Path(self.enterContext(TemporaryDirectory())))
        with patch.object(
            lab, "sql", side_effect=[psycopg.errors.ConnectionTimeout(), True]
        ) as sql:
            lab.wait_link("bravo", "charlie", False)
            self.assertEqual(sql.call_count, 2)
            self.assertEqual(lab.checks["link_timeouts"], 1)
        with (
            patch.object(lab, "sql", side_effect=psycopg.OperationalError()),
            self.assertRaises(psycopg.OperationalError),
        ):
            lab.wait_link("bravo", "charlie", False)
        with (
            patch.object(lab, "sql", side_effect=psycopg.errors.ConnectionTimeout()),
            patch("tests.cluster.time.monotonic", side_effect=[0, 16]),
            self.assertRaises(TimeoutError),
        ):
            lab.wait_link("bravo", "charlie", False)

    def test_convergence_keeps_the_original_replay_target(self):
        import psycopg

        lab = Lab(Path(self.enterContext(TemporaryDirectory())))
        lab.active.update(["alpha", "bravo", "charlie"])
        with patch.object(
            lab,
            "sql",
            side_effect=[
                "0/1B",
                psycopg.errors.ConnectionTimeout(),
                (80, "0/200", "0/150"),
                (0, "0/200", "0/1B"),
                (-16, "0/200", "0/2B"),
            ],
        ) as sql:
            lab.converge()
        calls = [call.args for call in sql.call_args_list]
        self.assertEqual(
            [row[0] for row in calls], ["alpha", "bravo", "bravo", "bravo", "charlie"]
        )
        self.assertTrue(all(row[2] == ("0/1B",) for row in calls[1:]))
        self.assertEqual(lab.checks["link_timeouts"], 1)

    def test_convergence_advances_past_an_open_wal_record(self):
        with (
            temporary_cluster() as lab,
            lab.connect(lab.primary, "reviews") as writer,
            writer.transaction(),
        ):
            # Keep this transaction open. The writer can have flushed a
            # prefix of the record while its final page remains in memory.
            end = writer.execute(
                "SELECT pg_logical_emit_message(true, 'test', repeat('x', 16384))::text"
            ).fetchone()[0]
            lab.converge()
            for peer in lab.active - {lab.primary}:
                self.assertTrue(
                    lab.sql(
                        peer,
                        "SELECT pg_last_wal_replay_lsn() > %s::pg_lsn",
                        (end,),
                    )
                )

    def test_convergence_reports_missing_and_late_samples(self):
        lab = Lab(Path(self.enterContext(TemporaryDirectory())))
        lab.active = {"bravo", "charlie"}
        lab.primary = "bravo"
        for gap in (None, 80, 0):
            with (
                patch.object(
                    lab, "sql", side_effect=["0/AB", (gap, "0/CD", "0/AB")]
                ) as sql,
                patch("tests.cluster.time.monotonic", side_effect=[0, 16]),
                self.assertRaisesRegex(
                    TimeoutError,
                    f"peer=charlie samples=1 first_gap_bytes={gap} last_gap_bytes={gap} .*target=0/AB replay=0/AB receive=0/CD",
                ),
            ):
                lab.converge()
            self.assertEqual(sql.call_count, 2)

    def test_promotion_reports_replay_gaps_without_relaxing_the_deadline(self):
        lab = Lab(Path(self.enterContext(TemporaryDirectory())))
        lab.active = {"bravo", "charlie"}
        lab.system_id = "123"
        lab.fenced = Mock()
        for gap, state, connected in (
            (512, "not paused", False),
            (-8, "not paused", False),
            (None, "not paused", False),
            (0, "paused", False),
            (0, "pause requested", False),
            (0, None, False),
            (0, "not paused", True),
        ):
            with (
                self.subTest(gap=gap, state=state, connected=connected),
                patch.object(lab, "connect") as connect,
                patch.object(lab, "ctl") as ctl,
                patch("tests.cluster.time.sleep"),
                patch("tests.cluster.time.monotonic", side_effect=[0, 1, 2, 16]),
                self.assertRaisesRegex(
                    TimeoutError,
                    f"last_gap_bytes={gap} state={state} connected={connected}",
                ),
            ):
                cursor = (
                    connect.return_value.__enter__.return_value.execute.return_value
                )
                cursor.fetchone.return_value = (
                    True,
                    gap,
                    state,
                    connected,
                    "0/800",
                    "0/800",
                )
                lab.promote()
            ctl.assert_not_called()
            connect.assert_called_once_with("bravo", "reviews")
            self.assertEqual(cursor.fetchone.call_count, 2)
        with patch.object(lab, "connect") as connect, patch("tests.cluster.time.sleep"):
            cursor = connect.return_value.__enter__.return_value.execute.return_value
            cursor.fetchone.side_effect = [
                (True, 512, "not paused", False, "0/100", "0/300"),
                (True, 0, "not paused", False, "0/300", "0/300"),
            ]
            lab.wait_candidate()
            self.assertEqual(cursor.fetchone.call_count, 2)

    def test_candidate_identity_and_replay_progress(self):
        import psycopg

        lab = Lab(Path(self.enterContext(TemporaryDirectory())))
        lab.system_id = "123"
        with patch.object(lab, "connect") as connect:
            cursor = connect.return_value.__enter__.return_value.execute.return_value
            cursor.fetchone.return_value = (
                False,
                0,
                "not paused",
                False,
                "0/300",
                "0/300",
            )
            with self.assertRaisesRegex(RuntimeError, "unexpected promotion candidate"):
                lab.wait_candidate()

        with (
            patch.object(lab, "connect") as connect,
            patch("tests.cluster.time.sleep"),
            patch("tests.cluster.time.monotonic", side_effect=[0, 1, 2, 3, 4, 16]),
            self.assertRaisesRegex(TimeoutError, "samples=2 .*replay_moved=True"),
        ):
            connect.side_effect = [
                psycopg.errors.ConnectionTimeout(),
                connect.return_value,
            ]
            cursor = connect.return_value.__enter__.return_value.execute.return_value
            cursor.fetchone.side_effect = [
                (True, 512, "not paused", False, "0/100", "0/300"),
                (True, 256, "not paused", False, "0/200", "0/300"),
            ]
            lab.wait_candidate()
        self.assertEqual(connect.call_count, 2)
        self.assertEqual(lab.checks["link_timeouts"], 1)

    def test_candidate_reports_both_positions_on_a_short_record(self):
        lab = Lab(Path(self.enterContext(TemporaryDirectory())))
        lab.system_id = "123"
        with (
            patch.object(lab, "connect") as connect,
            patch("tests.cluster.time.monotonic", side_effect=[0, 16]),
            self.assertRaisesRegex(
                TimeoutError, r"last_gap_bytes=40 .*replay=0/1FD8 receive=0/2000"
            ),
        ):
            cursor = connect.return_value.__enter__.return_value.execute.return_value
            cursor.fetchone.return_value = (
                True,
                40,
                "not paused",
                False,
                "0/1FD8",
                "0/2000",
            )
            lab.wait_candidate()

    def test_planned_handoff_proves_replay_before_disconnect(self):
        import psycopg

        with temporary_cluster(partitions=True) as lab:
            root, body, _, config, cfg = self.reviewer(lab)

            def send():
                return handle(root, io.BytesIO(f"{PIN} {MESSAGE}\n".encode() + body))

            saved = send()
            self.assertEqual(saved["status"], 201)
            port = lab.replication_port()
            # A single WAL message spans several pages. The commit is
            # deliberately withheld while a second session drains the link.
            with (
                closing(Pair(psycopg, cfg)) as pair,
                closing(pair.open()) as client,
                lab.connect("alpha", "reviews") as writer,
            ):
                pair.guard(client)
                writer.execute("BEGIN")
                end = writer.execute(
                    "SELECT pg_logical_emit_message(true,'test',repeat('x',32768))::text"
                ).fetchone()[0]
                lab.isolate(drain=True)
                with self.assertRaises(psycopg.OperationalError):
                    client.execute("SELECT 1")
                self.assertEqual(send(), {"status": 503})
                self.assertTrue(
                    lab.sql(
                        "bravo", "SELECT pg_last_wal_replay_lsn() > %s::pg_lsn", (end,)
                    )
                )
            self.assertIsNotNone(port)
            self.assertEqual(lab.checks["wal_drained"], 1)
            self.assertIsNone(lab.replication_port())
            lab.link.verify_isolation()
            with self.assertRaisesRegex(RuntimeError, "fence the writer first"):
                lab.promote()
            lab.fence()
            lab.promote()
            lab.fenced.verify()
            self.assertEqual(lab.primary, "bravo")
            self.assertTrue(lab.linked("bravo", "charlie", True))
            provision(config, lab.config())
            self.assertEqual(send(), saved | {"status": 200})
            self.assertEqual(lab.compare(), 1)

    def test_planned_handoff_never_claims_a_broken_link(self):
        lab = Lab(Path(self.enterContext(TemporaryDirectory())), partitions=True)
        lab.link = Mock()
        with (
            patch.object(lab, "replication_port", return_value=None),
            self.assertRaisesRegex(RuntimeError, "replication stream"),
        ):
            lab.isolate(drain=True)
        lab.link.isolate.assert_called_once()
        self.assertEqual(lab.checks["wal_drained"], 0)

    def test_mid_record_partition_blocks_promotion(self):
        with temporary_cluster(partitions=True) as lab:
            lab.converge()
            # Keep a prefix of one WAL record on the candidate. The relay
            # counts opaque bytes and never has to decode a TLS message.
            lab.link.pause(lab.replication_port(), "wal", after=256 << 10)
            lab.sql(
                "alpha",
                """SELECT pg_logical_emit_message(
                true, 'test', repeat('x', 2097152))""",
            )
            self.assertTrue(lab.link.held.wait(5))
            wait_for(
                lambda: lab.sql(
                    "bravo",
                    """SELECT
                pg_last_wal_receive_lsn() > pg_last_wal_replay_lsn()""",
                )
            )
            lab.isolate()
            lab.fence()
            with self.assertRaisesRegex(
                TimeoutError,
                r"last_gap_bytes=[1-9]\d* state=not paused connected=False",
            ):
                lab.promote()
            self.assertTrue(lab.sql("bravo", "SELECT pg_is_in_recovery()"))
            lab.fenced.verify()

    def test_replication_rejoin_requires_isolated_live_writer(self):
        with temporary_cluster(partitions=True) as lab:
            with self.assertRaisesRegex(RuntimeError, "isolated"):
                lab.rejoin()
            lab.converge()
            lab.isolate()
            with patch.object(lab, "switch_receiver") as switch:
                lab.rejoin()
                switch.assert_not_called()
            self.assertEqual(lab.checks["rejoin_bytes"], 0)
            lab.fence()
            with self.assertRaisesRegex(RuntimeError, "isolated"):
                lab.rejoin()
            lab.fenced.verify()

    def test_replication_rejoin_keeps_clients_out_until_fencing(self):
        with temporary_cluster(partitions=True) as lab:
            root, body, _, config, _ = self.reviewer(lab)

            def send():
                return handle(root, io.BytesIO(f"{PIN} {MESSAGE}\n".encode() + body))

            saved = send()
            self.assertEqual(saved["status"], 201)
            lab.converge()
            lab.link.pause(lab.replication_port(), "wal", after=256 << 10)
            lab.sql(
                "alpha",
                "SELECT pg_logical_emit_message(true,'test',repeat('x',2097152))",
            )
            self.assertTrue(lab.link.held.wait(5))
            wait_for(
                lambda: lab.sql(
                    "bravo", "SELECT pg_last_wal_receive_lsn()>pg_last_wal_replay_lsn()"
                )
            )
            lab.isolate()
            converge = lab.converge

            def verify_block():
                lab.link.verify_isolation()
                self.assertEqual(send(), {"status": 503})
                converge()

            with patch.object(lab, "converge", verify_block):
                lab.rejoin()
            self.assertGreater(lab.checks["rejoin_bytes"], 0)
            self.assertEqual(lab.checks["wal_rejoined"], 1)
            self.assertEqual(lab.checks["wal_drained"], 0)
            self.assertIsNone(lab.replication_port())
            lab.link.verify_isolation()
            with self.assertRaisesRegex(RuntimeError, "fence the writer"):
                lab.promote()
            lab.fence()
            lab.promote()
            provision(config, lab.config())
            self.assertEqual(send(), saved | {"status": 200})
            self.assertEqual(lab.compare(), 1)

    def test_failed_rejoin_cannot_authorize_promotion(self):
        with temporary_cluster(partitions=True) as lab:
            lab.converge()
            lab.isolate()
            # Force the recovery path even when the link broke cleanly.
            with (
                patch.object(lab, "replay_gap", return_value=32),
                patch.object(lab, "converge", side_effect=TimeoutError("marker")),
                self.assertRaisesRegex(TimeoutError, "marker"),
            ):
                lab.rejoin()
            lab.link.verify_isolation()
            lab.fence()
            with self.assertRaisesRegex(
                RuntimeError, "incomplete replication recovery"
            ):
                lab.promote()
            self.assertTrue(lab.sql("bravo", "SELECT pg_is_in_recovery()"))
            lab.fenced.verify()

    def test_late_link_confirmation_misses_the_deadline(self):
        with (
            patch("tests.cluster.time.monotonic", side_effect=[0, 16]),
            self.assertRaises(TimeoutError),
        ):
            wait_for(lambda: True)

    def staging_area(self):
        lab = Lab(Path(self.enterContext(TemporaryDirectory())))
        if os.environ.get("LAB_STORAGE") == "bootstrap":
            lab.redirect(self.enterContext(ExitStack()))
        else:
            scratch = lab.root / "scratch"
            scratch.mkdir()
            lab.storage["bootstrap"] = scratch
        data = lab.volume("alpha") / "db"
        data.parent.mkdir()
        return lab, lab.storage["bootstrap"], data

    def test_staged_primary_uses_one_deadline_and_keeps_data_local(self):
        lab, scratch, data = self.staging_area()
        run = lab.run
        calls = []

        def track(*args, deadline=None):
            calls.append((Path(args[0]).name, deadline))
            run(*args, deadline=deadline)

        with patch.object(lab, "run", track):
            lab.seed_primary(data)
        self.assertTrue((data / "PG_VERSION").is_file())
        self.assertTrue((data / "pg_wal").is_dir())
        self.assertFalse((data / "pg_wal").is_symlink())
        self.assertEqual(list(scratch.iterdir()), [])
        deadlines = {deadline for _, deadline in calls}
        self.assertEqual(len(deadlines), 1)
        self.assertNotIn(None, deadlines)
        self.assertEqual(calls[0][0], "initdb")
        self.assertEqual([name for name, _ in calls[-2:]], ["initdb", "pg_checksums"])
        with patch.object(lab, "run") as command:
            with self.assertRaisesRegex(RuntimeError, "already exists"):
                lab.seed_primary(data)
            command.assert_not_called()

    def test_staged_primary_fails_closed_before_start(self):
        lab, scratch, data = self.staging_area()
        run = lab.run

        def corrupt(*args, **kwargs):
            if Path(args[0]).name == "pg_checksums":
                self.assertFalse(lab.active)
                page = next(
                    p
                    for p in (data / "global").iterdir()
                    if p.name.isdecimal() and p.stat().st_size >= 8192
                )
                with page.open("r+b") as file:
                    file.seek(400)
                    byte = file.read(1)
                    file.seek(400)
                    file.write(bytes([byte[0] ^ 1]))
            run(*args, **kwargs)

        with patch.object(lab, "run", corrupt), patch.object(lab, "ctl") as ctl:
            with self.assertRaises(subprocess.CalledProcessError) as caught:
                lab.start("alpha")
            self.assertEqual(Path(caught.exception.cmd[0]).name, "pg_checksums")
            ctl.assert_not_called()
        self.assertEqual(list(scratch.iterdir()), [])

    def test_initial_replication_path_placement(self):
        for mode, expected in (("candidate", {"bravo"}), ("pair", {"alpha", "bravo"})):
            with self.subTest(mode=mode), TemporaryDirectory() as parent:
                lab = Lab(Path(parent))
                with patch.dict(os.environ, LAB_STORAGE=mode, LAB_STORAGE_ROOT=parent):
                    with self.assertRaisesRegex(ValueError, "separate filesystem"):
                        lab.redirect(None)
                    # Simulate an alternate filesystem without a privileged mount.
                    root = Mock()
                    root.stat.return_value.st_dev = -1
                    lab.root = root
                    with ExitStack() as stack:
                        lab.redirect(stack)
                        self.assertEqual(set(lab.storage), expected)
                        self.assertTrue(all(d.is_dir() for d in lab.storage.values()))
                    self.assertEqual(list(Path(parent).iterdir()), [])

    def test_write_through_never_accepts_arbitrary_settings(self):
        for value in ("off", "fsync", "open_sync", "fsync_writethrough\nfsync=off"):
            with (
                self.subTest(value=value),
                TemporaryDirectory() as parent,
                patch.dict(os.environ, LAB_WAL_SYNC=value),
                self.assertRaisesRegex(ValueError, "LAB_WAL_SYNC"),
            ):
                Lab(Path(parent))

    def test_split_rejects_duplicate_volume_before_creating_a_node(self):
        with TemporaryDirectory() as parent, ExitStack() as stack:
            lab = Lab(Path(parent))
            lab.root = Mock()
            lab.root.stat.return_value.st_dev = -1
            other = Path(parent) / "other"
            other.mkdir(mode=0o700)
            with (
                patch.dict(
                    os.environ,
                    LAB_STORAGE="split",
                    LAB_STORAGE_ROOT=parent,
                    LAB_STANDBY_ROOT=str(other),
                ),
                self.assertRaisesRegex(ValueError, "separate filesystem"),
            ):
                lab.redirect(stack)
            self.assertEqual(lab.storage, {})
            self.assertEqual(list(Path(parent).iterdir()), [other])

    def test_wal_root_rejects_aliases_and_shared_data_volume(self):
        with TemporaryDirectory() as parent, ExitStack() as stack:
            base = Path(parent)
            lab = Lab(base)
            private = base / "private"
            private.mkdir(mode=0o700)
            link = base / "link"
            link.symlink_to(private)
            for path in (".", str(private), str(link), str(private / "..")):
                with (
                    self.subTest(path=path),
                    patch.dict(os.environ, LAB_STORAGE="", LAB_WAL_ROOT=path),
                    self.assertRaises(ValueError),
                ):
                    lab.redirect(stack)
            self.assertFalse(list(private.iterdir()))
            self.assertEqual(lab.storage, {})

    def test_external_wal_is_private_and_pinned_per_node(self):
        with TemporaryDirectory() as base, TemporaryDirectory() as parent:
            lab = Lab(Path(base))
            # Simulate only the data volume's device ID in the directory check.
            lab.root = Mock()
            lab.root.stat.return_value.st_dev = -1
            with (
                ExitStack() as stack,
                patch.dict(os.environ, LAB_STORAGE="", LAB_WAL_ROOT=parent),
            ):
                lab.redirect(stack)
                lab.root = Path(base)
                paths = []
                for node in ("alpha", "bravo", "charlie"):
                    wal = lab.wal_path(node)
                    self.assertTrue(wal.is_relative_to(parent))
                    self.assertFalse(os.path.lexists(wal))
                    data = lab.volume(node) / "db"
                    data.mkdir(parents=True)
                    wal.mkdir(mode=0o700)
                    (data / "pg_wal").symlink_to(wal)
                    lab.pin_wal(node)
                    paths.append(wal)
                self.assertEqual(len(set(paths)), 3)
                lab.verify_wal()
                paths[1].rename(paths[1].with_suffix(".old"))
                paths[1].mkdir(mode=0o700)
                with self.assertRaisesRegex(RuntimeError, "WAL"):
                    lab.verify_wal()
            self.assertEqual(list(Path(parent).iterdir()), [])

    def test_relocated_wal_survives_promotion_and_replay(self):
        # CI has one volume. Exercise the real PostgreSQL lifecycle here.
        # The placement tests above separately check the device boundary.
        def place(lab, stack):
            lab.wal_root = Path(stack.enter_context(TemporaryDirectory()))
            lab.wal_device = lab.wal_root.stat().st_dev

        with (
            patch.object(Lab, "redirect", place),
            temporary_cluster() as lab,
        ):
            self.assertEqual(set(lab.wal_dirs), {"alpha", "bravo", "charlie"})
            for node in lab.wal_dirs:
                link = lab.volume(node) / "db" / "pg_wal"
                self.assertEqual(link.readlink(), lab.wal_path(node))
            root, body, _, config, _ = self.reviewer(lab)

            def send():
                return handle(root, io.BytesIO(f"{PIN} {MESSAGE}\n".encode() + body))

            saved = send()
            self.assertEqual(saved["status"], 201)
            lab.fence()
            lab.promote()
            provision(config, lab.config())
            self.assertEqual(send(), saved | {"status": 200})
            self.assertEqual(lab.compare(), 1)

    def test_isolated_drill_rejects_reused_database_storage(self):
        with TemporaryDirectory() as parent, ExitStack() as stack:
            lab = Lab(Path(parent))
            lab.root = Mock()
            lab.root.stat.return_value.st_dev = -1
            with (
                patch.dict(
                    os.environ,
                    LAB_STORAGE="isolated",
                    LAB_STORAGE_ROOT=parent,
                    LAB_STANDBY_ROOT=parent,
                    LAB_CASCADE_ROOT=parent,
                ),
                self.assertRaisesRegex(ValueError, "separate filesystem"),
            ):
                lab.redirect(stack)
            self.assertEqual(lab.storage, {})
            self.assertEqual(list(Path(parent).iterdir()), [])

    def test_staging_rejects_a_shared_filesystem(self):
        with TemporaryDirectory() as parent, ExitStack() as stack:
            lab = Lab(Path(parent))
            with (
                patch.dict(
                    os.environ, LAB_STORAGE="bootstrap", LAB_STORAGE_ROOT=parent
                ),
                self.assertRaisesRegex(ValueError, "separate filesystem"),
            ):
                lab.redirect(stack)
            self.assertEqual(list(lab.root.iterdir()), [])

    def test_staging_timeout_prevents_start(self):
        lab, scratch, _ = self.staging_area()
        with (
            patch.object(
                lab, "run", side_effect=subprocess.TimeoutExpired("initdb", 35)
            ),
            patch.object(lab, "ctl") as ctl,
            self.assertRaises(subprocess.TimeoutExpired),
        ):
            lab.start("alpha")
        ctl.assert_not_called()
        self.assertEqual(list(scratch.iterdir()), [])

    def test_late_primary_never_starts(self):
        lab, _, data = self.staging_area()
        data.mkdir()
        with (
            patch.object(lab, "seed_primary"),
            patch.object(lab, "ctl") as ctl,
            patch("tests.cluster.time.monotonic", side_effect=[0, 36]),
            self.assertRaises(subprocess.TimeoutExpired),
        ):
            lab.start("alpha")
        ctl.assert_not_called()

    def test_partial_restore_stops_before_verification(self):
        with TemporaryDirectory() as parent:
            lab = Lab(Path(parent))
            for node in ("bravo", "charlie"):
                (lab.root / node).mkdir()
            archive = lab.root / "seed"
            archive.mkdir()
            files = [{"Path": f"base/{oid}/123"} for oid in (1, 11)]
            (archive / "backup_manifest").write_text(json.dumps({"Files": files}))
            deadlines = {}

            def interrupt(program, *args, **kwargs):
                if Path(program).name == "pg_basebackup":
                    return
                self.assertEqual(Path(program).name, "tar")
                deadlines[args[-1]] = kwargs["deadline"]
                if args[-1] == "base/11":
                    raise subprocess.TimeoutExpired("tar", 35)

            with (
                patch.object(lab, "run", interrupt),
                self.assertRaises(subprocess.TimeoutExpired),
            ):
                lab.seed_followers()
            self.assertEqual(set(deadlines), {"--exclude=base", "base/1", "base/11"})
            self.assertEqual(len(set(deadlines.values())), 1)
            self.assertFalse((lab.root / "charlie/db").exists())

    def test_independent_replicas_reject_a_second_bootstrap(self):
        with temporary_cluster() as lab:
            self.assertGreater(lab.primary_ms, 0)
            self.assertLessEqual(lab.primary_ms, 35_000)
            for name in ("alpha", "bravo", "charlie"):
                self.assertTrue(
                    lab.sql(
                        name,
                        """SELECT count(*)=1 AND bool_and(datname='reviews'
                        AND pg_get_userbyid(datdba)='reviewer')
                        FROM pg_database WHERE NOT datistemplate""",
                        database="reviews",
                    )
                )
            # Both followers start at the same verified backup, but neither
            # may share writable relation files with its sibling.
            a, b = (lab.volume(n) / "db" for n in ("bravo", "charlie"))
            self.assertEqual(
                (a / "backup_manifest").read_bytes(),
                (b / "backup_manifest").read_bytes(),
            )
            self.assertFalse(
                (a / "global/pg_control").samefile(b / "global/pg_control")
            )
            with (
                patch.object(lab, "run") as run,
                self.assertRaisesRegex(RuntimeError, "replica directory"),
            ):
                lab.seed_followers()
            run.assert_not_called()

    def test_lost_address_reservation_blocks_promotion(self):
        with temporary_cluster() as lab:
            lab.fence()
            lab.fenced.socket.close()
            with self.assertRaisesRegex(RuntimeError, "lost old writer fence"):
                lab.promote()
            self.assertTrue(lab.sql("bravo", "SELECT pg_is_in_recovery()"))

    def test_corrupt_copy_fails_before_either_follower_starts(self):
        run = Lab.run
        checked = []

        def corrupt_copy(lab, program, *args, **kwargs):
            if Path(program).name == "pg_verifybackup":
                self.assertEqual(lab.active, {"alpha"})
                data = Path(args[-1])
                checked.append(data.parent.name)
                if data.parent.name == "charlie":
                    (data / "PG_VERSION").write_bytes(b"bad version")
            return run(lab, program, *args, **kwargs)

        with (
            patch.object(Lab, "run", corrupt_copy),
            self.assertRaises(subprocess.CalledProcessError) as caught,
            temporary_cluster(),
        ):
            self.fail("started with a damaged replica")
        self.assertEqual(Path(caught.exception.cmd[0]).name, "pg_verifybackup")
        self.assertEqual(checked, ["bravo", "charlie"])

    def reviewer(self, lab):
        root = Path(self.enterContext(TemporaryDirectory()))
        (root / "partners").mkdir(mode=0o700)
        (root / "registers").mkdir(mode=0o700)
        (root / "registers" / PARTNER).mkdir(mode=0o700)
        key = root / "claims.key"
        key.write_text("ae" * 32)
        key.chmod(0o600)
        case, reg = review()
        body = json.dumps(case).encode()
        provision(
            root / "partners" / (PIN + ".json"),
            dict(
                partner=PARTNER,
                **{k: case["scope"][k] for k in ("ledger", "site", "item", "unit")},
            ),
        )
        provision(root / "registers" / PARTNER / (MESSAGE + ".json"), reg)
        path = root / "postgres.json"
        cfg = lab.config()
        provision(path, cfg)
        admin(root, "init")

        return root, body, reg, path, cfg

    def test_disconnect_stage_never_decides_whether_to_repeat_a_write(self):
        with temporary_cluster() as lab:
            root, body, reg, _, cfg = self.reviewer(lab)
            stages = ("prewrite", "write", "commit", "verify")
            for index, stage in enumerate(stages):
                with self.subTest(stage=stage), closing(Session(cfg)) as worker:
                    message = ident(6000 + index)
                    provision(root / "registers" / PARTNER / (message + ".json"), reg)
                    self.check_interrupted_delivery(worker, root, message, body, stage)
                    committed = stage in ("commit", "verify")
                    self.assertEqual(lab.compare(), index + int(committed))
                    retry = receive(root, PIN, message, body)
                    self.assertEqual(retry["status"], 200 if committed else 201)
                    self.assertEqual(lab.compare(), index + 1)

    def check_interrupted_delivery(self, worker, root, message, body, stage):
        conn = worker.connect()
        transaction = conn.transaction
        write = Prepared.write
        written = False

        @contextmanager
        def interrupt(*args, **kwargs):
            with transaction(*args, **kwargs):
                yield
            if not written:
                return
            # Drop the reply after a real replicated commit, or
            # lose the connection just before reading its receipt.
            conn.close()
            if stage == "commit":
                raise worker.driver.OperationalError("lost commit reply")

        def insert(review, root, db):
            nonlocal written
            result = write(review, root, db)
            written = True
            if stage == "write":
                conn.close()
                db.execute("SELECT 1")
            return result

        guard = worker.pair.guard
        checks = 0

        def check(primary):
            nonlocal checks
            checks += 1
            if checks == 2 and stage == "prewrite":
                primary.close()
            guard(primary)

        with (
            patch.object(worker.pair, "guard", check),
            patch.object(Prepared, "write", insert),
            patch.object(conn, "transaction", interrupt),
            self.assertRaises(StoreFault) as caught,
        ):
            receive(root, PIN, message, body, session=worker)
        self.assertEqual(caught.exception.cause, "connection_" + stage)
        self.assertTrue(conn.closed)

    def test_preflight_recovers_after_two_stalled_primary_handshakes(self):
        import psycopg

        with temporary_cluster() as lab, socket.socket() as stalled:
            root, _, _, _, cfg = self.reviewer(lab)
            # A loopback listener that never reads the TLS negotiation.
            stalled.bind(("127.0.0.1", 0))
            stalled.listen(2)
            original = psycopg.connect
            attempts = []

            def connect(**kwargs):
                if kwargs["host"] == cfg["primary"]["name"]:
                    attempts.append(kwargs["port"])
                    if len(attempts) <= 2:
                        kwargs["port"] = stalled.getsockname()[1]
                return original(**kwargs)

            with patch.object(psycopg, "connect", side_effect=connect):
                result = _startup_check(root, lambda: admin(root, "check"))
            self.assertEqual(attempts, [cfg["primary"]["port"]] * 3)
            self.assertEqual(result["status"], 200)
            self.assertEqual(lab.compare(), 0)

    def test_ordered_delivery_can_use_a_partial_last_lock_wait(self):
        with temporary_cluster() as lab:
            root, body, _, _, cfg = self.reviewer(lab)
            with (
                closing(Session(cfg)) as holder,
                closing(Session(cfg)) as worker,
                ThreadPoolExecutor(max_workers=1) as pool,
                patch("inventory_core.receiver.RETRY_BUDGET", 1.6),
            ):
                conn = worker.connect()
                # A second full 900 ms wait cannot fit. Release the real
                # lock only after PostgreSQL rolled back the first attempt.
                with holder.transaction(True, delivery=True, lock=DeliveryLock.ORDERED):
                    pending = pool.submit(
                        receive, root, PIN, MESSAGE, body, session=worker
                    )
                    wait_for(lambda: bool(worker.lock_waits), 4)
                first = pending.result(4)
                self.assertEqual(first["status"], 201)
                self.assertEqual(worker.lock_waits, {"ORDERED": 1})
                self.assertIs(worker.conn, conn)
                self.assertEqual(
                    conn.execute("SHOW lock_timeout").fetchone(), ("900ms",)
                )
                again = receive(root, PIN, MESSAGE, body, session=worker)
                self.assertEqual(again, first | {"status": 200})
            self.assertEqual(lab.compare(), 1)

    def test_prewrite_guard_cannot_outlive_the_group_deadline(self):
        with temporary_cluster() as lab:
            root, _, _, _, cfg = self.reviewer(lab)
            with (
                closing(Session(cfg)) as worker,
                patch.object(
                    worker.pair, "guard", side_effect=StoreFault("standby_guard")
                ) as probe,
                patch("inventory_core.replication.time") as clock,
            ):
                clock.monotonic.side_effect = [1.0, 7.6]
                review = Mock(ordered=False)
                with self.assertRaises(StoreFault) as caught:
                    _commit(root, [review], worker, 0, grouped=True)
                self.assertEqual(caught.exception.cause, "standby_guard")
                clock.sleep.assert_called_once()
                probe.assert_called_once()
                review.write.assert_not_called()
                self.assertEqual(lab.compare(), 0)

    def test_partial_lock_wait_expires_before_guard_and_resets(self):
        with temporary_cluster() as lab:
            _, _, _, _, cfg = self.reviewer(lab)
            with (
                closing(Session(cfg)) as holder,
                closing(Session(cfg)) as worker,
                patch("inventory_core.postgres.time") as clock,
            ):
                conn = worker.connect()
                clock.monotonic.return_value = 100.0
                with (
                    holder.transaction(True, delivery=True, lock=DeliveryLock.ORDERED),
                    patch.object(worker.pair, "guard") as guard,
                    self.assertRaises(StoreFault) as caught,
                    worker.transaction(
                        True,
                        delivery=True,
                        lock=DeliveryLock.ORDERED,
                        lock_deadline=100.1,
                    ),
                ):
                    self.fail("acquired a conflicting lock")
                self.assertEqual(caught.exception.cause, "delivery_lock_timeout")
                self.assertEqual(worker.lock_waits, {"ORDERED": 1})
                guard.assert_not_called()
                with worker.transaction(True, delivery=True, lock_deadline=100.25):
                    self.assertEqual(
                        conn.execute("SHOW lock_timeout").fetchone(), ("900ms",)
                    )
                # A sub-millisecond budget must never become an unlimited wait.
                with (
                    self.assertRaises(StoreFault) as caught,
                    worker.transaction(True, delivery=True, lock_deadline=100.0005),
                ):
                    self.fail("started a delivery past its lock budget")
                self.assertEqual(caught.exception.cause, "delivery_lock_timeout")
                self.assertEqual(worker.lock_waits, {"ORDERED": 1})
            self.assertEqual(lab.compare(), 0)

    def test_paused_replay_before_group_write_releases_the_lock(self):
        self.check_group_pause("guard", 1)

    def test_paused_replay_after_group_commit_rechecks_on_the_same_pair(self):
        self.check_group_pause("confirm", 0)

    def check_group_pause(self, method, pause_at):
        with temporary_cluster() as lab:
            root, body, reg, _, cfg = self.reviewer(lab)
            source = bytearray([2])
            for message in (MESSAGE, ident(912)):
                provision(root / "registers" / PARTNER / (message + ".json"), reg)
                frame = f"{PIN} {message}\n".encode() + body
                source += len(frame).to_bytes(4, "big") + frame
            with closing(Session(cfg)) as worker, ThreadPoolExecutor(1) as pool:
                original = getattr(worker.pair, method)
                checks = []
                observed = threading.Event()
                output = io.BytesIO()

                def pause_once(*args, **kwargs):
                    if len(checks) == pause_at:
                        lab.pause()
                    checks.append((worker.conn, worker.pair.replica))
                    try:
                        return original(*args, **kwargs)
                    except StoreFault as fault:
                        self.assertEqual(fault.cause, "standby_guard")
                        observed.set()
                        raise

                with (
                    patch.object(worker.pair, method, side_effect=pause_once),
                    patch.object(worker, "execute", wraps=worker.execute) as execute,
                ):
                    future = pool.submit(
                        stream_reviews,
                        root,
                        io.BytesIO(source),
                        output,
                        session=worker,
                        grouped=True,
                    )
                    try:
                        self.assertTrue(observed.wait(10))
                        if method == "guard":
                            wait_for(
                                lambda: lab.sql(
                                    lab.primary,
                                    "SELECT NOT EXISTS (SELECT 1 FROM pg_locks "
                                    "WHERE relation='inventory.deliveries'::regclass "
                                    "AND granted AND mode='RowExclusiveLock')",
                                )
                            )
                            self.assertEqual(
                                lab.sql(
                                    lab.primary,
                                    "SELECT count(*) FROM inventory.deliveries",
                                ),
                                0,
                            )
                        self.assertEqual(output.getvalue(), b"")
                    finally:
                        lab.resume()
                    self.assertEqual(future.result(8), 0)
                rows = [json.loads(line) for line in output.getvalue().splitlines()]
                self.assertEqual([row["status"] for row in rows], [201, 201])
                self.assertGreaterEqual(len(checks), 3)
                self.assertTrue(all(pair == checks[0] for pair in checks))
                writes = sum(
                    "INSERT INTO deliveries" in call.args[0]
                    for call in execute.call_args_list
                )
                self.assertEqual(writes, 2)
                self.assertEqual(lab.compare(), 2)

    def test_group_looks_up_duplicate_tokens_once_but_rechecks_each_write(self):
        with temporary_cluster() as lab:
            root, body, reg, _, cfg = self.reviewer(lab)
            existing = receive(root, PIN, MESSAGE, body)
            changed = json.dumps(review(state="void")[0]).encode()
            new = ident(901)
            provision(root / "registers" / PARTNER / (new + ".json"), reg)
            source = bytearray([6])
            for message, data in (
                (new, body),
                (MESSAGE, changed),
                (new, changed),
                (MESSAGE, body),
                (new, body),
                (MESSAGE, body),
            ):
                frame = f"{PIN} {message}\n".encode() + data
                source += len(frame).to_bytes(4, "big") + frame
            with closing(Session(cfg)) as worker:
                out = io.BytesIO()
                with patch.object(worker, "execute", wraps=worker.execute) as queries:
                    self.assertEqual(
                        stream_reviews(
                            root, io.BytesIO(source), out, session=worker, grouped=True
                        ),
                        0,
                    )
                rows = [json.loads(line) for line in out.getvalue().splitlines()]
                self.assertEqual(
                    [r["status"] for r in rows], [201, 409, 409, 200, 200, 200]
                )
                self.assertEqual(rows[0]["receipt"], rows[4]["receipt"])
                for i in (3, 5):
                    self.assertEqual(rows[i]["receipt"], existing["receipt"])
                self.assertEqual(lab.compare(), 2)
                sql = [call.args[0] for call in queries.call_args_list]
                # One snapshot for all six, then one fresh lookup for each
                # candidate, in the order the group arrived.
                self.assertEqual(sum("FROM deliveries" in q for q in sql), 4)

    def test_group_retries_and_verifies_every_replica_receipt(self):
        with temporary_cluster() as lab:
            root, body, reg, _, cfg = self.reviewer(lab)
            messages = [MESSAGE, ident(901)]
            invalid = f"{PIN} {MESSAGE}\n?".encode()
            source = (
                bytearray([len(messages) + 1])
                + len(invalid).to_bytes(4, "big")
                + invalid
            )
            for message in messages:
                provision(root / "registers" / PARTNER / (message + ".json"), reg)
                frame = f"{PIN} {message}\n".encode() + body
                source += len(frame).to_bytes(4, "big") + frame
            with closing(Session(cfg)) as worker:
                inserts = 0
                key_checks = settings = 0
                execute = worker.execute

                def conflict(sql, args=()):
                    nonlocal inserts, key_checks, settings
                    result = execute(sql, args)
                    if "SELECT check_key FROM identity" in sql:
                        key_checks += 1
                    if "SET LOCAL jit" in sql:
                        settings += 1
                    if "INSERT INTO deliveries" in sql:
                        inserts += 1
                        if inserts == 2:
                            worker.conn.execute(
                                "DO $$ BEGIN RAISE EXCEPTION 'retry' USING ERRCODE = '40001'; END $$"
                            )
                    return result

                def deliver():
                    out = io.BytesIO()
                    self.assertEqual(
                        stream_reviews(
                            root, io.BytesIO(source), out, session=worker, grouped=True
                        ),
                        0,
                    )
                    rows = [json.loads(line) for line in out.getvalue().splitlines()]
                    if source[0] == 3:
                        self.assertEqual(rows.pop(0), {"sequence": 1, "status": 422})
                    return rows

                confirm = worker.confirm
                with (
                    patch.object(worker, "execute", conflict),
                    patch.object(worker, "confirm", wraps=confirm) as checks,
                ):
                    rows = deliver()
                self.assertEqual(inserts, 4)
                # One read snapshot followed by two independent write attempts.
                # Recheck the key and restore local settings after rollback.
                self.assertEqual((key_checks, settings), (3, 2))
                self.assertEqual(checks.call_count, 2)
                self.assertEqual([r["status"] for r in rows], [201, 201])
                self.assertEqual(sum(r.get("retries", 0) for r in rows), 1)
                self.assertEqual(lab.compare(), 2)
                replay = deliver()
                self.assertEqual([r["status"] for r in replay], [200, 200])
                self.assertEqual(
                    [r["receipt"] for r in rows], [r["receipt"] for r in replay]
                )
                with patch.object(
                    worker, "confirm", side_effect=StoreFault("replica_mismatch")
                ):
                    self.assertEqual([r["status"] for r in deliver()], [503, 503])

                # Failure while checking a committed group invalidates both
                # connections. The next receipt must not use the closed pair.
                source = bytearray([2])
                for message in (ident(902), ident(903)):
                    provision(root / "registers" / PARTNER / (message + ".json"), reg)
                    frame = f"{PIN} {message}\n".encode() + body
                    source += len(frame).to_bytes(4, "big") + frame
                with patch.object(
                    worker.pair, "confirm", side_effect=StoreFault("replica_mismatch")
                ) as checks:
                    refused = deliver()
                    self.assertEqual(checks.call_count, 1)
                self.assertEqual([r["status"] for r in refused], [503, 503])
                self.assertTrue(all("receipt" not in r for r in refused))
                self.assertEqual([r["status"] for r in deliver()], [200, 200])
                self.assertEqual(lab.compare(), 4)

    def test_serialization_backoff_is_per_worker_and_keeps_receipt_reads_open(self):
        with temporary_cluster() as lab:
            root, body, reg, _, cfg = self.reviewer(lab)
            with closing(Session(cfg)) as worker, closing(Session(cfg)) as peer:
                worker.warm = peer.warm = True
                original = worker.execute
                attempts = []

                def interrupt(sql, args=()):
                    result = original(sql, args)
                    if "INSERT INTO deliveries" in sql:
                        lock = worker.conn.execute(
                            "SELECT mode FROM pg_locks WHERE relation='inventory.deliveries'::regclass AND pid=pg_backend_pid() AND mode='ShareUpdateExclusiveLock'"
                        ).fetchone()
                        attempts.append(lock is not None)
                        if len(attempts) == 1:
                            # Raise a driver error inside the real transaction.
                            # It must roll back without replacing this connection.
                            worker.conn.execute(
                                "DO $$ BEGIN RAISE EXCEPTION 'retry' USING ERRCODE = '40001'; END $$"
                            )
                    return result

                def send(message):
                    return receive(root, PIN, message, body, session=worker)

                with (
                    patch.object(worker, "execute", interrupt),
                    patch("inventory_core.postgres.time") as clock,
                ):
                    clock.monotonic.return_value = 100
                    receipt = send(MESSAGE)
                    self.assertEqual(attempts, [False, True])
                    self.assertTrue(worker.order_writes())
                    self.assertFalse(peer.order_writes())
                    self.assertTrue(102 <= worker.order_until <= 104)
                    with peer.transaction(
                        True, delivery=True, lock=DeliveryLock.ORDERED
                    ):
                        self.assertEqual(send(MESSAGE), receipt | {"status": 200})
                    for i, when in enumerate((101, 105)):
                        clock.monotonic.return_value = when
                        msg = ident(701 + i)
                        provision(root / "registers" / PARTNER / (msg + ".json"), reg)
                        self.assertEqual(send(msg)["status"], 201)
                    self.assertEqual(attempts, [False, True, True, False])
                    worker.note_serialization()
                    worker.close()
                    self.assertEqual(worker.order_until, 0)
            self.assertEqual(lab.compare(), 3)

    def test_loss_of_external_controller_prevents_promotion(self):
        with temporary_cluster(partitions=True) as lab:
            self.assertNotEqual(lab.controller.process.pid, os.getpid())
            with self.assertRaisesRegex(RuntimeError, "not isolated"):
                lab.fence()
            for bad in (
                replace(lab.target, generation=()),
                replace(lab.target, system_id="0"),
                replace(lab.target, volume=(0, 0)),
            ):
                with self.assertRaisesRegex(RuntimeError, "changed"):
                    bad.stop()
            lab.isolate()
            lab.fence()
            # Queue a real response to an earlier request. It has the
            # right controller and restart count but a stale nonce.
            lab.controller.pipe.send_bytes(b"V" + bytes(16))
            with self.assertRaisesRegex(RuntimeError, "invalid fence evidence"):
                lab.promote()
            self.assertTrue(lab.sql("bravo", "SELECT pg_is_in_recovery()"))
            self.assertTrue(lab.controller.pipe.poll(3))
            lab.controller.pipe.recv_bytes(21)
            lab.controller.process.kill()
            lab.controller.process.join(3)
            with self.assertRaisesRegex(RuntimeError, "lost fence controller"):
                lab.promote()
            self.assertTrue(lab.sql("bravo", "SELECT pg_is_in_recovery()"))
            self.assertTrue((lab.volume("alpha") / "db").is_file())
            self.assertEqual(
                (lab.volume("alpha") / "retired").stat().st_mode & 0o777, 0
            )

    def test_delivery_locks_during_a_replication_wait(self):
        with ThreadPoolExecutor(1) as pool, temporary_cluster(partitions=True) as lab:
            *_, cfg = self.reviewer(lab)

            def hold_commit(mode):
                with (
                    closing(Session(cfg)) as writer,
                    writer.transaction(True, delivery=True, lock=mode),
                ):
                    # Generate WAL without changing the expected key.
                    writer.execute("UPDATE identity SET check_key=check_key")

            def try_lock(mode):
                with closing(Session(cfg)) as peer:
                    peer.connect().execute("SET lock_timeout='100ms'")
                    with peer.transaction(True, delivery=True, lock=mode):
                        self.assertEqual(peer.execute("SELECT 1").fetchone(), (1,))

            for held in (DeliveryLock.ORDERED, DeliveryLock.FINAL):
                lab.cut("ack")
                pending = pool.submit(hold_commit, held)
                try:
                    self.assertTrue(lab.link.held.wait(4))
                    wait_for(
                        lambda: lab.sql(
                            "alpha",
                            "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE wait_event='SyncRep' AND usename='reviewer')",
                        ),
                        4,
                    )
                    self.assertFalse(pending.done())
                    if held == DeliveryLock.ORDERED:
                        try_lock(DeliveryLock.CONCURRENT)
                    blocked = (
                        DeliveryLock.ORDERED
                        if held == DeliveryLock.ORDERED
                        else DeliveryLock.CONCURRENT
                    )
                    with self.assertRaises(StoreFault) as caught:
                        try_lock(blocked)
                    self.assertEqual(caught.exception.cause, "delivery_lock_timeout")
                    with (
                        closing(Session(cfg)) as reader,
                        reader.transaction(False, delivery=True),
                    ):
                        self.assertEqual(
                            reader.execute(
                                "SELECT count(*) FROM deliveries"
                            ).fetchone(),
                            (0,),
                        )
                finally:
                    lab.heal()
                pending.result(5)
                try_lock(DeliveryLock.CONCURRENT)
            self.assertEqual(lab.compare(), 0)

    def test_partitioned_receipts_and_unacknowledged_replay(self):
        with ThreadPoolExecutor(1) as pool, temporary_cluster(partitions=True) as lab:
            root, body, reg, path, _ = self.reviewer(lab)

            def rows(node):
                return lab.sql(
                    node,
                    "SELECT count(*) FROM inventory.deliveries",
                    database="reviews",
                )

            def send(message):
                return handle(root, io.BytesIO(f"{PIN} {message}\n".encode() + body))

            def blocked(message, direction):
                lab.cut(direction)
                future = pool.submit(send, message)
                self.assertTrue(lab.link.held.wait(4))
                wait_for(
                    lambda: lab.sql(
                        "alpha",
                        "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE wait_event='SyncRep' AND usename='reviewer')",
                    ),
                    4,
                )
                self.assertFalse(future.done())
                return future

            lab.converge()
            # Only the writer sees the first commit. In the reverse cut
            # both copies are visible but the writer is still waiting.
            for index, direction in enumerate(("wal", "ack"), 1):
                message = ident(index + 100)
                provision(root / "registers" / PARTNER / (message + ".json"), reg)
                future = blocked(message, direction)
                try:
                    if direction == "ack":
                        wait_for(lambda n=index: rows("bravo") == n, 3)
                    self.assertEqual(rows("bravo"), index - int(direction == "wal"))
                    self.assertFalse(future.done())
                finally:
                    lab.heal()
                result = future.result(5)
                self.assertEqual(result["status"], 201)
                self.assertEqual(send(message), result | {"status": 200})

            # Lose the writer with a committed but unreplicated delivery.
            # No receipt can escape. The untouched key must still work later.
            future = blocked(MESSAGE, "wal")
            lab.isolate()
            self.assertEqual(future.result(5), {"status": 503})
            self.assertEqual(send(MESSAGE), {"status": 503})
            self.assertEqual(rows("bravo"), 2)
            lab.fence()
            lab.promote()
            self.assertEqual(lab.fenced.restarts, 4)
            provision(path, lab.config())
            self.assertEqual(send(message), result | {"status": 200})
            result = send(MESSAGE)
            self.assertEqual(result["status"], 201)
            self.assertEqual(send(MESSAGE), result | {"status": 200})
            self.assertEqual(lab.compare(), 3)

    def test_cancel_wait_then_fail_over(self):
        lab = self.enterContext(temporary_cluster())
        lab.monitor.start()
        root, body, reg, path, cfg = self.reviewer(lab)

        def send(payload=body):
            return handle(root, io.BytesIO(f"{PIN} {MESSAGE}\n".encode() + payload))

        for override in (
            {"system_id": "1"},
            {"primary": cfg["primary"] | {"name": "wrong"}},
            {"primary": cfg["standby"], "standby": cfg["primary"]},
        ):
            provision(path, cfg | override)
            self.assertEqual(send(), {"status": 503})
        provision(path, cfg)
        self.assertEqual(lab.compare(), 0)
        with self.assertRaises(RuntimeError):
            lab.promote()

        # Pause replay after the row is staged and before COMMIT. Canceling
        # the replication wait can leave a locally visible commit.
        with closing(Session(cfg)) as session, ThreadPoolExecutor(1) as pool:
            execute = session.execute

            def intercept(sql, args=()):
                result = execute(sql, args)
                if "INSERT INTO deliveries" in sql:
                    lab.pause()
                return result

            with patch.object(session, "execute", intercept):
                future = pool.submit(receive, root, PIN, MESSAGE, body, session=session)
                try:
                    wait_for(
                        lambda: lab.sql(
                            "alpha",
                            "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE wait_event='SyncRep' AND usename='reviewer')",
                        )
                    )
                    self.assertEqual(send(), {"status": 503})
                    self.assertTrue(
                        lab.sql(
                            "alpha",
                            "SELECT pg_cancel_backend(%s)",
                            (session.conn.info.backend_pid,),
                        )
                    )
                    with self.assertRaises(InvalidStore):
                        future.result(5)
                    self.assertEqual(
                        lab.sql(
                            "alpha",
                            "SELECT count(*) FROM inventory.deliveries",
                            database="reviews",
                        ),
                        1,
                    )
                    self.assertEqual(
                        lab.sql(
                            "bravo",
                            "SELECT count(*) FROM inventory.deliveries",
                            database="reviews",
                        ),
                        0,
                    )
                    for payload in (body, body + b" "):
                        self.assertEqual(send(payload), {"status": 503})
                finally:
                    lab.resume()
        replay = send()
        self.assertEqual(replay["status"], 200)
        self.assertEqual(lab.compare(), 1)
        self.assertEqual(send(body + b" "), {"status": 409})
        with closing(Session(cfg)) as active:
            self.assertEqual(receive(root, PIN, MESSAGE, body, session=active), replay)
            self.assertTrue(
                lab.sql(
                    "bravo",
                    "SELECT pg_terminate_backend(%s,3000)",
                    (active.pair.replica.info.backend_pid,),
                )
            )
            with self.assertRaises(InvalidStore):
                receive(root, PIN, MESSAGE, body, session=active)
            self.assertEqual(receive(root, PIN, MESSAGE, body, session=active), replay)
            active.conn.execute("SET synchronous_commit=local")
            with self.assertRaises(InvalidStore):
                receive(root, PIN, MESSAGE, body, session=active)
            self.assertEqual(receive(root, PIN, MESSAGE, body, session=active), replay)
            lab.fence()
            self.assertEqual(lab.fenced.restarts, 2)
            self.assertEqual(send(), {"status": 503})
            # Loss of either half of the fence prevents promotion.
            lab.fenced.data.write_bytes(b"wrong cluster")
            with self.assertRaises(RuntimeError):
                lab.promote()
            lab.fenced.data.write_bytes(lab.fenced.marker)
            lab.fenced.detached.chmod(0o700)
            with self.assertRaises(RuntimeError):
                lab.promote()
            lab.fenced.detached.chmod(0)
            self.assertTrue(lab.sql("bravo", "SELECT pg_is_in_recovery()"))
            lab.promote()
            self.assertEqual(lab.fenced.restarts, 4)
            self.assertEqual(send(), {"status": 503})
            provision(path, lab.config())
            with self.assertRaises(Unavailable):
                receive(root, PIN, MESSAGE, body, session=active)
        self.assertEqual(send(), replay)
        self.assertEqual(lab.compare(), 1)

        # Lose the required standby after promotion. Both an old receipt and
        # a valid new delivery must wait for the original follower to recover.
        other = ident(100)
        provision(root / "registers" / PARTNER / (other + ".json"), reg)
        frame = f"{PIN} {other}\n".encode() + body
        lab.ctl("charlie", "stop", "-m", "immediate")
        self.assertEqual(send(), {"status": 503})
        self.assertEqual(handle(root, io.BytesIO(frame)), {"status": 503})
        self.assertEqual(
            lab.sql(
                "bravo", "SELECT count(*) FROM inventory.deliveries", database="reviews"
            ),
            1,
        )
        lab.ctl("charlie", "-l", lab.root / "charlie" / "server.log", "start")
        wait_for(lambda: lab.linked("bravo", "charlie", True))
        lab.converge()
        self.assertEqual(send(), replay)
        self.assertEqual(handle(root, io.BytesIO(frame))["status"], 201)
        self.assertEqual(lab.compare(), 2)
        windows = lab.monitor.finish()
        for start, row in windows.items():
            if row["samples"]:
                self.assertEqual(row["samples"], lab.monitor.storage[start]["samples"])
        self.assertTrue(any(row["samples"] for row in windows.values()))
        self.assertTrue(
            all(
                set(row)
                <= {
                    "samples",
                    "running",
                    "replica",
                    "wal_io",
                    "wal_lock",
                    "extend",
                    "relation_io",
                    "lock",
                    "other_io",
                    "other",
                    "unavailable",
                }
                for row in windows.values()
            )
        )
