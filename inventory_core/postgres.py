"""Optional receiver store for a local PostgreSQL database or a synchronous pair."""

import os
import pwd
import random
import re
import stat
import time
from contextlib import contextmanager
from enum import Enum
from pathlib import Path

from .replication import PAIR_LOCK_MS, Pair
from .storage import InvalidStore, StoreFault


class DeliveryLock(Enum):
    CONCURRENT = "LOCK TABLE inventory.deliveries IN ROW EXCLUSIVE MODE"
    ORDERED = "LOCK TABLE inventory.deliveries IN SHARE UPDATE EXCLUSIVE MODE"
    FINAL = "LOCK TABLE inventory.deliveries IN SHARE ROW EXCLUSIVE MODE"


class PairConnectTimeout(StoreFault):
    """A paired connection timed out before any transaction could start."""

    def __init__(self):
        super().__init__("database_connection")


class DeliveryLockTimeout(StoreFault):
    """The delivery lock timed out before any read or write. Rollback succeeded."""


class StandbyNotReady(StoreFault):
    """The standby guard failed before the first write and rollback completed."""


class RetryTransaction(StoreFault):
    """The current serializable transaction must be retried from scratch."""


def classify(error, *, connection="database_connection"):
    return {
        "40001": "serialization",
        "40P01": "deadlock",
        "23505": "unique_violation",
        "55P03": "lock_timeout",
        "57014": "statement_cancelled",
        "57P01": "database_shutdown",
        "57P03": "database_starting",
        "53300": "connection_limit",
    }.get(error.sqlstate, "database_error" if error.sqlstate else connection)


def settings(raw):
    if (
        type(raw) is not dict
        or set(raw) != {"socket", "port", "database"}
        or type(raw["port"]) is not int
        or not 0 < raw["port"] < 65536
        or not isinstance(raw["database"], str)
        or not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", raw["database"])
        or not isinstance(raw["socket"], str)
        or not re.fullmatch(r"/[a-zA-Z0-9_./-]+", raw["socket"])
    ):
        raise InvalidStore("invalid local PostgreSQL configuration")
    directory = Path(raw["socket"])
    m = directory.lstat()
    if not stat.S_ISDIR(m.st_mode) or m.st_uid != os.geteuid() or m.st_mode & 0o077:
        raise InvalidStore("expected a private socket directory")
    if any(
        k in os.environ
        for k in ("PGSERVICE", "PGHOSTADDR", "PGOPTIONS", "PGPASSWORD", "PGPASSFILE")
    ):
        raise InvalidStore("unexpected PostgreSQL environment")
    return raw


class Session:
    def __init__(self, config):
        try:
            import psycopg
        except ImportError:
            raise InvalidStore("install the postgres extra") from None
        self.driver = psycopg
        self.retries = 0
        self.lock_waits = {}
        self.warm = False
        self.order_until = 0.0
        self.pair = (
            Pair(psycopg, config)
            if type(config) is dict and "primary" in config
            else None
        )
        self.config = self.pair.config if self.pair else settings(config)
        self.conn = None

    def close(self):
        self.warm = False
        self.order_until = 0.0
        if self.pair:
            self.pair.close()
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def connect(self):
        if self.conn is None or self.conn.closed:
            if self.pair:
                try:
                    self.conn = self.pair.open()
                except self.driver.errors.ConnectionTimeout:
                    raise PairConnectTimeout() from None
                return self.conn
            self.conn = self.driver.connect(
                host=self.config["socket"],
                port=self.config["port"],
                user=pwd.getpwuid(os.geteuid()).pw_name,
                dbname=self.config["database"],
                autocommit=True,
                connect_timeout=3,
                passfile=str(Path(self.config["socket"]) / ".no-password"),
                require_auth="none",
                options="-c search_path=inventory,pg_catalog -c synchronous_commit=on "
                "-c lock_timeout=3000 -c statement_timeout=6000 -c idle_in_transaction_session_timeout=8000",
            )
            if self.conn.execute("SHOW fsync").fetchone() != ("on",):
                self.close()
                raise InvalidStore("database fsync is disabled")
        return self.conn

    @contextmanager
    def transaction(
        self, write, *, delivery=False, lock=DeliveryLock.CONCURRENT, lock_deadline=None
    ):
        waiting = checking = False
        # These stages describe the last operation attempted. A lost COMMIT
        # reply says nothing about which copies of a receipt survived.
        stage = "connection_prewrite"
        try:
            conn = self.connect()
            with conn.transaction():
                conn.execute(
                    "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
                    if write
                    else "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
                )
                # Take the lock before the first SELECT, including the pair guard.
                # Even the last attempt takes its lock before its snapshot.
                # Do not upgrade a lock inside a transaction that already read.
                if delivery and write:
                    # Compute the remaining allowance after reopening the
                    # transaction. A zero lock_timeout disables the limit.
                    shortened = False
                    if lock_deadline is not None:
                        ms = int((lock_deadline - time.monotonic()) * 1000)
                        if ms < 1:
                            raise StoreFault("delivery_lock_timeout")
                        if ms < PAIR_LOCK_MS:
                            conn.execute(f"SET LOCAL lock_timeout = {ms}")
                            shortened = True
                    waiting = True
                    conn.execute(lock.value)
                    waiting = False
                    if shortened:
                        conn.execute("SET LOCAL lock_timeout = DEFAULT")
                if self.pair:
                    checking = delivery and write
                    self.pair.guard(conn)
                    checking = False
                stage = "connection_write"
                yield self
                stage = "connection_commit"
        except (
            self.driver.errors.SerializationFailure,
            self.driver.errors.DeadlockDetected,
            self.driver.errors.UniqueViolation,
        ) as error:
            raise RetryTransaction(classify(error)) from None
        except self.driver.Error as error:
            if waiting and error.sqlstate == "55P03":
                self.lock_waits[lock.name] = self.lock_waits.get(lock.name, 0) + 1
                if (
                    not conn.closed
                    and conn.info.transaction_status
                    == self.driver.pq.TransactionStatus.IDLE
                ):
                    raise DeliveryLockTimeout("delivery_lock_timeout") from None
            self.close()
            if self.pair and delivery and write:
                raise StoreFault(classify(error, connection=stage)) from None
            raise StoreFault(classify(error)) from None
        except InvalidStore as error:
            # Only a rollback from the guard before yield can safely wait.
            # Keep the original connections. Never reconnect to finish a write.
            if (
                checking
                and isinstance(error, StoreFault)
                and error.cause == "standby_guard"
                and not conn.closed
                and not self.pair.replica.closed
                and conn.info.transaction_status
                == self.driver.pq.TransactionStatus.IDLE
            ):
                raise StandbyNotReady(error.cause) from None
            self.close()
            raise

    def confirm(self, token, digest, response, *, deadline=None):
        if self.pair:
            # A previous confirmation in this group can invalidate both
            # connections. Never reconnect between commit and verification.
            if self.conn is None or self.conn.closed:
                raise StoreFault("connection_verify")
            try:
                if deadline is not None:
                    return self.pair.confirm_group(
                        self.conn, token, digest, response, deadline
                    )
                self.pair.confirm(self.conn, token, digest, response)
            except self.driver.Error as error:
                self.close()
                raise StoreFault(
                    classify(error, connection="connection_verify")
                ) from None
            except InvalidStore:
                self.close()
                raise
        return False

    def execute(self, sql, args=()):
        # Only internal SQL literals use positional SQLite placeholders.
        return self.conn.execute(sql.replace("?", "%s"), args)

    def note_serialization(self):
        # The same worker often returns to a busy pair immediately after
        # rollback. Order its writes briefly instead of repeating that race
        # on every frame. Stagger the return to concurrent snapshots.
        if self.pair is not None:
            self.order_until = time.monotonic() + random.uniform(2.0, 4.0)

    def order_writes(self):
        return time.monotonic() < self.order_until or self.starting()

    def starting(self):
        # A small B-tree puts unrelated keys on the same predicate-locked
        # pages. Use one page per writer in the two-gateway deployment as
        # an admission hint, never as a condition for accepting evidence.
        if not self.warm:
            row = self.execute(
                """SELECT pg_relation_size(indexrelid) >=
                      current_setting('block_size')::bigint * 16
                    FROM pg_index WHERE indrelid='inventory.deliveries'::regclass
                    AND indisprimary AND indisvalid"""
            ).fetchone()
            if row is None:
                raise InvalidStore("missing delivery key")
            self.warm = row[0]
        return not self.warm

    def focus_on_indexes(self):
        # Before the first ANALYZE, PostgreSQL can scan the whole observations
        # table for one event. That broadens serializable read dependencies to
        # unrelated reviews. Scope this preference to the rest of this write.
        # A high planner penalty for a necessary scan must not trigger JIT.
        self.execute("SET LOCAL jit = off")
        self.execute("SET LOCAL enable_seqscan = off")
        self.execute("SET LOCAL enable_bitmapscan = off")

    def insert_observations(self, rows):
        if not rows:
            return
        columns = list(map(list, zip(*rows, strict=True)))
        self.execute(
            """INSERT INTO observations
           SELECT * FROM unnest(?::text[],?::text[],?::text[],?::text[],?::smallint[])
           ON CONFLICT DO NOTHING""",
            columns,
        )

    def initialize(self, check_key):
        if (
            self.execute("SELECT to_regnamespace('inventory')").fetchone()[0]
            is not None
        ):
            return
        self.execute("CREATE SCHEMA inventory")
        self.execute("REVOKE ALL ON SCHEMA inventory FROM PUBLIC")
        self.execute(
            "CREATE TABLE identity (check_key text PRIMARY KEY, version integer NOT NULL)"
        )
        self.execute("INSERT INTO identity VALUES(?,1)", (check_key,))
        self.execute("""CREATE TABLE observations (
            event text NOT NULL, line text NOT NULL, review text NOT NULL,
            detail text NOT NULL, voided smallint NOT NULL CHECK(voided IN (0,1)),
            PRIMARY KEY(event,review), UNIQUE(line,review))""")
        self.execute("CREATE INDEX by_review ON observations(review)")
        self.execute(
            "CREATE TABLE counts(slot text NOT NULL,review text PRIMARY KEY,detail text NOT NULL)"
        )
        self.execute("CREATE INDEX by_slot ON counts(slot)")
        self.execute("""CREATE TABLE deliveries(
           token text PRIMARY KEY,digest text NOT NULL,receipt text UNIQUE NOT NULL,
           review text NOT NULL,outcome text NOT NULL,reasons text NOT NULL,
           received_at text NOT NULL DEFAULT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS'))""")

    def check_tables(self, expected):
        rows = self.execute("""SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
           WHERE n.nspname='inventory' AND c.relkind='r' AND c.relpersistence='p'""")
        if {r[0] for r in rows} != expected:
            raise InvalidStore("unexpected PostgreSQL schema")
