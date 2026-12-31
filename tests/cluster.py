"""Disposable PostgreSQL streaming replication. All targets belong to this process."""

import argparse
import hashlib
import json
import os
import pwd
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, suppress
from pathlib import Path

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.fence import ExternalFence, Target, WriterFence
from tests.link import WriterLink

NODES = ("alpha", "bravo", "charlie")
COMMAND_TIMEOUT = 35


def wal_compression():
    mode = os.environ.get("LAB_WAL_COMPRESSION", "off")
    if mode not in ("off", "pglz"):
        raise ValueError("LAB_WAL_COMPRESSION must be off or pglz")
    return mode


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(predicate, seconds=15):
    end = time.monotonic() + seconds
    while True:
        ready = predicate()
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("replication did not converge")
        if ready:
            return
        time.sleep(min(0.05, remaining))
        if time.monotonic() >= end:
            raise TimeoutError("replication did not converge")


class WaitSampler:
    """Sample only the test writer. Counts are observations, not durations."""

    sql = """
        SELECT CASE
            WHEN wait_event_type='IPC' AND wait_event='SyncRep' THEN 'replica'
            WHEN wait_event_type='IO' AND lower(wait_event) IN ('walsync','walwrite') THEN 'wal_io'
            WHEN wait_event_type='LWLock' AND lower(wait_event)='walwrite' THEN 'wal_lock'
            WHEN wait_event_type='IO' AND wait_event='DataFileExtend' THEN 'extend'
            WHEN wait_event_type='IO' AND wait_event IN ('DataFileRead','DataFileWrite') THEN 'relation_io'
            WHEN wait_event_type='Lock' THEN 'lock'
            WHEN wait_event_type='IO' THEN 'other_io'
            WHEN wait_event IS NULL THEN 'running'
            ELSE 'other'
        END, count(*) FROM pg_stat_activity
        WHERE usename='reviewer' AND state='active' GROUP BY 1
    """

    # All values are anonymous counters or byte distances on the local writer.
    # A downstream WAL position is the last report received by the writer.
    @staticmethod
    def io_sql(version):
        # PostgreSQL 17 moved checkpoint totals to a dedicated view. In 18
        # WAL writes and syncs are reported per backend type in pg_stat_io.
        checkpoints = (
            "num_timed + num_requested, buffers_written"
            if version >= 170000
            else "checkpoints_timed + checkpoints_req, buffers_checkpoint"
        )
        join = "CROSS JOIN pg_stat_checkpointer" if version >= 170000 else ""
        wal = "wal_write, wal_sync, round(wal_write_time*1000)::bigint, round(wal_sync_time*1000)::bigint"
        if version >= 180000:
            wal = "io.n_writes, io.n_syncs, io.write_us, io.sync_us"
            join += """
              CROSS JOIN (SELECT coalesce(sum(writes),0)::bigint AS n_writes,
                       coalesce(sum(fsyncs),0)::bigint AS n_syncs,
                       round(coalesce(sum(write_time),0)*1000)::bigint AS write_us,
                       round(coalesce(sum(fsync_time),0)*1000)::bigint AS sync_us
                     FROM pg_stat_io WHERE object='wal') io
            """
        return f"""
        SELECT {wal}, wal_bytes::bigint, wal_records, wal_fpi, wal_buffers_full,
               {checkpoints}, buffers_clean,
               clients.n_writes, clients.n_syncs,
               (SELECT count(*) FROM pg_stat_activity
                     WHERE backend_type='autovacuum worker'),
               (sent_lsn - write_lsn)::bigint,
               (write_lsn - flush_lsn)::bigint,
               (flush_lsn - replay_lsn)::bigint
        FROM pg_stat_wal CROSS JOIN pg_stat_bgwriter {join}
        CROSS JOIN (SELECT coalesce(sum(writes),0)::bigint AS n_writes,
                           coalesce(sum(fsyncs),0)::bigint AS n_syncs
                    FROM pg_stat_io WHERE backend_type='client backend' AND object='relation') clients
        LEFT JOIN (SELECT * FROM pg_stat_replication WHERE sync_state='sync') r
            ON true
        """

    counters = (
        "writes",
        "syncs",
        "write_us",
        "sync_us",
        "bytes",
        "wal_records",
        "full_page_images",
        "wal_buffers_full",
        "checkpoints",
        "checkpoint_buffers",
        "clean_buffers",
        "backend_buffers",
        "backend_syncs",
    )

    def read_io(self, connection, bucket, node):
        sql = self.io_sql(connection.info.server_version)
        row = connection.execute(sql).fetchone()
        # A negative byte distance cannot describe replication lag. Request
        # one fresh autocommit snapshot and report the extra observation.
        if any(size is not None and size < 0 for size in row[-3:]):
            self.storage.setdefault(bucket, Counter())["position_rechecks"] += 1
            row = connection.execute(sql).fetchone()
        self.record_io(bucket, node, row)

    def record_io(self, bucket, node, row):
        if any(size is not None and size < 0 for size in row[-3:]):
            raise RuntimeError("invalid WAL positions")
        counts = self.storage.setdefault(bucket, Counter())
        counts["samples"] += 1
        values = row[: len(self.counters)]
        if self.previous is not None and self.previous[0] == node:
            for name, now, old in zip(
                self.counters, values, self.previous[1], strict=True
            ):
                if now < old:
                    raise RuntimeError("writer statistics reset during trial")
                if now > old:
                    counts[name] += now - old
        self.previous = node, values
        workers, *gaps = row[len(self.counters) :]
        if workers:
            counts["autovacuum"] += workers
        if None in gaps:
            counts["missing_peer"] += 1
            return
        for stage, size in zip(("send", "flush", "replay"), gaps, strict=True):
            if size:
                counts[stage + "_behind"] += 1
                counts[stage + "_peak_bytes"] = max(counts[stage + "_peak_bytes"], size)

    def __init__(self, lab):
        self.lab = lab
        self.windows = {}
        self.storage = {}
        self.previous = None
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.failed = True

    def start(self):
        self.start_time = time.monotonic()
        self.thread.start()

    def sample(self):
        import psycopg

        connection = None
        node = None
        try:
            while not self.stop.is_set():
                bucket = int((time.monotonic() - self.start_time) // 5) * 5
                counts = self.windows.setdefault(bucket, Counter())
                try:
                    writer = self.lab.primary
                    if node != writer and connection is not None:
                        connection.close()
                        connection = None
                    if connection is None:
                        node = writer
                        connection = psycopg.connect(
                            host=str(self.lab.root),
                            port=self.lab.ports[node],
                            dbname="reviews",
                            user=self.lab.user,
                            autocommit=True,
                            require_auth="none",
                            connect_timeout=2,
                            options="-c statement_timeout=1500",
                        )
                    waits = dict(connection.execute(self.sql).fetchall())
                    self.read_io(connection, bucket, node)
                    counts.update(waits)
                    counts["samples"] += 1
                except psycopg.Error:
                    counts["unavailable"] += 1
                    if connection is not None:
                        connection.close()
                        connection = None
                self.stop.wait(0.05)
            self.failed = False
        finally:
            if connection is not None:
                connection.close()

    def finish(self):
        self.stop.set()
        self.thread.join(timeout=5)
        if (
            self.thread.is_alive()
            or self.failed
            or not any(w["samples"] for w in self.windows.values())
        ):
            raise RuntimeError("writer sampling failed")
        return self.windows


class Lab:
    def __init__(self, root, partitions=False):
        self.partitions = partitions
        self.link = None
        self.rejoin_incomplete = False
        self.controller = None
        self.checks = Counter()
        self.root = root
        self.bin = Path(os.environ["LAB_PG_BIN"])
        if not self.bin.is_absolute() or os.geteuid() == 0:
            raise ValueError(
                "use an absolute PostgreSQL bin directory as an unprivileged user"
            )
        self.active = set()
        self.fenced = None
        self.storage = {}
        self.wal_root = None
        self.wal_device = None
        self.wal_dirs = {}
        self.monitor = WaitSampler(self)
        self.ports = {}
        for node in NODES:
            port = free_port()
            while port in self.ports.values():
                port = free_port()
            self.ports[node] = port
        buffers = os.environ.get("LAB_BUFFER_MB", "32")
        if buffers not in ("32", "128"):
            raise ValueError("LAB_BUFFER_MB must be 32 or 128")
        self.buffer_mb = int(buffers)
        self.wal_compression = wal_compression()
        self.wal_sync = os.environ.get("LAB_WAL_SYNC", "")
        if self.wal_sync not in ("", "fsync_writethrough"):
            raise ValueError("LAB_WAL_SYNC must be fsync_writethrough or unset")
        self.user = pwd.getpwuid(os.geteuid()).pw_name
        self.primary, self.standby = NODES[:2]

    def public_port(self, name):
        if name == "alpha" and self.link is not None:
            return self.link.port
        return self.ports[name]

    def volume(self, name):
        return self.storage.get(name, self.root / name)

    def redirect(self, temporary):
        # Paths are freshly created children. Never open a caller's data directory.
        mode = os.environ.get("LAB_STORAGE", "")
        # The cascading node stays on the default filesystem in split
        # mode. After promotion it must still be separate from bravo.
        nodes = {
            "": (),
            "senders": (),
            "bootstrap": ("bootstrap",),
            "writer": ("alpha",),
            "candidate": ("bravo",),
            "pair": ("alpha", "bravo"),
            "followers": ("bravo", "charlie"),
            "database": NODES,
            "all": NODES,
            "split": ("alpha",),
            "split-all": ("alpha",),
            "isolated": ("alpha",),
        }.get(mode)
        if nodes is None:
            raise ValueError("unknown storage selection")
        roots = [(Path(os.environ["LAB_STORAGE_ROOT"]), nodes)] if nodes else []
        if mode in ("split", "split-all", "isolated"):
            roots.append((Path(os.environ["LAB_STANDBY_ROOT"]), ("bravo",)))
        if mode == "isolated":
            roots.append((Path(os.environ["LAB_CASCADE_ROOT"]), ("charlie",)))
        # Validate all destinations before creating any node.
        devices = {self.root.stat().st_dev}
        placed = set()
        for base, names in roots:
            st = base.lstat()
            if (
                not base.is_absolute()
                or not stat.S_ISDIR(st.st_mode)
                or st.st_uid != os.geteuid()
                or st.st_mode & 0o077
                or st.st_dev in devices
            ):
                raise ValueError("provide a private parent on a separate filesystem")
            devices.add(st.st_dev)
            placed.update(names)
        if raw := os.environ.get("LAB_WAL_ROOT"):
            base = Path(raw)
            st = base.lstat()
            data_devices = devices.copy()
            if placed.issuperset(NODES):
                data_devices.remove(self.root.stat().st_dev)
            if (
                not base.is_absolute()
                or ".." in base.parts
                or not stat.S_ISDIR(st.st_mode)
                or st.st_uid != os.geteuid()
                or st.st_mode & 0o077
                or st.st_dev in data_devices
            ):
                raise ValueError(
                    "provide a private WAL parent separate from every data volume"
                )
            self.wal_root = Path(
                temporary.enter_context(
                    tempfile.TemporaryDirectory(prefix="inv-wal-", dir=base)
                )
            )
            self.wal_device = st.st_dev
        for base, names in roots:
            for name in names:
                folder = temporary.enter_context(
                    tempfile.TemporaryDirectory(prefix="inv-" + name + "-", dir=base)
                )
                self.storage[name] = Path(folder)

    def wal_path(self, node):
        return self.wal_root / node

    def pin_wal(self, node):
        if self.wal_root is None:
            return
        target = self.wal_path(node)
        info = target.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_dev != self.wal_device
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
        ):
            raise RuntimeError("unsafe WAL directory")
        self.wal_dirs[node] = info
        self.verify_wal()

    def verify_wal(self):
        for node, original in self.wal_dirs.items():
            target = self.wal_path(node)
            info = target.lstat()
            if (
                not os.path.samestat(info, original)
                or info.st_mode & 0o077
                or info.st_uid != os.geteuid()
            ):
                raise RuntimeError("WAL directory replaced")
            if node == "alpha" and self.fenced is not None:
                # The fence has detached the former writer's data directory.
                continue
            link = self.volume(node) / "db" / "pg_wal"
            if not link.is_symlink() or link.readlink() != target:
                raise RuntimeError("unexpected WAL target")

    @staticmethod
    def initialize(command, root, timeout):
        # initdb starts a bootstrap server. Keep both in a private process
        # group so neither can keep writing into a failed lab during cleanup.
        with subprocess.Popen(
            command,
            cwd=root,
            env={"PATH": os.environ["PATH"], "LC_ALL": "C"},
            stdout=subprocess.DEVNULL,
            start_new_session=True,
        ) as child:
            try:
                code = child.wait(timeout=timeout)
            except subprocess.TimeoutExpired as exc:
                with suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGKILL)
                # Reap the leader, then let any in-flight writes in its
                # bootstrap helpers finish before removing the scratch tree.
                child.wait()
                end = time.monotonic() + 5
                while True:
                    try:
                        os.killpg(child.pid, 0)
                    except ProcessLookupError:
                        break
                    except PermissionError:
                        # macOS can still report a dying group without
                        # signalable members. Require it to disappear.
                        pass
                    if time.monotonic() >= end:
                        raise TimeoutError(
                            "initdb helpers still running after kill"
                        ) from exc
                    time.sleep(0.05)
                raise
            if code:
                raise subprocess.CalledProcessError(code, command)

    def run(self, *args, deadline=None):
        timeout = COMMAND_TIMEOUT if deadline is None else deadline - time.monotonic()
        if timeout <= 0:
            raise subprocess.TimeoutExpired(args, COMMAND_TIMEOUT)
        command = list(map(str, args))
        if args[0] == self.bin / "initdb" and "--sync-only" not in args:
            self.initialize(command, self.root, timeout)
            return
        subprocess.run(
            command,
            cwd=self.root,
            env={"PATH": os.environ["PATH"], "LC_ALL": "C"},
            stdout=subprocess.DEVNULL,
            check=True,
            timeout=timeout,
        )

    def certs(self):
        ca = self.root / "ca.pem"
        key = self.root / "ca.key"
        self.run(
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-days",
            2,
            "-subj",
            "/CN=Review test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-keyout",
            key,
            "-out",
            ca,
        )
        for i, name in enumerate((*NODES, "reviewer"), 1):
            path = self.root / name
            path.mkdir(mode=0o700)
            (path / "ca.pem").write_bytes(ca.read_bytes())
            (path / "ext").write_text(
                f"subjectAltName=DNS:{name}\nextendedKeyUsage=clientAuth,serverAuth\n"
            )
            self.run(
                "openssl",
                "req",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-subj",
                f"/CN={name}",
                "-keyout",
                path / "key.pem",
                "-out",
                path / "cert.csr",
            )
            self.run(
                "openssl",
                "x509",
                "-req",
                "-days",
                2,
                "-in",
                path / "cert.csr",
                "-CA",
                ca,
                "-CAkey",
                key,
                "-set_serial",
                i,
                "-extfile",
                path / "ext",
                "-out",
                path / "cert.pem",
            )
            for n in ("key.pem", "cert.pem", "ca.pem"):
                (path / n).chmod(0o600)

    def ctl(self, node, *args):
        self.run(
            self.bin / "pg_ctl", "-D", self.volume(node) / "db", "-w", "-t", "25", *args
        )

    def connect(self, node, database):
        import psycopg

        return psycopg.connect(
            host=str(self.root),
            port=self.ports[node],
            user=self.user,
            dbname=database,
            autocommit=True,
            connect_timeout=2,
            require_auth="none",
            options="-c synchronous_commit=local -c statement_timeout=10000",
        )

    def sql(self, node, query, params=None, database="reviews"):
        with self.connect(node, database) as db:
            r = db.execute(query, params)
            return r.fetchone()[0] if r.description else None

    def restore_archive(self, archive, dest):
        # Most entries belong to separate databases. Extract disjoint trees
        # concurrently under one deadline, including the non-database files.
        deadline = time.monotonic() + COMMAND_TIMEOUT
        manifest = (archive / "backup_manifest").read_bytes()
        databases = set()
        for entry in json.loads(manifest)["Files"]:
            path = entry["Path"].split("/")
            if path[0] == "base" and len(path) == 3 and path[1].isdecimal():
                databases.add("base/" + path[1])
        self.unpack(archive / "base.tar.gz", dest, databases, deadline)
        (dest / "backup_manifest").write_bytes(manifest)

    def unpack(self, archive, dest, databases, deadline):
        dest.mkdir(mode=0o700)
        (dest / "base").mkdir(mode=0o700)
        extract = ("/usr/bin/tar", "-xmzf", archive, "-C", dest)

        def unpack(selection):
            self.run(*extract, selection, deadline=deadline)

        # Keep extraction bounded even if the backup contains extra databases.
        with ThreadPoolExecutor(max_workers=5) as pool:
            tasks = [
                pool.submit(unpack, name) for name in ["--exclude=base", *databases]
            ]
            for task in tasks:
                task.result()

    def seed_followers(self):
        # No traffic is admitted during bootstrap. Fetch the WAL from this
        # quiet primary in one process, so a timeout cannot orphan a streamer.
        first, second = (self.volume(n) / "db" for n in NODES[1:])
        if any(os.path.lexists(d) for d in (first, second)):
            raise RuntimeError("replica directory already exists")
        # Keep filesystem metadata updates off the replication connection.
        # The tar backup fetches the log even when the primary uses --waldir.
        archive = self.root / "seed"
        self.run(
            self.bin / "pg_basebackup",
            "-F",
            "tar",
            "-Z",
            "1",
            "-D",
            archive,
            "-h",
            self.root,
            "-p",
            self.ports["alpha"],
            "-U",
            self.user,
            "-w",
            "-X",
            "fetch",
            "-c",
            "fast",
        )
        verify = (self.bin / "pg_verifybackup", "-e", "-q")
        self.restore_archive(archive, first)
        self.run(self.bin / "initdb", "--sync-only", "-D", first)
        self.run(*verify, first)
        # Only copy an unopened, verified image. Use copy-on-write where
        # available on macOS. Hard links would share mutable database pages.
        clone = (
            sys.platform == "darwin"
            and first.stat().st_dev == second.parent.stat().st_dev
        )
        self.run("/bin/cp", "-cR" if clone else "-R", first, second)
        self.run(self.bin / "initdb", "--sync-only", "-D", second)
        self.run(*verify, second)
        if self.wal_root is not None:
            # Relocate only unopened, verified copies. Keep the original
            # outside PGDATA until cleanup and verify the linked image too.
            for node, data in zip(NODES[1:], (first, second), strict=True):
                source = data / "pg_wal"
                target = self.wal_path(node)
                if os.path.lexists(target) or not stat.S_ISDIR(source.lstat().st_mode):
                    raise RuntimeError("unexpected replica WAL directory")
                self.run("/bin/cp", "-R", source, target)
                self.run("/usr/bin/diff", "-qr", source, target)
                source.rename(data.parent / "seed-wal")
                source.symlink_to(target)
                self.run(self.bin / "initdb", "--sync-only", "-D", data)
                self.run(*verify, data)

    def seed_primary(self, data):
        if os.path.lexists(data):
            raise RuntimeError("primary directory already exists")
        scratch = self.storage.get("bootstrap")
        deadline = time.monotonic() + COMMAND_TIMEOUT
        with ExitStack() as temporary:
            src = data
            if scratch is not None:
                stage = Path(
                    temporary.enter_context(tempfile.TemporaryDirectory(dir=scratch))
                )
                src = stage / "db"
            self.run(
                self.bin / "initdb",
                "-D",
                src,
                *(["--waldir", self.wal_path("alpha")] if self.wal_root else []),
                "--auth-local=peer",
                "--auth-host=scram-sha-256",
                "--data-checksums",
                "--no-locale",
                "-E",
                "UTF8",
                deadline=deadline,
            )
            if scratch is None:
                return
            # The isolated catalog is new for every run. Never start it, reuse
            # an identifier or leave live data on the bootstrap filesystem.
            archive = stage / "primary.tar.gz"
            # macOS otherwise spools a metadata record per file on the
            # system volume. The new catalog only needs its Unix modes.
            options = ["--no-mac-metadata"] if sys.platform == "darwin" else []
            self.run(
                "/usr/bin/tar",
                *options,
                "-czf",
                archive,
                "-C",
                src,
                *(p.name for p in sorted(src.iterdir())),
                deadline=deadline,
            )
            databases = {
                "base/" + p.name for p in (src / "base").iterdir() if p.name.isdecimal()
            }
            self.unpack(archive, data, databases, deadline)
            self.run("/usr/bin/diff", "-qr", src, data, deadline=deadline)
            self.run(self.bin / "initdb", "--sync-only", "-D", data, deadline=deadline)
            self.run(
                self.bin / "pg_checksums", "--check", "-D", data, deadline=deadline
            )

    def stream_settings(self, name, upstream, port):
        directory = self.root / name
        return f"host={upstream} hostaddr=127.0.0.1 port={port} user={name} application_name={name} sslmode=verify-full sslcert={directory}/cert.pem sslkey={directory}/key.pem sslrootcert={directory}/ca.pem gssencmode=disable"

    def start(self, name, upstream=None, downstream=None):
        directory = self.root / name
        data = self.volume(name) / "db"
        if not upstream:
            start = time.monotonic()
            self.seed_primary(data)
            elapsed = time.monotonic() - start
            if elapsed >= COMMAND_TIMEOUT:
                raise subprocess.TimeoutExpired(
                    "primary initialization", COMMAND_TIMEOUT
                )
            self.primary_ms = round(elapsed * 1000)
        else:
            (data / "standby.signal").touch()
        self.pin_wal(name)
        opts = f"""
listen_addresses = '127.0.0.1'
port = {self.ports[name]}
unix_socket_directories = '{self.root}'
unix_socket_permissions = 0700
cluster_name = '{name}'
ssl = on
ssl_min_protocol_version = 'TLSv1.3'
ssl_ca_file = '{directory}/ca.pem'
ssl_cert_file = '{directory}/cert.pem'
ssl_key_file = '{directory}/key.pem'
wal_level = replica
wal_compression = '{self.wal_compression}'
hot_standby = on
wal_keep_size = '128MB'
shared_buffers = '{self.buffer_mb}MB'
track_wal_io_timing = on
max_connections = 56
wal_receiver_status_interval = '1s'
synchronous_standby_names = '{downstream or ""}'
log_min_error_statement = panic
log_parameter_max_length_on_error = 0
"""
        if self.wal_sync:
            opts += "wal_sync_method = fsync_writethrough\n"
        if upstream:
            stream = self.stream_settings(name, upstream, self.public_port(upstream))
            opts += f"primary_conninfo='{stream}'\n"
        (data / "postgresql.auto.conf").write_text(opts)
        rules = "local all all peer\nlocal replication all peer\nhostssl reviews reviewer 127.0.0.1/32 cert\n"
        if downstream:
            rules += f"hostssl replication {downstream} 127.0.0.1/32 cert\n"
        (data / "pg_hba.conf").write_text(rules)
        self.active.add(name)
        try:
            self.ctl(name, "-l", directory / "server.log", "start")
        except Exception:
            if (directory / "server.log").exists():
                print((directory / "server.log").read_text()[-700:], file=sys.stderr)
            raise

    def linked(self, node, peer, sync):
        return self.sql(
            node,
            """SELECT EXISTS (
            SELECT FROM pg_stat_replication r JOIN pg_stat_ssl s USING(pid)
             WHERE r.application_name=%s AND r.usename=%s AND r.state='streaming'
               AND s.ssl AND s.version='TLSv1.3' AND (NOT %s OR r.sync_state='sync'))""",
            (peer, peer, sync),
        )

    def wait_link(self, node, peer, sync):
        self.wait_replication(lambda: self.linked(node, peer, sync))

    def wait_replication(self, predicate):
        import psycopg

        # A slow connection to the local monitor supplies no evidence that
        # the link is ready. Keep polling within the same convergence budget.
        def ready():
            try:
                return predicate()
            except psycopg.errors.ConnectionTimeout:
                self.checks["link_timeouts"] += 1
                return False

        wait_for(ready)

    def configure_primary(self):
        import psycopg

        # These changes are cluster-wide. Keep one connection to template1
        # through the rename. A failed handshake can be retried once, but
        # any error after dispatch leaves the outcome of the DDL uncertain.
        try:
            session = self.connect("alpha", "template1")
        except psycopg.errors.ConnectionTimeout:
            session = self.connect("alpha", "template1")
        with session as db:
            db.execute("ALTER DATABASE postgres RENAME TO reviews")
            for name in ("bravo", "charlie"):
                db.execute(f"CREATE ROLE {name} LOGIN REPLICATION")
            db.execute("CREATE ROLE reviewer LOGIN")
            db.execute("ALTER DATABASE reviews OWNER TO reviewer")

    def prepare(self):
        self.certs()
        self.start("alpha", downstream="bravo")
        self.configure_primary()
        script = Path(__file__).resolve().parents[1] / "gateway" / "replication.sql"
        self.run(
            self.bin / "psql",
            "-X",
            "-w",
            "-v",
            "ON_ERROR_STOP=1",
            "-h",
            self.root,
            "-p",
            self.ports["alpha"],
            "-d",
            "reviews",
            "-c",
            "SET synchronous_commit = local",
            "-f",
            script,
        )
        self.system_id = self.sql(
            "alpha", "SELECT system_identifier::text FROM pg_control_system()"
        )
        self.target = Target.capture(self)
        if self.partitions:
            self.link = WriterLink(self.ports["alpha"])
            self.controller = ExternalFence(self.target)
        self.seed_followers()
        self.start("bravo", "alpha", "charlie")
        self.wait_link("alpha", "bravo", True)
        self.start("charlie", "bravo")
        self.wait_link("bravo", "charlie", False)
        self.converge()
        for node in NODES:
            if not self.sql(
                node,
                """SELECT pg_size_bytes(current_setting('shared_buffers'))=%s
                       AND current_setting('track_wal_io_timing')='on'
                       AND current_setting('fsync')='on'
                       AND current_setting('full_page_writes')='on'
                       AND current_setting('data_checksums')='on'""",
                (self.buffer_mb * 1024 * 1024,),
            ):
                raise RuntimeError("unexpected lab storage settings")
            if self.sql(node, "SHOW wal_compression") != self.wal_compression:
                raise RuntimeError("unexpected WAL compression")
            actual = self.sql(node, "SHOW wal_sync_method")
            if not actual or (self.wal_sync and self.wal_sync != actual):
                raise RuntimeError("unexpected WAL sync method")
            self.wal_sync = actual

    def config(self):
        def node(n):
            return dict(name=n, address="127.0.0.1", port=self.public_port(n))

        return dict(
            database="reviews",
            user="reviewer",
            identity=str(self.root / "reviewer"),
            system_id=self.system_id,
            primary=node(self.primary),
            standby=node(self.standby),
        )

    def pause(self):
        self.sql(self.standby, "SELECT pg_wal_replay_pause()")
        wait_for(
            lambda: (
                self.sql(self.standby, "SELECT pg_get_wal_replay_pause_state()")
                == "paused"
            )
        )

    def resume(self):
        self.sql(self.standby, "SELECT pg_wal_replay_resume()")
        self.converge()

    def converge(self):
        # A flush can end inside a record. Commit a small marker on the
        # disposable writer so every peer has a complete record to replay.
        lsn = self.sql(
            self.primary,
            "SELECT pg_logical_emit_message(true, 'inventory-lab', 'sync')::text",
        )
        for peer in sorted(self.active - {self.primary}):
            self.wait_replay(peer, lsn)

    def wait_replay(self, peer, target):
        first = gap = received = replayed = None
        samples = 0
        timeouts = self.checks["link_timeouts"]

        def caught_up():
            nonlocal first, gap, samples, received, replayed
            gap, received, replayed = self.sql(
                peer,
                """WITH position AS MATERIALIZED (
                       SELECT pg_last_wal_replay_lsn() AS replay
                   )
                   SELECT json_build_array((%s::pg_lsn - replay)::bigint,
                        pg_last_wal_receive_lsn()::text, replay::text) FROM position""",
                (target,),
            )
            if samples == 0:
                first = gap
            samples += 1
            return gap is not None and gap <= 0

        try:
            self.wait_replication(caught_up)
        except TimeoutError as exc:
            raise TimeoutError(
                f"replication did not converge peer={peer} samples={samples} "
                f"first_gap_bytes={first} last_gap_bytes={gap} "
                f"link_timeouts={self.checks['link_timeouts'] - timeouts} "
                f"target={target} replay={replayed} receive={received}"
            ) from exc

    def replication_port(self):
        return self.sql(
            "alpha",
            """SELECT (SELECT client_port FROM pg_stat_replication
                       WHERE application_name='bravo' AND usename='bravo' AND state='streaming')""",
        )

    def cut(self, direction):
        self.link.pause(self.replication_port(), direction)

    def heal(self):
        direction = self.link.resume(self.replication_port())
        self.converge()
        self.checks[direction] += 1

    def drain_writer(self):
        # Only a planned handoff can rely on a live replication stream.
        # Reject new client sockets and wait out in-flight transactions.
        port = self.replication_port()
        if not port or not self.linked("alpha", "bravo", True):
            raise RuntimeError("missing synchronous replication stream")
        self.link.quiesce(port)
        wait_for(
            lambda: self.sql(
                "alpha",
                "SELECT NOT EXISTS (SELECT FROM pg_stat_activity WHERE usename='reviewer')",
            )
        )
        self.converge()
        if self.replication_port() != port or not self.linked("alpha", "bravo", True):
            raise RuntimeError("replication stream changed during handoff")

    def isolate(self, *, drain=False):
        try:
            if drain:
                self.drain_writer()
        finally:
            self.link.isolate()
        self.link.verify_isolation()
        if drain:
            # Closing the relay can precede the WAL sender's exit.
            wait_for(
                lambda: self.sql(
                    "alpha", "SELECT NOT EXISTS (SELECT FROM pg_stat_replication)"
                )
            )
            self.checks["wal_drained"] += 1
        if not self.sql("alpha", "SELECT NOT pg_is_in_recovery()"):
            raise RuntimeError("expected a running primary behind the partition")
        self.checks["isolated_live_writer"] += 1
        try:
            self.promote()
        except RuntimeError as exc:
            if str(exc) != "fence the writer first":
                raise
        else:
            raise RuntimeError("network failure alone allowed promotion")
        if not self.sql("bravo", "SELECT pg_is_in_recovery()"):
            raise RuntimeError("unfenced promotion")
        self.checks["promotion_veto"] += 1

    def switch_receiver(self, *, direct):
        # Only the lab standby changes route. The gateway endpoints and
        # the isolated relay remain untouched, including during cleanup.
        from psycopg import sql

        port = self.ports["alpha"] if direct else self.link.port
        stream = self.stream_settings("bravo", "alpha", port)
        self.sql(
            "bravo",
            sql.SQL("ALTER SYSTEM SET primary_conninfo TO {}").format(
                sql.Literal(stream)
            ),
        )
        if not self.sql("bravo", "SELECT pg_reload_conf()"):
            raise RuntimeError("standby configuration reload failed")
        self.wait_replication(
            lambda: self.sql(
                "bravo", "SELECT current_setting('primary_conninfo') = %s", (stream,)
            )
        )

    def replay_gap(self):
        gap = self.sql(
            "bravo",
            """SELECT (pg_last_wal_receive_lsn() - pg_last_wal_replay_lsn())::bigint
            FROM pg_control_system() WHERE system_identifier::text=%s
              AND current_setting('cluster_name')='bravo' AND pg_is_in_recovery()
              AND pg_get_wal_replay_pause_state()='not paused'""",
            (self.system_id,),
        )
        if gap is None or gap < 0:
            raise RuntimeError("cannot establish standby position")
        return gap

    def rejoin(self):
        # An abrupt partition can strand part of a WAL record. Only a
        # reachable, still trusted writer can complete it before fencing.
        if (
            not self.partitions
            or self.fenced is not None
            or self.primary != "alpha"
            or self.checks["isolated_live_writer"] != 1
            or self.checks["wal_drained"]
            or self.checks["rejoin_checks"]
        ):
            raise RuntimeError("expected an isolated live writer")
        self.link.verify_isolation()
        self.verify_wal()
        self.rejoin_incomplete = True
        self.checks["rejoin_checks"] += 1
        gap = self.replay_gap()
        self.checks["rejoin_bytes"] = gap
        if not gap:
            self.rejoin_incomplete = False
            return

        def isolated_primary():
            self.link.verify_isolation()
            if Target.capture(self) != self.target or not self.sql(
                "alpha",
                """SELECT system_identifier::text=%s
                AND current_setting('cluster_name')='alpha' AND NOT pg_is_in_recovery()
                AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE usename='reviewer')
                FROM pg_control_system()""",
                (self.system_id,),
            ):
                raise RuntimeError("cannot verify isolated primary")

        isolated_primary()
        try:
            self.switch_receiver(direct=True)
            self.wait_link("alpha", "bravo", True)
            isolated_primary()
            self.converge()
            isolated_primary()
        finally:
            self.switch_receiver(direct=False)
        self.wait_replication(lambda: self.replication_port() is None)
        self.wait_candidate()
        self.link.verify_isolation()
        self.checks["wal_rejoined"] += 1
        self.rejoin_incomplete = False

    def fence(self):
        if self.primary != "alpha" or "alpha" not in self.active:
            raise RuntimeError("expected the initial writer")
        self.verify_wal()
        if self.partitions:
            self.link.verify_isolation()
            fence = self.controller
        else:
            self.target.stop()
            fence = WriterFence(self.target)
        fence.acquire()
        self.active.remove("alpha")
        self.fenced = fence
        fence.challenge()
        if self.partitions:
            self.checks["external_fence"] += 1

    def wait_candidate(self):
        # Use one local autocommit session for fresh snapshots. Opening it
        # and retrying any handshake timeout share the original deadline.
        db = first = gap = state = connected = previous = received = None
        moved = False
        samples = 0

        def replayed():
            nonlocal db, first, gap, state, connected
            nonlocal previous, received, moved, samples
            if db is None:
                db = stack.enter_context(self.connect("bravo", "reviews"))
            identity, gap, state, connected, position, received = db.execute(
                """WITH candidate AS MATERIALIZED (
                       SELECT pg_last_wal_replay_lsn() AS replay,
                              pg_last_wal_receive_lsn() AS received
                   )
                   SELECT system_identifier::text = %s
                          AND current_setting('cluster_name')='bravo'
                          AND pg_is_in_recovery(),
                          (received - replay)::bigint,
                          CASE WHEN pg_is_in_recovery() THEN pg_get_wal_replay_pause_state() END,
                          EXISTS (SELECT FROM pg_stat_wal_receiver), replay::text, received::text
                   FROM candidate, pg_control_system()""",
                (self.system_id,),
            ).fetchone()
            if identity is not True:
                raise RuntimeError("unexpected promotion candidate")
            if samples == 0:
                first = gap
            if previous is not None and position is not None and position != previous:
                moved = True
            previous = position
            samples += 1
            return (
                gap == 0
                and position is not None
                and position == received
                and state == "not paused"
                and connected is False
            )

        with ExitStack() as stack:
            try:
                self.wait_replication(replayed)
            except TimeoutError as exc:
                raise TimeoutError(
                    f"candidate replay unverified samples={samples} first_gap_bytes={first} "
                    f"last_gap_bytes={gap} state={state} connected={connected} replay_moved={moved} "
                    f"replay={previous} receive={received}"
                ) from exc

    def promote(self):
        if (
            self.active != {"bravo", "charlie"}
            or self.primary != "alpha"
            or self.fenced is None
        ):
            raise RuntimeError("fence the writer first")
        if self.rejoin_incomplete:
            raise RuntimeError("incomplete replication recovery")
        self.verify_wal()
        self.wait_candidate()
        if self.partitions:
            self.link.verify_isolation()
        self.fenced.verify()
        self.ctl("bravo", "promote")
        self.wait_link("bravo", "charlie", True)
        self.fenced.challenge()
        if self.partitions:
            self.link.verify_isolation()
        self.primary, self.standby = "bravo", "charlie"
        self.converge()

    def compare(self):
        import psycopg

        self.verify_wal()
        self.converge()
        if self.fenced is not None:
            self.fenced.verify()
        results = []
        for node in sorted(self.active):
            digest = hashlib.sha256()
            with psycopg.connect(
                host=str(self.root),
                port=self.ports[node],
                dbname="reviews",
                user=self.user,
                autocommit=True,
                require_auth="none",
            ) as db:
                for table in ("identity", "counts", "deliveries", "observations"):
                    with (
                        db.cursor() as cur,
                        cur.copy(
                            f"COPY (SELECT * FROM inventory.{table} t ORDER BY t) TO STDOUT"
                        ) as rows,
                    ):
                        digest.update(table.encode())
                        for row in rows:
                            digest.update(row)
                count = db.execute(
                    "SELECT count(*) FROM inventory.deliveries"
                ).fetchone()[0]
                results.append((digest.digest(), count))
        if len(results) < 2 or len(set(results)) != 1:
            raise RuntimeError("replicated stores disagree")
        return results[0][1]


@contextmanager
def temporary_cluster(*, partitions=False):
    if any(name.startswith("PG") for name in os.environ):
        raise ValueError("use a clean environment for the local replication lab")
    with (
        ExitStack() as temporary,
        tempfile.TemporaryDirectory(prefix="inv-pg-", dir="/tmp") as root,
    ):
        lab = Lab(Path(root), partitions)
        lab.redirect(temporary)
        try:
            lab.prepare()
            yield lab
        finally:
            try:
                if lab.monitor.thread.is_alive():
                    lab.monitor.stop.set()
                    lab.monitor.thread.join(timeout=5)
                for node in reversed(NODES):
                    if (
                        node in lab.active
                        and (lab.volume(node) / "db" / "postmaster.pid").exists()
                    ):
                        lab.ctl(node, "stop", "-m", "fast")
            finally:
                if lab.link is not None:
                    lab.link.close()
                if lab.controller is not None:
                    lab.controller.close()
                elif lab.fenced is not None:
                    lab.fenced.close()


def main():
    # Only the parent test can drive this pipe. It cannot name a data directory.
    parser = argparse.ArgumentParser()
    parser.add_argument("--partitions", action="store_true")
    with temporary_cluster(partitions=parser.parse_args().partitions) as lab:
        print(json.dumps(lab.config()), flush=True)
        actions = {
            "sample": lab.monitor.start,
            "pause": lab.pause,
            "resume": lab.resume,
            "fence": lab.fence,
            "promote": lab.promote,
            "compare": lab.compare,
        }
        if lab.partitions:
            actions.update(
                wal_cut=lambda: lab.cut("wal"),
                ack_cut=lambda: lab.cut("ack"),
                heal=lab.heal,
                isolate=lab.isolate,
                rejoin=lab.rejoin,
                handoff=lambda: lab.isolate(drain=True),
            )
        for line in sys.stdin:
            action = line.strip()
            samples = None
            if action == "compare" and lab.monitor.thread.ident is not None:
                samples = lab.monitor.finish()
            count = actions[action]()
            response = {"config": lab.config(), "rows": count}
            if action == "compare":
                response["separate_wal"] = lab.wal_root is not None
            if lab.partitions and action == "compare":
                lab.link.verify_isolation()
                response["partition_checks"] = lab.checks
            if samples is not None:
                response["waits"] = samples
                response["storage"] = lab.monitor.storage
                response["buffer_mb"] = lab.buffer_mb
                response["wal_sync_method"] = lab.wal_sync
                response["wal_compression"] = lab.wal_compression
                response["primary_setup_ms"] = lab.primary_ms
                response["link_timeouts"] = lab.checks["link_timeouts"]
            if lab.fenced is not None:
                lab.fenced.verify()
                response["blocked_starts"] = lab.fenced.restarts
            if action == "fence":
                # Read the candidate while the writer is stopped and before any
                # retransmission can repair a lost receipt.
                response["receipts"] = lab.sql(
                    "bravo",
                    "SELECT json_agg(receipt) FROM inventory.deliveries",
                    database="reviews",
                )
            print(json.dumps(response), flush=True)


if __name__ == "__main__":
    main()
