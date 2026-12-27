"""Fencing for a disposable PostgreSQL writer. Never accepts a target over IPC."""

import multiprocessing
import os
import secrets
import socket
import stat
import subprocess
import threading
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Target:
    root: Path
    bin: Path
    directory: Path
    port: int
    system_id: str
    volume: tuple[int, int]
    generation: tuple[str, ...]

    @classmethod
    def capture(cls, lab):
        directory = lab.volume("alpha")
        data = directory / "db"
        st = data.lstat()
        lines = (data / "postmaster.pid").read_text().splitlines()
        port = lab.ports["alpha"]
        if (
            not stat.S_ISDIR(st.st_mode)
            or st.st_uid != os.geteuid()
            or len(lines) < 4
            or int(lines[0]) <= 1
            or Path(lines[1]).resolve() != data.resolve()
            or int(lines[3]) != port
        ):
            raise RuntimeError("unexpected lab writer")
        return cls(
            lab.root,
            lab.bin,
            directory,
            port,
            lab.system_id,
            (st.st_dev, st.st_ino),
            tuple(lines[:4]),
        )

    def check_volume(self, st):
        if (st.st_dev, st.st_ino) != self.volume or not stat.S_ISDIR(st.st_mode):
            raise RuntimeError("lab storage changed")

    def stop(self):
        data = self.directory / "db"
        self.check_volume(data.lstat())
        env = {"PATH": os.environ["PATH"], "LC_ALL": "C"}
        control = subprocess.check_output(
            [self.bin / "pg_controldata", data],
            cwd=self.root,
            env=env,
            timeout=4,
            text=True,
        )
        values = dict(
            line.split(":", 1) for line in control.splitlines() if ":" in line
        )
        pid = data / "postmaster.pid"
        if (
            values.get("Database system identifier", "").strip() != self.system_id
            or not stat.S_ISREG(pid.lstat().st_mode)
            or tuple(pid.read_text().splitlines()[:4]) != self.generation
        ):
            raise RuntimeError("lab writer generation changed")
        subprocess.run(
            [
                self.bin / "pg_ctl",
                "-D",
                data,
                "-w",
                "-t",
                "25",
                "stop",
                "-m",
                "immediate",
            ],
            cwd=self.root,
            env=env,
            stdout=subprocess.DEVNULL,
            check=True,
            timeout=30,
        )


class WriterFence:
    """Simulate removal of the old host's volume and service address in the lab."""

    def __init__(self, target):
        self.target = target
        self.directory = target.directory
        self.data = self.directory / "db"
        self.detached = self.directory / "retired"
        self.address = ("127.0.0.1", target.port)
        self.socket = socket.socket()
        self.closed = threading.Event()
        self.thread = threading.Thread(target=self._reject, daemon=True)
        self.volume = None
        self.restarts = 0

    def _reject(self):
        while not self.closed.is_set():
            try:
                client, _ = self.socket.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            client.close()

    def acquire(self):
        if (self.data / "postmaster.pid").exists():
            raise RuntimeError("old postmaster still registered")
        # Reserve the original endpoint before authorizing promotion. The
        # supervisor never speaks PostgreSQL or accepts a credential.
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind(self.address)
        self.socket.listen(32)
        self.socket.settimeout(0.2)
        self.thread.start()
        self.volume = os.open(self.data, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        self.target.check_volume(os.fstat(self.volume))
        self.data.rename(self.detached)
        os.fchmod(self.volume, 0)
        os.fsync(self.volume)
        info = os.fstat(self.volume)
        self.marker = f"{self.target.system_id} {info.st_dev} {info.st_ino}\n".encode()
        with self.data.open("xb") as tombstone:
            tombstone.write(self.marker)
            tombstone.flush()
            os.fsync(tombstone.fileno())
        parent = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
        self.verify()

    def verify(self):
        if (
            self.volume is None
            or not self.thread.is_alive()
            or self.socket.fileno() < 0
        ):
            raise RuntimeError("lost old writer fence")
        st = self.detached.lstat()
        if (
            self.socket.getsockname() != self.address
            or not os.path.samestat(st, os.fstat(self.volume))
            or st.st_mode & 0o777
            or not stat.S_ISREG(self.data.lstat().st_mode)
            or self.data.read_bytes() != self.marker
        ):
            raise RuntimeError("invalid old writer fence")

        with socket.create_connection(self.address, timeout=1) as client:
            if client.recv(1):
                raise RuntimeError("old listener responded")

    def challenge(self):
        self.verify()
        # Exercise both stale startup paths with the real postgres binary.
        # Each must refuse the volume even if the network gate is lost.
        for path in (self.data, self.detached):
            probe = subprocess.run(
                [self.target.bin / "postgres", "-D", path],
                cwd=self.target.root,
                env={"PATH": os.environ["PATH"], "LC_ALL": "C"},
                capture_output=True,
                timeout=4,
            )
            if probe.returncode <= 0 or not any(
                reason in probe.stderr
                for reason in (
                    b"Permission denied",
                    b"Not a directory",
                    b"is not a directory",
                )
            ):
                raise RuntimeError("old writer restart was not rejected by storage")
            self.restarts += 1
        self.verify()

    def close(self):
        self.closed.set()
        self.socket.close()
        if self.thread.ident is not None:
            self.thread.join(timeout=2)
        if self.volume is not None:
            # Only the original descriptor can restore cleanup permissions.
            os.fchmod(self.volume, 0o700)
            os.close(self.volume)
            self.volume = None


def _control(target, pipe):
    # An unexpected EOF must never restore access to retired storage.
    with pipe:
        fence = WriterFence(target)
        while True:
            try:
                request = pipe.recv_bytes(17)
            except EOFError:
                return
            if len(request) != 17:
                return
            command = request[:1]
            if command == b"F" and fence.volume is None:
                target.stop()
                fence.acquire()
            elif command == b"V":
                fence.verify()
            elif command == b"T":
                fence.challenge()
            elif command == b"X":
                fence.close()
                return
            else:
                return
            pipe.send_bytes(request + fence.restarts.to_bytes(4))


class ExternalFence:
    """Local controller with a private, generation-bound channel outside the relay."""

    def __init__(self, target):
        ctx = multiprocessing.get_context("spawn")
        self.pipe, child = ctx.Pipe()
        self.process = ctx.Process(target=_control, args=(target, child), daemon=True)
        self.process.start()
        child.close()
        self.restarts = 0

    def _ask(self, command):
        request = command + secrets.token_bytes(16)
        try:
            self.pipe.send_bytes(request)
            if not self.pipe.poll(40 if command == b"F" else 12):
                raise RuntimeError("fence controller timed out")
            reply = self.pipe.recv_bytes(21)
        except (EOFError, OSError) as exc:
            raise RuntimeError("lost fence controller") from exc
        if (
            len(reply) != 21
            or reply[:17] != request
            or not self.process.is_alive()
            or int.from_bytes(reply[17:])
            != self.restarts + (2 if command == b"T" else 0)
        ):
            raise RuntimeError("invalid fence evidence")
        self.restarts = int.from_bytes(reply[17:])

    def acquire(self):
        self._ask(b"F")

    def verify(self):
        self._ask(b"V")

    def challenge(self):
        self._ask(b"T")

    def close(self):
        try:
            if self.process.is_alive():
                self.pipe.send_bytes(b"X" + secrets.token_bytes(16))
        except OSError:
            pass
        finally:
            self.pipe.close()
            self.process.join(3)
            if self.process.is_alive():
                self.process.kill()
                self.process.join(3)
            self.process.close()
