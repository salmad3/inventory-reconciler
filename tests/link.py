"""Loopback-only fault injection for the disposable writer's TLS connections."""

import socket
import threading
from contextlib import suppress


class WriterLink:
    """Relay opaque bytes. Select the replication stream by its server-side port."""

    def __init__(self, port):
        self.target = ("127.0.0.1", port)
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(64)
        self.listener.settimeout(0.2)
        self.port = self.listener.getsockname()[1]
        self.condition = threading.Condition()
        self.connections = {}
        self.blocked = None
        self.remaining = 0
        self.held = threading.Event()
        self.quiescing = False
        self.isolated = False
        self.closed = False
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    @staticmethod
    def _disconnect(pair):
        for sock in pair:
            with suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            sock.close()

    def _copy(self, source, target, key):
        try:
            while chunk := source.recv(64 << 10):
                with self.condition:
                    if key == self.blocked:
                        if self.remaining:
                            self.remaining = max(0, self.remaining - len(chunk))
                        else:
                            self.held.set()
                            self.condition.wait_for(lambda: key != self.blocked)
                    if self.isolated:
                        return
                target.sendall(chunk)
        except OSError:
            pass
        finally:
            self._disconnect((source, target))
            with self.condition:
                pair = self.connections.get(key[0])
                if pair and source in pair:
                    del self.connections[key[0]]
                self.condition.notify_all()

    def _serve(self):
        while not self.closed:
            try:
                client, _ = self.listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            with self.condition:
                if self.isolated or self.quiescing:
                    client.close()
                    continue
                backend = None
                try:
                    backend = socket.create_connection(self.target, timeout=1)
                    backend.settimeout(None)
                    for conn in (client, backend):
                        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    if backend is not None:
                        backend.close()
                    client.close()
                    continue
                port = backend.getsockname()[1]
                self.connections[port] = (client, backend)
                for direction, src, dst in (
                    ("wal", backend, client),
                    ("ack", client, backend),
                ):
                    threading.Thread(
                        target=self._copy,
                        args=(src, dst, (port, direction)),
                        daemon=True,
                    ).start()

    def pause(self, port, direction, *, after=0):
        with self.condition:
            if (
                not self.thread.is_alive()
                or self.isolated
                or self.blocked
                or self.quiescing
                or port not in self.connections
                or direction not in ("wal", "ack")
                or after < 0
            ):
                raise RuntimeError("no live replication stream to partition")
            self.held.clear()
            self.remaining = after
            self.blocked = port, direction

    def resume(self, port):
        with self.condition:
            if (
                not self.blocked
                or self.blocked[0] != port
                or port not in self.connections
                or not self.held.is_set()
            ):
                raise RuntimeError(
                    "partition did not hold traffic on the original stream"
                )
            direction = self.blocked[1]
            self.blocked = None
            self.condition.notify_all()
            return direction

    def quiesce(self, port):
        """Keep only the original replication stream until the marker arrives."""
        with self.condition:
            if (
                self.closed
                or self.isolated
                or self.quiescing
                or self.blocked
                or not self.thread.is_alive()
                or port not in self.connections
            ):
                raise RuntimeError("no live replication stream to drain")
            self.quiescing = True
            retained = self.connections[port]
            for key, pair in list(self.connections.items()):
                if key != port:
                    self._disconnect(pair)
            if (
                not self.condition.wait_for(
                    lambda: len(self.connections) <= 1, timeout=2
                )
                or self.connections.get(port) is not retained
            ):
                raise RuntimeError("could not retain only the replication stream")

    def isolate(self):
        with self.condition:
            self.isolated = True
            self.blocked = None
            self.condition.notify_all()
            for pair in list(self.connections.values()):
                self._disconnect(pair)
            if not self.condition.wait_for(lambda: not self.connections, timeout=2):
                raise RuntimeError("old network paths remained open")

    def verify_isolation(self):
        if not self.isolated or not self.thread.is_alive():
            raise RuntimeError("old writer route is not isolated")
        with socket.create_connection(("127.0.0.1", self.port), timeout=1) as client:
            if client.recv(1):
                raise RuntimeError("old writer still reachable")

    def close(self):
        try:
            self.isolate()
        finally:
            self.closed = True
            self.listener.close()
            self.thread.join(timeout=2)
