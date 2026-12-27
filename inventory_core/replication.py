"""Verify a designated PostgreSQL writer and a separately addressed hot standby."""

import ipaddress
import os
import re
import stat
from pathlib import Path

from .storage import InvalidStore, StoreFault

_PRIVATE = tuple(
    ipaddress.ip_network(n)
    for n in (
        "127.0.0.0/8",
        "10.0.0.0/8",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "::1/128",
        "fc00::/7",
    )
)


def _require(condition):
    if not condition:
        raise InvalidStore("invalid replication configuration or unavailable replica")


def _name(value):
    return isinstance(value, str) and re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value)


def _address(node):
    _require(type(node) is dict and set(node) == {"address", "name", "port"})
    _require(
        _name(node["name"]) and type(node["port"]) is int and 1 <= node["port"] <= 65535
    )
    raw = node["address"]
    _require(isinstance(raw, str) and "%" not in raw)
    try:
        ip = ipaddress.ip_address(raw)
    except ValueError:
        raise InvalidStore("expected a private database address") from None
    _require(any(ip in network for network in _PRIVATE))
    return ip, node["port"]


def validate(raw):
    _require(
        type(raw) is dict
        and set(raw)
        == {"database", "user", "system_id", "primary", "standby", "identity"}
    )
    _require(_name(raw["database"]) and _name(raw["user"]))
    _require(
        isinstance(raw["system_id"], str)
        and re.fullmatch(r"[1-9][0-9]{0,19}", raw["system_id"])
    )
    _require(_address(raw["primary"]) != _address(raw["standby"]))
    _require(raw["primary"]["name"] != raw["standby"]["name"])
    _require(isinstance(raw["identity"], str) and Path(raw["identity"]).is_absolute())
    _require(not any(k.startswith("PG") for k in os.environ))
    base = Path(raw["identity"])
    for path in (base, base / "ca.pem", base / "cert.pem", base / "key.pem"):
        m = path.lstat()
        _require(m.st_uid == os.geteuid() and not m.st_mode & 0o077)
        _require(
            stat.S_ISDIR(m.st_mode)
            if path == base
            else stat.S_ISREG(m.st_mode) and m.st_nlink == 1
        )
    return raw


class Pair:
    def __init__(self, driver, config):
        self.driver = driver
        self.config = validate(config)
        self.replica = None

    def close(self):
        if self.replica is not None:
            self.replica.close()
            self.replica = None

    def _open(self, role):
        cfg = validate(self.config)
        node = cfg[role]
        base = Path(cfg["identity"])
        return self.driver.connect(
            host=node["name"],
            hostaddr=node["address"],
            port=node["port"],
            dbname=cfg["database"],
            user=cfg["user"],
            sslmode="verify-full",
            sslrootcert=str(base / "ca.pem"),
            sslcert=str(base / "cert.pem"),
            sslkey=str(base / "key.pem"),
            sslcertmode="require",
            ssl_min_protocol_version="TLSv1.3",
            gssencmode="disable",
            require_auth="none",
            passfile=str(base / ".disabled"),
            connect_timeout=2,
            keepalives_idle=3,
            keepalives_interval=1,
            keepalives_count=3,
            target_session_attrs="read-write" if role == "primary" else "standby",
            autocommit=True,
            options="-c search_path=inventory,pg_catalog -c synchronous_commit=remote_apply "
            "-c lock_timeout=900 -c statement_timeout=4000 -c idle_in_transaction_session_timeout=8000",
        )

    def open(self):
        self.close()
        self.replica = self._open("standby")
        return self._open("primary")

    def guard(self, primary):
        cfg = self.config
        writer, standby = cfg["primary"], cfg["standby"]
        for conn, node, peer, recovery in (
            (primary, writer, standby, False),
            (self.replica, standby, writer, True),
        ):
            status = conn.execute(
                "SELECT review_guard.ready(%s,%s,%s,%s,%s)",
                (cfg["system_id"], node["name"], peer["name"], peer["port"], recovery),
            ).fetchone()
            if status != (True,):
                raise StoreFault("standby_guard" if recovery else "primary_guard")

    def confirm(self, primary, token, digest, response):
        # A canceled replication wait can leave the row visible only on the
        # writer. Check retries and conflicts as well as fresh receipts.
        self.guard(primary)
        sql = """SELECT digest,receipt,review,outcome,reasons,received_at
        FROM inventory.deliveries WHERE token=%s"""
        row = primary.execute(sql, (token,)).fetchone()
        if row is None or self.replica.execute(sql, (token,)).fetchone() != row:
            raise StoreFault("replica_mismatch")
        if response["status"] == 409:
            _require(row[0] != digest)
        else:
            _require(row[:2] == (digest, response["receipt"]))
