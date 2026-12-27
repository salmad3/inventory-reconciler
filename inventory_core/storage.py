"""Open owner-only local stores under explicit transaction boundaries."""

import os
import re
import sqlite3
import stat
from contextlib import contextmanager
from pathlib import Path

from .values import Invalid, require


class InvalidStore(Invalid):
    """Storage access failed independently of the submitted records."""


class StoreFault(InvalidStore):
    """An internal category for operator telemetry. Never include driver text."""

    def __init__(self, cause):
        super().__init__("receiver storage unavailable")
        self.cause = cause


def _check(condition, message):
    if not condition:
        raise InvalidStore(message)


def _private_file(info):
    _check(
        stat.S_ISREG(info.st_mode)
        and info.st_uid == os.geteuid()
        and not (info.st_mode & 0o077)
        and info.st_nlink == 1,
        "expected a private local database",
    )


@contextmanager
def private_connection(path, *, write, create=False):
    # Caller controls the parent directory. Never follow a final symlink.
    path = Path(path).absolute()
    parent = path.parent.lstat()
    _check(
        stat.S_ISDIR(parent.st_mode)
        and parent.st_uid == os.geteuid()
        and not parent.st_mode & 0o077,
        "expected a private database directory",
    )
    if write and create:
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(fd)
    _private_file(path.lstat())
    # Opening the index can recover a hot journal before the first query.
    # Never open, unlink or truncate another file through a sidecar link.
    try:
        journal = path.with_name(path.name + "-journal").lstat()
    except FileNotFoundError:
        pass
    else:
        _private_file(journal)
    mode = "rw" if write else "ro"
    db = sqlite3.connect(
        path.as_uri() + "?mode=" + mode, uri=True, timeout=4, isolation_level=None
    )
    try:
        db.execute("PRAGMA trusted_schema=OFF")
        if write:
            db.execute("PRAGMA synchronous=FULL")
        yield db
    finally:
        db.close()


@contextmanager
def private_db(path, *, write, tables, create=True, recover=False):
    # A read transaction can still need write access to roll back a hot
    # journal. Opening in rw mode never creates a missing database.
    with private_connection(
        path, write=write or recover, create=write and create
    ) as db:
        db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        existing = {
            name
            for (name,) in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        _check(
            (write and create and not existing) or existing == tables,
            "unexpected database format",
        )
        yield db
        db.commit()


def read_key(name):
    raw = os.environ.get(name, "")
    require(
        re.fullmatch("[0-9a-fA-F]{64}", raw),
        "expected a dedicated 32-byte key in hex",
    )
    return bytes.fromhex(raw)
