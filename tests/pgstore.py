"""Disposable databases for opt-in local tests. Never attach to an existing index."""

import os
from contextlib import closing
from uuid import uuid4

from inventory_core.postgres import Session
from tests.cluster import COMMAND_TIMEOUT


def fresh():
    from psycopg import sql

    config = dict(
        socket=os.environ["TEST_PG_SOCKET"],
        port=int(os.environ.get("TEST_PG_PORT", "5432")),
        database="postgres",
    )
    name = "review_test_" + uuid4().hex
    with closing(Session(config)) as db:
        # Copying a template is lab setup. Only this disposable connection
        # gets the cluster command budget. Never retry an ambiguous CREATE.
        conn = db.connect()
        conn.execute(
            "SELECT set_config('statement_timeout', %s, false)",
            (f"{COMMAND_TIMEOUT}s",),
        )
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    return config | {"database": name}
