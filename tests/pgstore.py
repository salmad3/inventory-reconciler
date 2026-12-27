"""Disposable databases for opt-in local tests. Never attach to an existing index."""

import os
from contextlib import closing
from uuid import uuid4

from inventory_core.postgres import Session


def fresh():
    from psycopg import sql

    config = dict(
        socket=os.environ["TEST_PG_SOCKET"],
        port=int(os.environ.get("TEST_PG_PORT", "5432")),
        database="postgres",
    )
    name = "review_test_" + uuid4().hex
    with closing(Session(config)) as db:
        db.connect().execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    return config | {"database": name}
