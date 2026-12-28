# Verify a checkout

Use Python 3.12 or later on macOS or Linux with SQLite 3.37 or later. The local CLI uses the standard library. From the repository root run the following checks.

```sh
make test stress PYTHON=python3.12
```

The [replay test](../tests/stress.py) compares the fixed-point reconciliation engine with independent decimal arithmetic. It shuffles records and inserts offsetting errors. The [history tests](../tests/test_history.py) exercise event reuse, changing registers, voids, replay and key isolation. The [receiver tests](../tests/test_receiver.py) interrupt a writer, revoke a grant and race identical deliveries.

For the gateway, install Go 1.26 or later and enable the Go race detector's native compiler dependency.

```sh
make gateway-test PYTHON=python3.12
make gateway-load PROFILE=smoke PYTHON=python3.12
LOAD_JOURNAL=wal LOAD_COMMIT_GROUPS=1 LOAD_WARM=1 make gateway-load PROFILE=checkpoint-smoke PYTHON=python3.12
```

The gateway suite uses disposable certificates, loopback listeners and private queues. See [failure drills](../gateway/load/README.md) for longer runs. To check formatting, install the version of Ruff listed in [CI dependencies](../ci/requirements.txt), run `make lint` and then `python3 ci/check_docs.py`.

## Run the full database suite

The default unit run skips tests requiring a PostgreSQL server. Use a dedicated unprivileged OS user, a clean environment without libpq overrides, OpenSSL and an absolute path to the PostgreSQL binaries. The example uses a PostgreSQL 16 installation on Linux.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install '.[postgres]'
export LAB_PG_BIN=/usr/lib/postgresql/16/bin
.venv/bin/python -m ci.postgres
```

The [launcher](../ci/postgres.py) creates a disposable cluster in a private directory and checks data checksums after shutdown. The [database tests](../tests/test_postgres.py) force serialization conflicts, abort writes, block locks and compare results with SQLite. The full suite fails on any skipped test.

The [test fixture](../tests/pgstore.py) gives `CREATE DATABASE` the lab’s 35-second command budget on a separate connection. It closes that connection before opening the receiver. Delivery statements still have six seconds and lock waits have three.

The [replication tests](../tests/test_replication.py) start a fresh primary on loopback and rename its empty default database to `reviews`. Before admitting traffic, the lab captures one gzip archive with `pg_basebackup`, including the required write-ahead log. It extracts separate database directories in parallel with `tar` under one 35-second deadline. After verification, `cp` creates an independent second copy. Both must pass `initdb --sync-only` and `pg_verifybackup` before either follower starts. Keep `pg_waldump` alongside the other PostgreSQL tools. The tests pause replay, interrupt replication and compare receipts before and after promotion.

### Primary setup under disk contention

If catalog creation competes with traffic on the same disk, set `LAB_STORAGE=bootstrap` and `LAB_STORAGE_ROOT` to an absolute, owner-only directory on a second filesystem. The [replication lab](../tests/cluster.py) runs `initdb` in a fresh child there, copies the unopened catalog back to the primary volume and compares both trees. It syncs the destination and runs `pg_checksums --check` before starting PostgreSQL. All steps share the original 35 seconds. The lab discards the scratch copy. The running primary, its write-ahead log and both replicas stay on their usual volumes.

The lab polls each replication link and replay position for up to 15 seconds. After a connection timeout it checks again against the same target. A late result or a different database error fails the check.

## Verify the distribution

The [workflow](../.github/workflows/verify.yml) runs Python 3.12 through 3.15, PostgreSQL 16 and two Go toolchains. The distribution job builds a wheel, installs it into an empty environment and runs the [example checks](../ci/check_wheel.py) outside the checkout. It also compares the packaged license with the repository license and checks the installed module list.
