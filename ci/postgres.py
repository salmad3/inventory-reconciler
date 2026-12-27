"""Run the complete receiver suite against disposable local databases."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path


def main():
    if os.geteuid() == 0:
        raise SystemExit("Run PostgreSQL as an unprivileged user.")
    binaries = Path(os.environ["LAB_PG_BIN"]).resolve(strict=True)
    os.environ["LAB_PG_BIN"] = str(binaries)

    with tempfile.TemporaryDirectory(prefix="reviews-", dir="/tmp") as work:
        cluster = Path(work) / "cluster"
        # The server accepts only peer-authenticated clients on this
        # process's private socket. No external database is involved.
        os.environ.update(TEST_PG_SOCKET=work, TEST_PG_PORT="55442")

        def run(program, *args):
            subprocess.run([binaries / program, "-D", cluster, *args], check=True)

        run(
            "initdb",
            "--auth-local=peer",
            "--auth-host=scram-sha-256",
            "--data-checksums",
            "--no-locale",
            "--encoding=UTF8",
        )
        try:
            run(
                "pg_ctl",
                "-l",
                Path(work) / "server.log",
                "-w",
                "start",
                "-o",
                f"-c listen_addresses='' -k {work} -p 55442 "
                "-c unix_socket_permissions=0700 -c shared_buffers=32MB",
            )
            suite = unittest.defaultTestLoader.discover("tests")
            result = unittest.TextTestRunner(verbosity=2).run(suite)
            if not result.testsRun or result.skipped or not result.wasSuccessful():
                raise SystemExit("The full database suite must pass without skips.")
        finally:
            if (cluster / "postmaster.pid").exists():
                run("pg_ctl", "-m", "fast", "-w", "stop")
        run("pg_checksums", "--check")


if __name__ == "__main__":
    main()
