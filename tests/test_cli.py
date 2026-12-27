import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from tests.cases import FIXTURES


class Commands(TestCase):
    def run_cli(self, *args):
        return subprocess.run(
            [sys.executable, "-m", "inventory_core", *args],
            env=os.environ | {"INVENTORY_CORE_KEY": "47" * 32},
            capture_output=True,
            timeout=10,
            check=False,
        )

    def test_history_and_status(self):
        with TemporaryDirectory() as folder:
            index = Path(folder) / "history.db"
            for case, code in (("matched", 0), ("void", 1), ("matched", 1)):
                response = self.run_cli(
                    "audit",
                    FIXTURES / (case + ".json"),
                    "--index",
                    index,
                    "--register",
                    FIXTURES / "register.json",
                )
                self.assertEqual(response.returncode, code, response.stderr)
                self.assertTrue(json.loads(response.stdout)["cross_review_checked"])
            response = self.run_cli("conflicts", "--index", index)
            self.assertEqual(response.returncode, 1)
            self.assertEqual(json.loads(response.stdout)["result"], "review")

    def test_missing_or_malformed_input_does_not_create_an_index(self):
        with TemporaryDirectory() as folder:
            index = Path(folder) / "history.db"
            batch = Path(folder) / "sensitive-filename"
            for body in (
                None,
                b'{"private-value":1}',
                b"{} {}",
                b" " * ((1 << 20) + 1),
            ):
                if body is not None:
                    batch.write_bytes(body)
                result = self.run_cli(
                    "audit",
                    batch,
                    "--index",
                    index,
                    "--register",
                    FIXTURES / "register.json",
                )
                self.assertEqual(result.returncode, 2)
                self.assertFalse(index.exists())
                self.assertFalse(result.stdout)
                self.assertNotIn(b"private-value", result.stderr)
                self.assertNotIn(b"sensitive-filename", result.stderr)

    def test_text_check_preserves_exit_codes_and_line_details(self):
        for case, status, header, details in (
            ("matched", 0, "consistent", []),
            (
                "offsetting",
                1,
                "review",
                [
                    "in-71   expected 12, observed 10",
                    "out-83  expected -7, observed -5",
                ],
            ),
        ):
            with self.subTest(case=case):
                args = (
                    "check",
                    FIXTURES / f"{case}.json",
                    "--register",
                    FIXTURES / "register.json",
                )
                response = self.run_cli(*args, "--format", "text")
                self.assertEqual(response.returncode, status, response.stderr)
                self.assertEqual(response.stderr, b"")
                self.assertEqual(
                    response.stdout.decode().splitlines(),
                    [
                        header,
                        "Opening   48",
                        "Expected  53",
                        "Computed  53",
                        "Counted   53",
                        *details,
                    ],
                )
                default = self.run_cli(*args)
                self.assertEqual(default.returncode, status)
                self.assertEqual(json.loads(default.stdout)["result"], header)

    def test_text_check_includes_every_exception(self):
        with TemporaryDirectory() as folder:
            batch = Path(folder) / "batch.json"
            data = json.loads((FIXTURES / "matched.json").read_bytes())
            row, other = data["records"]
            row.update(event="different", state="void")
            other["line"] = "extra"
            batch.write_text(json.dumps(data))
            response = self.run_cli(
                "check",
                batch,
                "--register",
                FIXTURES / "register.json",
                "--format",
                "text",
            )
            self.assertEqual(response.returncode, 1, response.stderr)
            self.assertEqual(
                response.stdout.decode().splitlines()[5:],
                [
                    "extra   absent from register",
                    "in-71   voided movement",
                    "in-71   event differs from register",
                    "out-83  absent from batch",
                    "Closing count differs by 12",
                ],
            )
