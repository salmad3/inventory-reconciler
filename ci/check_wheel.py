"""Exercise the installed CLI from an empty directory outside the checkout."""

import json
import subprocess
import tempfile
from importlib.metadata import distribution
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "fixtures"


def main():
    package = distribution("inventory-reconciler")
    if package.metadata["License-Expression"] != "MIT":
        raise ValueError("Missing MIT license metadata")
    licenses = [f for f in package.files or [] if f.name == "LICENSE"]
    if (
        len(licenses) != 1
        or licenses[0].read_binary() != (ROOT / "LICENSE").read_bytes()
    ):
        raise ValueError("Wheel license differs from repository license")
    expected = {
        "__init__",
        "__main__",
        "claims",
        "cli",
        "postgres",
        "receiver",
        "reconcile",
        "replication",
        "storage",
        "values",
    }
    modules = {
        str(f)
        for f in package.files or []
        if str(f).startswith("inventory_core/") and f.suffix != ".pyc"
    }
    if modules != {f"inventory_core/{name}.py" for name in expected}:
        raise ValueError("Unexpected package contents")
    cases = [
        ("matched", 0, "consistent", "53", []),
        ("offsetting", 1, "review", "53", ["delta_mismatch", "delta_mismatch"]),
        ("void", 1, "review", "60", ["void_event"]),
    ]
    with tempfile.TemporaryDirectory() as work:
        for case, code, result, book, codes in cases:
            response = subprocess.run(
                [
                    "inventory-reconciler",
                    "check",
                    FIXTURES / f"{case}.json",
                    "--register",
                    FIXTURES / "register.json",
                ],
                cwd=work,
                capture_output=True,
                timeout=15,
                check=False,
            )
            report = json.loads(response.stdout)
            if (
                response.returncode != code
                or report["result"] != result
                or report["computed"] != book
                or report["counted"] != book
                or [issue["code"] for issue in report["exceptions"]] != codes
                or report["cross_review_checked"]
            ):
                raise ValueError(f"Unexpected installed CLI result for {case}")
            print(case, result, book)


if __name__ == "__main__":
    main()
