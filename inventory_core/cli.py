"""Reconcile a count against an independently supplied movement register."""

import argparse
import sqlite3
import sys
from pathlib import Path

from .claims import audit, conflicts
from .reconcile import compare, read_register
from .values import MAX_BYTES, Invalid, canonical, decode


def read(path):
    with path.open("rb") as source:
        return decode(source.read(MAX_BYTES + 1))


def text_report(report):
    yield report["result"]
    for field in ("opening", "expected", "computed", "counted"):
        yield f"{field.capitalize():<10}{report[field]}"
    issues = report["exceptions"]
    width = max((len(issue.get("line", "")) for issue in issues), default=0)
    reasons = {
        "missing_line": "absent from batch",
        "unexpected_line": "absent from register",
        "wrong_event": "event differs from register",
        "void_event": "voided movement",
    }
    for issue in issues:
        code = issue["code"]
        if code == "count_mismatch":
            yield f"Closing count differs by {issue['difference']}"
            continue
        if code == "delta_mismatch":
            detail = f"expected {issue['expected']}, observed {issue['observed']}"
        else:
            detail = reasons[code]
        yield f"{issue['line']:<{width}}  {detail}"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="command")
    for name, help_text in (
        ("check", "compare a batch with its register without saving it"),
        ("audit", "compare a batch and record it in a local history"),
        ("conflicts", "list conflicts across saved reviews"),
    ):
        command = commands.add_parser(name, help=help_text, description=help_text)
        if name == "check":
            command.add_argument(
                "--format",
                choices=("json", "text"),
                default="json",
                help="choose machine-readable JSON (default) or a plain text report",
            )
        if name != "conflicts":
            command.add_argument(
                "batch", type=Path, help="observations and closing count (JSON)"
            )
            command.add_argument(
                "--register",
                type=Path,
                required=True,
                help="opening count and expected movements (JSON)",
            )
        if name != "check":
            command.add_argument("--index", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "conflicts":
            result = conflicts(args.index)
        else:
            case = compare(read(args.batch), read_register(read(args.register)))
            result = (
                case.report() if args.command == "check" else audit(args.index, case)
            )
    except Invalid as error:
        print(str(error), file=sys.stderr)
        return 2
    except (OSError, sqlite3.Error):
        print("input or index unavailable", file=sys.stderr)
        return 2
    if args.command == "check" and args.format == "text":
        print("\n".join(text_report(result)))
    else:
        print(canonical(result))
    return int(result["result"] != "consistent")
