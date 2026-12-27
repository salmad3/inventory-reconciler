"""Resolve local Markdown links, heading fragments and referenced fixtures offline."""

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def headings(path):
    titles = re.findall(r"^#+ (.+)$", path.read_text(), re.M)
    return {re.sub(r"[^\w -]", "", title.lower()).replace(" ", "-") for title in titles}


def check_examples():
    # Compare the rendered examples with the real CLI. Never run commands
    # extracted from Markdown in a shell.
    content = (ROOT / "README.md").read_text()
    content = content.replace(" \\\n  ", " ")
    for fixture, status in (("matched", 0), ("offsetting", 1)):
        args = [
            "-m",
            "inventory_core",
            "check",
            f"fixtures/{fixture}.json",
            "--register",
            "fixtures/register.json",
            "--format",
            "text",
        ]
        command = " ".join(["python3", *args])
        block = re.escape(f"```sh\n{command}\n```\n\n```text\n")
        match = re.search(block + r"(.*?)```", content, re.S)
        if not match:
            raise ValueError(f"Missing README example for {fixture}")
        run = subprocess.run(
            [sys.executable, *args],
            cwd=ROOT,
            text=True,
            capture_output=True,
            timeout=15,
        )
        if run.returncode != status or run.stdout != match[1] or run.stderr:
            raise ValueError(f"README differs from the {fixture} check")


def main():
    check_examples()
    for folder in (".", "docs", "gateway", "gateway/load"):
        for path in (ROOT / folder).glob("*.md"):
            content = path.read_text()
            for link in re.findall(r"\]\(([^)]+)\)", content):
                if link.startswith("https://"):
                    continue
                name, _, fragment = link.partition("#")
                target = (path.parent / name).resolve() if name else path
                if (
                    not target.is_relative_to(ROOT)
                    or not target.exists()
                    or (fragment and fragment not in headings(target))
                ):
                    raise ValueError(f"Broken link in {path.name}: {link}")
            for block in re.findall(r"```json\n(.*?)\n```", content, re.S):
                json.loads(block)


if __name__ == "__main__":
    main()
