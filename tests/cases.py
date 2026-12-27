"""Synthetic stockroom counts for local and replicated receiver tests."""

import json
from pathlib import Path
from uuid import UUID

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def ident(number):
    return str(UUID(int=number))


def fixture(name):
    return json.loads((FIXTURES / (name + ".json")).read_text())


def review(
    *, line="out-83", event="scan-19", state="posted", site="north", ledger="warehouse"
):
    batch, register = fixture("matched"), fixture("register")
    for obj in batch, register:
        obj["scope"].update(site=site, ledger=ledger)
    for row in batch["records"][1], register["expected"][1]:
        row.update(line=line, event=event)
    batch["records"][1]["state"] = state
    if state == "void":
        batch["counted"] = "60"
    return batch, register
