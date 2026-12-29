"""History is local to one operator and its configured ledger namespaces."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from inventory_core.claims import audit, conflicts
from inventory_core.reconcile import compare, read_register
from inventory_core.values import Invalid
from tests.cases import review
from tests.sqlite_cache import compare_caches


class CacheTrial(TestCase):
    def test_cache_trial_starts_from_the_same_history(self):
        rows = list(compare_caches(80, (8, 16)))
        self.assertEqual([r["records"] for r in rows], [8] * 3 + [16] * 3)
        for row in rows:
            self.assertEqual(row["observations"], 80 + row["records"])
            self.assertIsInstance(row["changed_before_commit"], bool)
            self.assertGreaterEqual(row["index_ms"], 0)
            self.assertGreaterEqual(row["commit_ms"], 0)
        self.assertEqual([r["cache_size"] for r in rows[1:3]], [-16384, -8192])


class History(TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory())) / "history.db"
        self.enterContext(patch.dict("os.environ", INVENTORY_CORE_KEY="35" * 32))

    def record(self, batch, register):
        return audit(self.path, compare(batch, read_register(register)))

    def test_reorder_offsets_and_decimal_padding_are_idempotent(self):
        batch, register = review()
        result = self.record(batch, register)
        batch["records"].reverse()
        register["expected"].reverse()
        batch["records"][0]["at"] = "2026-04-10T10:16:00-04:00"
        register["expected"][0]["delta"] = "-7.0000"
        self.assertEqual(result, self.record(batch, register))
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM observations").fetchone(), (2,)
            )
            self.assertEqual(db.execute("SELECT count(*) FROM counts").fetchone(), (1,))
        self.assertEqual(conflicts(self.path)["result"], "consistent")

    def test_review_detects_cross_window_claims_and_changed_quantities(self):
        self.record(*review())
        cases = [
            (review(line="new"), "event_reused"),
            (review(event="other"), "line_reassigned"),
            (review(site="annex"), "event_changed"),
        ]
        for pair, code in cases:
            result = self.record(*pair)
            self.assertIn(code, [row["code"] for row in result["exceptions"]])
        batch, reg = review()
        batch["records"][0]["delta"] = reg["expected"][0]["delta"] = "15"
        batch["counted"] = "56"
        result = self.record(batch, reg)
        self.assertTrue(
            {"event_changed", "window_revised"}
            <= {row["code"] for row in result["exceptions"]}
        )
        self.assertEqual(
            self.record(*review(ledger="independent"))["result"], "consistent"
        )

    def test_different_windows_cannot_count_the_same_event(self):
        self.record(*review())
        batch, reg = review()
        for obj in batch, reg:
            obj["scope"]["end"] = "2026-04-10T17:00:00Z"
        self.assertEqual(
            self.record(batch, reg)["exceptions"], [{"code": "event_changed"}]
        )

    def test_disputed_empty_count_is_indexed(self):
        batch, reg = review()
        batch["records"] = reg["expected"] = []
        batch["counted"] = reg["opening"]
        self.record(batch, reg)
        batch["counted"] = reg["opening"] = "45"
        self.assertEqual(
            self.record(batch, reg)["exceptions"], [{"code": "window_revised"}]
        )

    def test_void_survives_replay_in_both_directions(self):
        self.record(*review())
        self.record(*review(state="void"))
        result = self.record(*review())
        self.assertIn({"code": "event_void_recorded"}, result["exceptions"])
        listing = conflicts(self.path)
        self.assertFalse(listing["truncated"])
        self.assertEqual(
            sum("event_void_recorded" in r["codes"] for r in listing["conflicts"]), 2
        )
        self.assertNotIn("scan-19", json.dumps(listing))
        with patch("inventory_core.claims.LIMIT", 1):
            self.assertTrue(conflicts(self.path)["truncated"])

    def test_missing_key_wrong_key_and_wrong_store_are_rejected(self):
        with (
            patch.dict("os.environ", INVENTORY_CORE_KEY=""),
            self.assertRaises(Invalid),
        ):
            self.record(*review())
        self.assertFalse(self.path.exists())
        self.record(*review())
        with (
            patch.dict("os.environ", INVENTORY_CORE_KEY="22" * 32),
            self.assertRaises(Invalid),
        ):
            conflicts(self.path)
        self.path.chmod(0o644)
        with self.assertRaises(Invalid):
            self.record(*review())
