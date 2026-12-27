"""Contract tests for movement matching and independent arithmetic."""

from copy import deepcopy
from unittest import TestCase

from inventory_core.reconcile import MAX_ROWS, compare, read_register
from inventory_core.values import Invalid, canonical, decode, instant, quantity, units
from tests.cases import fixture, review


def check(batch, register):
    return compare(batch, read_register(register)).report()


def codes(report):
    return [issue["code"] for issue in report["exceptions"]]


class Movements(TestCase):
    def test_offsetting_errors_still_match_the_count(self):
        result = check(fixture("offsetting"), fixture("register"))
        self.assertEqual(result["result"], "review")
        self.assertEqual(
            (result["expected"], result["computed"], result["counted"]), ("53",) * 3
        )
        self.assertEqual(codes(result), ["delta_mismatch", "delta_mismatch"])
        self.assertFalse(result["cross_review_checked"])

    def test_reversing_event_ids_cannot_preserve_a_verdict(self):
        batch, reg = review()
        a, b = batch["records"]
        a["event"], b["event"] = b["event"], a["event"]
        self.assertEqual(codes(check(batch, reg)), ["wrong_event"] * 2)

    def test_missing_extra_and_wrong_count(self):
        batch, reg = review()
        batch["records"][0]["line"] = "unlisted"
        batch["counted"] = "54"
        result = check(batch, reg)
        self.assertEqual(
            codes(result), ["missing_line", "unexpected_line", "count_mismatch"]
        )
        self.assertEqual(result["exceptions"][-1]["difference"], "1")

    def test_void_does_not_move_inventory(self):
        result = check(fixture("void"), fixture("register"))
        self.assertEqual(result["computed"], "60")
        self.assertEqual(codes(result), ["void_event"])

    def test_empty_window_requires_an_unchanged_count(self):
        batch, reg = review()
        batch["records"].clear()
        reg["expected"].clear()
        self.assertEqual(codes(check(batch, reg)), ["count_mismatch"])
        batch["counted"] = reg["opening"]
        self.assertEqual(check(batch, reg)["result"], "consistent")

    def test_identifier_case_is_significant(self):
        batch, reg = review()
        batch["records"][1]["event"] = "SCAN-19"
        self.assertEqual(codes(check(batch, reg)), ["wrong_event"])

    def test_identity_is_unique_on_each_side(self):
        for name in ("line", "event"):
            for side in (0, 1):
                pair = review()
                a, b = pair[side][("records", "expected")[side]]
                b[name] = a[name]
                with self.subTest(key=name, side=side), self.assertRaises(Invalid):
                    check(*pair)

    def test_closed_schema_at_every_level(self):
        for at in (
            lambda a, b: a,
            lambda a, b: b,
            lambda a, b: b["scope"],
            lambda a, b: a["scope"],
            lambda a, b: a["records"][1],
            lambda a, b: b["expected"][1],
        ):
            batch, reg = review()
            obj = at(batch, reg)
            for key in list(obj):
                value = obj.pop(key)
                with self.assertRaises(Invalid):
                    check(batch, reg)
                obj[key] = value
            obj["unknown"] = "sensitive-text"
            with self.assertRaises(Invalid) as ctx:
                check(batch, reg)
            self.assertNotIn("sensitive-text", str(ctx.exception))

    def test_all_dimensions_must_match(self):
        for key in ("site", "ledger", "unit", "item", "start", "end"):
            batch, reg = review()
            reg["scope"][key] = (
                "2026-04-10T12:00:00Z" if key in ("start", "end") else "other"
            )
            with self.subTest(key=key), self.assertRaises(Invalid):
                check(batch, reg)

    def test_window_is_half_open_to_the_nanosecond(self):
        batch, reg = review()
        a, b = batch["records"]
        a["at"] = "2026-04-10T04:00:00-04:00"
        b["at"] = "2026-04-10T15:59:59.999999999Z"
        self.assertEqual(check(batch, reg)["result"], "consistent")
        for invalid in ["2026-04-10T07:59:59.999999999Z", batch["scope"]["end"]]:
            a["at"] = invalid
            with self.assertRaises(Invalid):
                check(batch, reg)
        for obj in (batch, reg):
            obj["scope"]["end"] = obj["scope"]["start"]
        with self.assertRaisesRegex(Invalid, "window"):
            check(batch, reg)

    def test_reject_ambiguous_states_and_values(self):
        for key, values in {
            "state": ["pending", False, None],
            "delta": ["0", 0, None, False],
            "event": ["", "has space", "x" * 129, 4],
            "line": [[], {}, None, "\n"],
        }.items():
            for value in values:
                batch, reg = review()
                batch["records"][0][key] = value
                with self.subTest(key=key, value=value), self.assertRaises(Invalid):
                    check(batch, reg)

    def test_enforce_row_limit_before_matching(self):
        batch, reg = review()
        for obj, field in ((batch, "records"), (reg, "expected")):
            data = deepcopy(obj)
            data[field] = [{}] * (MAX_ROWS + 1)
            with self.assertRaisesRegex(Invalid, "count"):
                if obj is batch:
                    check(data, reg)
                else:
                    check(batch, data)


class WireValues(TestCase):
    def test_invalid_decimal_forms(self):
        for value in (
            "+1",
            "-0",
            "-0.000",
            "01",
            ".5",
            "1.",
            "1e3",
            "NaN",
            "0.0000000001",
            "100000000000000000000",
            "1\n",
            1,
            True,
            0.0,
        ):
            with self.subTest(value=value), self.assertRaises(Invalid):
                units({"n": value}, "n", zero=True)

    def test_exact_signed_limits(self):
        for number in (0, 1, -1, 10**29 - 1, 1 - 10**29):
            self.assertEqual(units({"n": quantity(number)}, "n", zero=True), number)

    def test_dates_and_offsets(self):
        for value in (
            "2026-02-29T08:00:00Z",
            "2026-02-10T08:00:00-00:00",
            "2026-04-10T08:00:00.1234567890Z",
            "0001-01-01T00:00:00+01:00",
            "2026-04-10T08:00:00",
            "2026-04-10T08:00:00+24:00",
        ):
            with self.subTest(value=value), self.assertRaises(Invalid):
                instant({"t": value}, "t")
        self.assertEqual(
            instant({"t": "0001-01-01T00:00:00Z"}, "t"),
            "0001-01-01T00:00:00.000000000Z",
        )

    def test_wire_decoder_rejects_ambiguous_input(self):
        for raw in (
            b'{"x":1,"x":2}',
            b'{"y":{"z":1,"z":2}}',
            b"NaN",
            b"Infinity",
            b"\xff",
            b"{}{}",
            b"[" * 5000 + b"]" * 5000,
        ):
            with self.assertRaises(Invalid):
                decode(raw)
        mixed = {"s": '["' + "}" * 20 + "\\"}
        self.assertEqual(decode(canonical(mixed).encode()), mixed)
        data = fixture("matched")
        self.assertEqual(decode(canonical(data).encode()), data)
