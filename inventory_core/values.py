"""Exact wire values. Neither the Decimal context nor floating point affects totals."""

import json
import re
from datetime import UTC, datetime
from uuid import UUID

MAX_BYTES = 1 << 20
TAG = r"[A-Za-z0-9._:/+-]{1,128}"


class Invalid(ValueError):
    """Validation errors contain field names, never the offending values."""


def require(ok, message):
    if not ok:
        raise Invalid(message)


def obj(value):
    require(type(value) is dict, "expected an object")
    return value


def text(record, key, pattern=TAG):
    value = obj(record).get(key)
    require(isinstance(value, str) and re.fullmatch(pattern, value), f"invalid {key}")
    return value


def uid(row, key):
    raw = text(row, key, r"[a-fA-F0-9-]{36}")
    try:
        value = UUID(raw)
    except ValueError:
        raise Invalid(f"invalid {key}") from None
    require(str(value) == raw.lower() and value.int, f"invalid {key}")
    return str(value)


def choice(row, key, allowed):
    v = text(row, key)
    require(v in allowed, f"unsupported {key}")
    return v


def units(row, key, *, zero=False):
    scale = 9
    value = text(row, key, rf"-?(?:0|[1-9][0-9]{{0,19}})(?:\.[0-9]{{1,{scale}}})?")
    whole, _, fraction = value.removeprefix("-").partition(".")
    n = int(whole + fraction.ljust(scale, "0"))
    if value.startswith("-"):
        require(n, f"invalid sign for {key}")
        n = -n
    require(zero or n, f"zero {key}")
    return n


def quantity(n):
    whole, fraction = divmod(abs(n), 10**9)
    return ("-" if n < 0 else "") + f"{whole}.{fraction:09d}".rstrip("0").rstrip(".")


def instant(row, key):
    raw = text(
        row,
        key,
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
    )
    require(not raw.endswith("-00:00"), "unknown UTC offset")
    try:
        dt = datetime.fromisoformat(raw).astimezone(UTC)
    except (ValueError, OverflowError):
        raise Invalid(f"invalid {key}") from None
    frac = re.search(r"\.([0-9]+)", raw)
    return (
        dt.replace(tzinfo=None).isoformat(timespec="seconds")
        + "."
        + (frac[1] if frac else "").ljust(9, "0")
        + "Z"
    )


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _pairs(pairs):
    data = {}
    for key, value in pairs:
        require(key not in data, "duplicate JSON key")
        data[key] = value
    return data


def _invalid_number(_):
    raise Invalid("non-finite JSON number")


def _bound_structure(raw):
    # Bound decoder allocation before creating containers. Escaped quotes
    # and brackets inside a string cannot change the nesting level.
    depth = containers = separators = 0
    quoted = False
    for token in re.finditer(rb'\\.|["{},\[\]]', raw):
        mark = token[0]
        if mark == b'"':
            quoted = not quoted
        elif not quoted:
            if mark in (b"{", b"["):
                depth += 1
                containers += 1
            elif mark in (b"}", b"]"):
                depth -= 1
            elif mark == b",":
                separators += 1
            require(
                0 <= depth <= 8 and containers <= 4096 and separators <= 16384,
                "excessive JSON structure",
            )


def decode(raw):
    require(len(raw) <= MAX_BYTES, "input exceeds byte limit")
    _bound_structure(raw)
    try:
        return json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_pairs,
            parse_constant=_invalid_number,
        )
    except Invalid:
        raise
    except (ValueError, RecursionError, OverflowError):
        raise Invalid("invalid JSON") from None
