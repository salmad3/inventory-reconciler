"""Check individual movements as well as the arithmetic of one count window."""

from dataclasses import asdict, dataclass

from .values import choice, instant, obj, quantity, require, text, units

DIMENSIONS = ("ledger", "site", "item", "unit")
MAX_ROWS = 2048


def fields(row, *keys):
    require(set(obj(row)) == set(keys), "unexpected or missing fields")


def dimensions(row):
    return tuple(text(row, k) for k in DIMENSIONS)


def scope_of(row):
    fields(row, *DIMENSIONS, "start", "end")
    start, end = instant(row, "start"), instant(row, "end")
    require(start < end, "empty or reversed window")
    return dict(zip(DIMENSIONS, dimensions(row), strict=True), start=start, end=end)


@dataclass(frozen=True, slots=True)
class Entry:
    line: str
    event: str
    delta: int


@dataclass(frozen=True, slots=True)
class Movement(Entry):
    at: str
    state: str


def entries(rows, *, scope=None):
    require(type(rows) is list and len(rows) <= MAX_ROWS, "invalid record count")
    by_line = {}
    events = set()
    for row in rows:
        extra = () if scope is None else ("at", "state")
        fields(row, "line", "event", "delta", *extra)
        line, event = text(row, "line"), text(row, "event")
        require(line not in by_line, "duplicate line")
        require(event not in events, "duplicate event")
        events.add(event)
        delta = units(row, "delta")
        if scope is None:
            by_line[line] = Entry(line, event, delta)
        else:
            at = instant(row, "at")
            require(scope["start"] <= at < scope["end"], "movement outside window")
            state = choice(row, "state", {"posted", "void"})
            by_line[line] = Movement(line, event, delta, at, state)
    return by_line


@dataclass(frozen=True, slots=True)
class Register:
    scope: dict
    opening: int
    lines: dict[str, Entry]


def read_register(raw):
    fields(raw, "scope", "opening", "expected")
    return Register(
        scope_of(raw["scope"]),
        units(raw, "opening", zero=True),
        entries(raw["expected"]),
    )


@dataclass(frozen=True, slots=True)
class Review:
    register: Register
    movements: dict[str, Movement]
    counted: int

    def normalized(self):
        # Stable across row order, equivalent UTC offsets and decimal padding.
        return asdict(self)

    def report(self):
        expected, actual = self.register.lines, self.movements
        opening = self.register.opening
        planned = opening + sum(row.delta for row in expected.values())
        computed = opening + sum(
            row.delta for row in actual.values() if row.state == "posted"
        )
        issues = []
        for line in sorted(expected.keys() | actual.keys()):
            target, row = expected.get(line), actual.get(line)
            if row is None:
                issues.append(dict(code="missing_line", line=line))
                continue
            if row.state == "void":
                issues.append(dict(code="void_event", line=line))
            if target is None:
                issues.append(dict(code="unexpected_line", line=line))
                continue
            if target.event != row.event:
                issues.append(dict(code="wrong_event", line=line))
            if target.delta != row.delta:
                issues.append(
                    dict(
                        code="delta_mismatch",
                        line=line,
                        expected=quantity(target.delta),
                        observed=quantity(row.delta),
                    )
                )
        if self.counted != computed:
            issues.append(
                dict(
                    code="count_mismatch", difference=quantity(self.counted - computed)
                )
            )
        return dict(
            result="review" if issues else "consistent",
            opening=quantity(opening),
            expected=quantity(planned),
            computed=quantity(computed),
            counted=quantity(self.counted),
            exceptions=issues,
            cross_review_checked=False,
        )


def compare(batch, register: Register):
    fields(batch, "scope", "records", "counted")
    scope = scope_of(batch["scope"])
    require(scope == register.scope, "scope mismatch")
    return Review(
        register,
        entries(batch["records"], scope=scope),
        units(batch, "counted", zero=True),
    )
