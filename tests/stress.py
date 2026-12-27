"""Compare deterministic movement histories with independent decimal arithmetic."""

from decimal import Decimal, localcontext
from random import Random

from inventory_core.reconcile import MAX_ROWS, compare, read_register
from inventory_core.values import canonical, decode
from tests.cases import review


def check(condition):
    if not condition:
        raise AssertionError("movement replay disagrees with independent totals")


def replay(size, rng):
    batch, register = review()
    rows, targets = [], []
    total = Decimal(register["opening"])
    for i in range(size):
        delta = Decimal(rng.randrange(1, 10**15)).scaleb(-9) * rng.choice((-1, 1))
        total += delta
        line = dict(line=f"pick-{i}", event=f"door-{i}", delta=format(delta, "f"))
        targets.append(line)
        rows.append(line | {"state": "posted", "at": batch["scope"]["start"]})
    batch.update(records=rows, counted=format(total, "f"))
    register["expected"] = targets
    control = read_register(decode(canonical(register).encode()))

    def run():
        return compare(decode(canonical(batch).encode()), control).report()

    first = run()
    check(first["result"] == "consistent" and Decimal(first["computed"]) == total)
    rng.shuffle(rows)
    check(run() == first)
    if len(rows) >= 2:
        for row, offset in zip(rows[:2], (1, -1), strict=True):
            row["delta"] = format(Decimal(row["delta"]) + offset, "f")
        result = run()
        check(result["result"] == "review" and Decimal(result["computed"]) == total)
        check(
            [issue["code"] for issue in result["exceptions"]] == ["delta_mismatch"] * 2
        )


def main():
    rng = Random(142)
    with localcontext() as ctx:
        ctx.prec = 60
        for size in [0, 1, MAX_ROWS] + [rng.randint(2, 48) for _ in range(250)]:
            replay(size, rng)
    print("Independent totals, replay order and offsetting errors verified.")


if __name__ == "__main__":
    main()
