# Inventory reconciler

Check each inventory movement against an independent register and reconcile the closing count. The Python CLI works offline. An optional Go gateway accepts reviews from other systems and returns a receipt for each stored submission.

**Experimental.** The [failure drills](gateway/load/README.md) run on one machine. Under heavy disk load, producers can time out while waiting for queue space.

## Local check

Use Python 3.12 or later on macOS or Linux. Run the examples from the repository root. They use the standard library and leave both files unchanged.

The [register](fixtures/register.json) starts with 48 boxes. It lists a delivery of 12 and a shipment of 7. The [first batch](fixtures/matched.json) records both movements and a closing count of 53.

```sh
python3 -m inventory_core check \
  fixtures/matched.json \
  --register fixtures/register.json \
  --format text
```

```text
consistent
Opening   48
Expected  53
Computed  53
Counted   53
```

The [second batch](fixtures/offsetting.json) records 10 boxes in and 5 out. The errors cancel in the total. The line IDs show which movements to investigate.

```sh
python3 -m inventory_core check \
  fixtures/offsetting.json \
  --register fixtures/register.json \
  --format text
```

```text
review
Opening   48
Expected  53
Computed  53
Counted   53
in-71   expected 12, observed 10
out-83  expected -7, observed -5
```

For scripts, omit `--format text` to get JSON. The exit status is `0` for a consistent batch, `1` for a discrepancy and `2` if the check could not run.

## Your own records

Start with one item at one site, in one unit, over the same time window in both files. Supply the expected movements independently of the observations. A movement missing from both sources can go undetected.

- [Prepare the files](docs/evidence.md#input-contract) using stable line and event IDs. The expected balance uses the register. The computed balance uses posted movements. The counted balance comes from the closing observation.
- [Check across batches](docs/evidence.md#check-across-reviews) with `audit` when you need a local SQLite history. Run `conflicts` to find earlier reviews affected by a reused or voided event.

## Delivery between systems

Use the [gateway](gateway/README.md) when the receiver owns the register. It authenticates the sender over mutual TLS and stores the assessment and receipt in one SQLite or PostgreSQL transaction. A receipt confirms storage. The receiver can [inspect the assessment](gateway/README.md#submit-once-and-inspect) separately.

If a reply is lost, retry with the original delivery ID and bytes. A [durable outbox](gateway/README.md#queue-a-review-for-durable-delivery) keeps unconfirmed submissions across sender restarts.

[Verification](docs/verification.md) · [Recovery](gateway/recovery.md) · [Security](SECURITY.md) · [MIT license](LICENSE)
