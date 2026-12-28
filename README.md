# Inventory reconciler

Check incoming and outgoing stock against an independent register and a physical count. The Python command-line tool flags missing, changed or voided movements even when the closing totals agree.

**Experimental.** In [single-host tests](gateway/load/results.md#producer-restarts), producers sometimes timed out waiting for queue space under heavy disk load.

## Warehouse example

The North warehouse starts with 48 boxes of filters. The [register](fixtures/register.json) and [scans](fixtures/matched.json) show 12 received and 7 shipped. Staff count 53 boxes at closing.

Run these examples from the repository root with Python 3.12 or later on macOS or Linux. They run offline using the standard library.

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

The [second set of scans](fixtures/offsetting.json) shows 10 boxes in and 5 out. Both errors disappear in the total.

![From 48 boxes, the register adds 12 and subtracts 7. The scans add 10 and subtract 5. Both end at 53.](docs/diagrams/movements.svg)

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

Omit `--format text` for JSON. Exit status `0` means agreement, `1` means discrepancies and `2` means the check could not run.

## Your records

Prepare [two JSON files](docs/evidence.md#input-contract) for one item, site, unit and time window.

- The **register** supplies the opening balance and expected movements. Their sum gives `Expected`.
- The **batch** supplies observed movements and a physical count (`Counted`). The tool adds posted movements to the opening balance to get `Computed`.

Use stable IDs such as `out-83` for the shipment line and `scan-19` for its scan. A movement missing from both sources can go undetected.

## Commands and storage

| Task | Command |
| --- | --- |
| Check one batch without saving it | `check` |
| Track scans across batches | [`audit`](docs/evidence.md#check-across-reviews) with the same SQLite index and key each time |
| Find reused or voided scans | [`conflicts`](docs/evidence.md#check-across-reviews) on that index |
| Send a batch to the register owner | [`gateway submit`](gateway/README.md#submit-once-and-inspect) over mutual TLS |
| Resume delivery after a restart | [`gateway outbox enqueue`](gateway/README.md#queue-a-review-for-durable-delivery) to save locally, then `gateway outbox drain` to send |
| Resume an interrupted input file | [`gateway outbox ingest -source-id`](gateway/README.md#resume-a-retained-source) with a dedicated grouped queue |

The optional [Go gateway](gateway/README.md) runs the Python check and stores the assessment in SQLite or PostgreSQL. **A receipt confirms storage**, even for a batch with discrepancies. The receiver can [inspect the result](gateway/README.md#submit-once-and-inspect). If the reply is lost, resubmit the same bytes with the same delivery ID.

[Verification](docs/verification.md) · [Recovery](gateway/recovery.md) · [Security](SECURITY.md) · [MIT license](LICENSE)
