# Inventory reconciler

Use this Python command-line tool to check a warehouse shift before you close the stock ledger. It compares each planned receipt and shipment with a scan, checks the closing count and lists discrepancies for review. Your stock records stay unchanged.

## Check a shift

The North warehouse team counts 53 boxes of filters, exactly what the stock ledger predicts. Did the team receive 10 boxes or 12?

The [ledger](fixtures/register.json) starts at 48 boxes and records 12 in and 7 out. The [scans](fixtures/offsetting.json) show 10 in and 5 out. Both give a net gain of five.

![From 48 boxes, the register adds 12 and subtracts 7. The scans add 10 and subtract 5. Both end at 53.](docs/diagrams/movements.svg)

From the repository root, run the check with Python 3.12 or later on macOS or Linux. It runs offline with the standard library. The first example exits with status `1` because the quantities differ.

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

Start with receiving slip `in-71` and scan `scan-11`. Then compare dispatch line `out-83` with `scan-19`. The minus sign means stock left the warehouse. Use the original paperwork to decide which record to correct.

Run the same check with [scans that match the ledger](fixtures/matched.json).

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

For a script, omit `--format text` to get JSON. Exit status `0` means agreement, `1` means a discrepancy needs review and `2` means the check could not run.

## Use your own records

Export [two JSON files](docs/evidence.md#input-contract) for the same ledger, site, item, unit and time window. Replace the example paths above.

- **Register** (`--register`). Include the opening stock and each expected receipt or shipment. Add receipts and subtract shipments to get `Expected`.
- **Batch** (first argument). Include the scans and an independent closing count (`Counted`). The tool adds posted scans to the opening stock to get `Computed`.

Give each movement a line ID and each scan an event ID. Pair them in both files. Keep those IDs stable across exports. A movement missing from both files can escape detection.

## Keep a history or accept deliveries

For a single shift, `check` needs only the files. To catch a scan used twice across shifts, [run `audit` for each batch and inspect `conflicts`](docs/evidence.md#check-across-reviews). Keep the same SQLite index and key.

If a warehouse sends counts to a separate team that holds the register, the optional [Go gateway](gateway/README.md) runs the comparison over mutually authenticated HTTPS. The warehouse gets a receipt when the receiver stores the review. The receipt confirms storage, even when the counts disagree. The team that holds the register [inspects the result](gateway/README.md#submit-once-and-inspect).

For interrupted transfers, [queue a batch](gateway/README.md#queue-a-review-for-durable-delivery) or [resume a file of batches](gateway/README.md#resume-a-retained-source). Delivery is experimental. In [local recovery tests](gateway/load/results.md), disk contention sometimes left reviews waiting at the source after traffic resumed.

[Verification](docs/verification.md) · [Recovery](gateway/recovery.md) · [Security](SECURITY.md) · [MIT license](LICENSE)
