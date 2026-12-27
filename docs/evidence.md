# Prepare a count

Choose one ledger, site, item and unit. Assign a stable line ID to each expected movement and a distinct event ID to its evidence. A stockroom might pair a dispatch line with a scan. A metering service might pair a scheduled allocation with a usage record. If the source uses local IDs, qualify them upstream so they stay unique across the ledger.

Prepare two files independently. The [register](../fixtures/register.json) holds the opening count and every expected line. The [batch](../fixtures/matched.json) holds the observed movements and a separately measured closing count. Copying movements from one file into the other defeats the comparison.

## Input contract

Both JSON objects require a `scope` with these fields.

| Field | Meaning |
| --- | --- |
| `ledger` | Namespace for movement lines and events |
| `site`, `item`, `unit` | Location, inventory identifier and unit of measure |
| `start`, `end` | Inclusive start and exclusive end of the count window |

The register also requires `opening` and an array named `expected`. Each entry contains `line`, `event` and `delta`. The batch instead supplies `counted` and a `records` array. Each observed movement contains the same three fields plus `at` and `state`.

- Use case-sensitive ASCII identifiers of 1 to 128 characters. Letters, digits and `._:/+-` are allowed.
- Supply signed quantities as decimal strings. A positive change adds inventory. A negative change removes it. Changes must be nonzero. The opening and closing counts can be zero or negative. Use at most 20 integer digits and nine fractional digits. Omit leading plus signs, excess leading zeros and exponents.
- Give each timestamp a date, a time with seconds and a UTC offset or `Z`. Up to nine fractional digits are preserved. Equivalent offsets compare equal. An unknown offset of `-00:00` is invalid.
- Use `posted` for a movement that counts. A `void` preserves its original delta as evidence, contributes zero and requires review.
- Each file may contain up to 2,048 rows and 1 MiB of UTF-8 JSON. Duplicate keys, repeated line or event IDs within a file, unexpected fields and out-of-window timestamps invalidate the input.

The register and batch must have equal scopes. Use one row per movement. Split partial movements upstream into independently identifiable lines. Convert units before comparison and preserve the conversion record outside the index.

## Read a result

`expected` is the opening count plus the registered changes. `computed` uses posted movements. `counted` is the submitted closing count. The tool compares event IDs and signed changes for each line even when all three totals agree.

| Code | Investigate |
| --- | --- |
| `missing_line`, `unexpected_line` | A line appears in only one file. |
| `wrong_event` | The evidence ID differs from the registered event. |
| `delta_mismatch` | A movement changed in quantity or direction. |
| `void_event` | An observed event was voided. |
| `count_mismatch` | The closing count differs from the computed balance. The difference is counted minus computed. |

The gateway refuses unregistered identities before indexing. Local `audit` records the observations you supply, including disagreements. Review untrusted batches with `check` before adding them to a trusted history.

## Check across reviews

Run this example once in a fresh shell from the project root. It uses a disposable key. Preserve a dedicated key for as long as you retain any real index.

```sh
umask 077
work=$(mktemp -d)
export INVENTORY_CORE_KEY=$(openssl rand -hex 32)
python3 -m inventory_core audit fixtures/matched.json --register fixtures/register.json --index "$work/history.db"
python3 -m inventory_core audit fixtures/void.json --register fixtures/register.json --index "$work/history.db"
python3 -m inventory_core conflicts --index "$work/history.db"
```

The first audit passes. The second audit and the conflict listing exit 1. The void affects the earlier use of the event. The reported closing count also changed for that window. Replaying the first review leaves both findings in history.

| Code | Historical condition |
| --- | --- |
| `event_reused` | The same event appears on different lines in one ledger. |
| `line_reassigned` | One line refers to several event IDs. |
| `event_changed` | A repeated event changed its window, dimensions, timestamp or signed amount. |
| `event_void_recorded` | A void exists for this event anywhere in the ledger. |
| `window_revised` | The opening count, expected register or closing count changed for the same scope. |

Review identities normalize row order, decimal padding and UTC offsets. Transport retries require identical bytes. The index uses keyed digests and retains the initial delivery outcome. Keep the source files separately. A conflict listing contains at most 10,000 rows. If `truncated` is true, investigate against the retained source archive before relying on the result.

The tool cannot establish that either source is complete, that an external record is authentic or that one window's closing count became the next window's opening count. It performs no unit conversions and never changes a source system.
