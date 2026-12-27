# Delivery under contention

Keep each review at its source until the sender confirms a durable enqueue. Four pending entries per sender capped the combined queue at 64. In the [slowest rollback run](#delayed-commits), another 928 scheduled reviews waited at their sources. The receiver eventually confirmed all 1,120.

## Shared storage

Each trial ran three independent PostgreSQL workloads, two SQLite producer drills and the database suite on one Mac. Each PostgreSQL workload scheduled 48 reviews per second for 150 seconds. Each of the 16 senders could have four unconfirmed reviews in its queue. A full queue blocked its own source. The receipt clock started at the scheduled arrival, before that wait.

The table compares two workloads with 32 MiB of shared buffers each. Both grouped writes. An earlier development build looked up each receipt in a separate transaction. The current worker shares a read snapshot and limits the spread of deadlines in a group to one second. The third workload used the current worker with 128 MiB of buffers.

| Trial | Worker | Receipt p99 | Peak waiting at source | HTTP 429 | HTTP 503 |
| --- | --- | ---: | ---: | ---: | ---: |
| A | Earlier | 30.97 s | 1,182 | 0 | 0 |
| A | Current | 32.70 s | 1,111 | 28 | 2 |
| B | Earlier | 6.09 s | 252 | 0 | 0 |
| B | Current | 5.90 s | 204 | 0 | 0 |

All six workloads verified every receipt against the replica. The HTTP columns count attempts, including those the sender retried. Both 503s in trial A followed canceled database statements. The peak is the largest one-second sample of reviews due but still awaiting durable enqueue.

For the slowest 72 reviews on the current worker in A, durable enqueue took another 1.29 seconds on average after dispatch. The remaining wait for a receipt averaged 0.73 seconds. None of those reviews needed a retry. Look at source age before changing the retry limit.

Trial B reversed the launch order and used write-ahead logging (WAL) for both SQLite drills. Its competing database suite also failed a setup connection before a promotion test. The lab now [reuses one connection](../../tests/cluster.py) for primary setup and can retry a timeout before issuing any SQL. The trials give no consistent latency advantage to either worker.

Two later rounds also ran direct fault drills on the same disk. Each of the six replicated workloads verified all 7,200 receipts. Receipt p99 ranged from 25.62 to 43.02 seconds. These runs used immediate group dispatch.

## Producer restarts

The [producer drill](README.md#producer-restarts) interrupts eight of sixteen producers after their first four entries reach disk. Each producer has 64 reviews. A batch can wait 45 seconds for space. The whole run has 90 seconds to complete, including queue creation and restarts.

One rollback run logged 428 new receipts across 70 commits before the deadline. The gateway recorded six worker timeouts. Even eight reviews on every commit would have covered only 560. The WAL receiver running alongside it verified all 1,024 in 44.72 seconds.

To test whether larger groups could close the gap, four disposable copies ran side by side with the same producer inputs. The default rollback receiver logged 317 creations before timeout. Doubling both the admission limit and group size from eight to sixteen brought that count to 402. Both needed recovery. Keeping the limit at eight and reusing the journal verified all 1,024 in 59.99 seconds on the first pass.

In a separate instrumented comparison, the default receiver spent 39.29 seconds processing writes after the schema check and before calling `commit()` and 4.49 seconds in that call. With journal reuse those totals were 5.69 and 12.90 seconds. Timing only the final call would have missed where the receiver spent most of its time.

Waiting briefly for more reviews can help when commits are slow. With a 400 ms pause before each write commit, immediate dispatch produced 96 single writes and 96 groups of seven. At four reviews per write, 1,024 reviews take at least 102.4 seconds. A one-second admission wait and five milliseconds to fill a group brought that run down to 66.47 seconds. Repeating the delayed drill with journal reuse took 61.88 seconds. Of 129 commits, 127 carried eight reviews.

With both waits enabled, three producer drills, two durable senders, three replicated workloads and the database tests shared a disk. The SQLite tests in the table used no artificial delay. Each producer drill verified 1,024 receipts on the first pass. Each durable sender verified all 1,120 receipts, including 22 deliberately lost replies.

| SQLite journal | Producer restart drill | Durable sender receipt p99 | Peak waiting at source |
| --- | ---: | ---: | ---: |
| Default rollback | 56.14 s | 28.09 s | 790 |
| Reused rollback | 33.48 s | 13.56 s | 278 |
| WAL | 29.49 s | Unmeasured | Unmeasured |

Each replicated workload verified all 7,200 receipts. Five database tests timed out during setup. The lab now gives [database creation](../../docs/verification.md#run-the-full-database-suite) its own 35-second budget. Delivery queries retain their six-second limit. All 95 tests passed on a separate run.

A recovery test kept the 400 ms pause through a restart. When the first pass timed out, the worker log showed 544 new receipts and the HTTP log showed 538 successful creations. The harness reopened the same queues and repeated the original input. The receiver created 480 more receipts and the audit verified all 1,024. Recovery took another 76.79 seconds. In an earlier test of the recovery harness under the same delay, one producer exhausted its capacity wait during replay.

A WAL test blocked receiver commits for 55 seconds. One producer exited with status 75 after its 45-second capacity wait, and the harness stopped the other 15. Replaying the same input from the same queues took 24.20 seconds, including the rest of the stall. All 16 producers completed and all 1,024 receipts matched. The drill still failed its first deadline.

## Lost replies

The [paired drills](README.md#durable-delivery-under-the-same-faults) scheduled the same arrivals, restarted the gateway and asked a competing writer to hold its lock for five seconds. Both used one warm worker, a one-second admission wait and a five-millisecond wait to fill a group. The direct client could make up to six attempts per submission. The outbox kept retrying from disk and paused each source independently when its window filled.

| SQLite journal | Direct receipts before offline replay | Outbox receipts | Outbox receipt p99 |
| --- | ---: | ---: | ---: |
| Rollback | 898 / 1,120 | 1,120 / 1,120 | 17.32 s |
| WAL | 1,120 / 1,120 | 1,120 / 1,120 | 6.29 s |

The direct rollback run skipped 213 arrivals and exhausted nine retry budgets. Offline replay found two existing receipts and created 220. Both outbox runs recovered all 22 deliberately discarded replies. The receipt clock includes time waiting at the source. These tests shared a host with a failover drill and other checks. The two paths have different retry budgets, so compare completion before latency.

With three competing replicated workloads and a two-second admission wait, the direct WAL sender confirmed only 719 reviews. The remaining 401 comprised 317 skipped arrivals and 84 exhausted retry budgets. Replay returned seven existing receipts and created 394. The audit verified all 1,120. The first pass still failed.

### Delayed commits

With a 175 ms pause before each write commit, the default rollback journal produced 99th percentile receipt times of 54.11 seconds and 50.12 seconds with admission waits of one and two seconds. For the slowest 12 reviews in the first run, the wait before dispatch averaged 46.38 seconds. The final HTTP attempt averaged 0.61 seconds. A full queue held later arrivals at the source while the receiver processed earlier writes.

Each row below pairs simultaneous outbox runs with one second for admission and the same 175 ms pause. Every run verified 1,120 receipts and recovered 22 discarded replies.

| Other work on the host | Default rollback p99 | Reused rollback p99 |
| --- | ---: | ---: |
| Replicated load, direct submissions and database tests | 100.96 s | 51.45 s |
| Failover, WAL and database tests | 33.38 s | 11.43 s |
| Failover, WAL, direct submissions and producer restarts | 48.70 s | 14.47 s |

The last row used the [stricter reply loss check](README.md#durable-delivery-under-the-same-faults). The concurrent WAL run reached 13.96 seconds. The default rollback sender observed three HTTP 503s and the sender using journal reuse observed six. Both retried successfully.

In the first row, the peak waiting at the source fell from 928 to 629 with journal reuse. The slowest 12 reviews still waited an average of 44.14 seconds for dispatch. The same journal setting produced widely different latencies as competing writes changed.

Against the same receiver using journal reuse, the direct sender confirmed 612 of 1,120 in that run. Offline replay found six existing receipts and created 502. The lock injection failed in the default direct run, so it provides no comparison. In a repeat under lighter load, both lock injections succeeded. The direct sender needed replay for 18 reviews with the default receiver and four with journal reuse.

## Failover

The [cutover drill](README.md#read-the-timing-report) stops the old writer and verifies every confirmed receipt on the promotion candidate before resuming delivery. Compare `confirmed_before_promotion` with `rows_before_promotion`. A committed review can reach the standby even if its reply never reaches the sender. A missing confirmed receipt fails the drill immediately.

Two five-minute runs used a nine-second storage wait, 100 ms for admission and 5 ms to fill a commit group. Each standby held every confirmed receipt at promotion. In both runs the fence blocked four attempts to restart the former writer and all 14,400 receipts matched the replica after recovery.

| Run | Confirmed at promotion | Receipt p99 | HTTP 429 | HTTP 503 |
| --- | ---: | ---: | ---: | ---: |
| Earlier | 4,973 | 11.48 s | 119 | 2 |
| During the journal comparison | 4,972 | 7.49 s | 81 | 4 |

Both runs used PostgreSQL. The SQLite journal setting affected a separate workload on the same host.

## Reproduction

Use the [database setup](../../docs/verification.md#run-the-full-database-suite) and run the following commands in separate shells. The first starts one replicated workload with the current worker. The second exercises producer restarts with both waits enabled. Repeat the second command with `LOAD_JOURNAL=delete` and `LOAD_JOURNAL=persist` to compare rollback journals on fresh stores.

```sh
LOAD_PYTHON="$PWD/.venv/bin/python" GOMAXPROCS=4 \
  OUTBOX_GROUP=8 OUTBOX_WAIT=500ms OUTBOX_RATE=48 \
  LOAD_JOURNAL=replicated LOAD_WARM=1 LOAD_COMMIT_GROUPS=1 \
  LOAD_ADMISSION=100ms LOAD_TIMINGS=1 LOAD_SOURCE_WINDOW=4 \
  LOAD_SPLIT_SOURCES=1 LOAD_SLOW_RATE=8 LOAD_START_RATE=2 \
  make gateway-load PROFILE=pressure-long PYTHON=python3.12
```

```sh
LOAD_WARM=1 LOAD_COMMIT_GROUPS=1 LOAD_JOURNAL=wal \
  LOAD_COMMIT_WAIT=5ms LOAD_ADMISSION=1s LOAD_TIMINGS=1 \
  TEST_PYTHON=python3.12 GATEWAY_LOAD=producers \
  go test -C gateway -race -count=1 -timeout=5m -v -run '^TestGatewayLoad$' .
```

The journal comparisons used Go 1.27.4, Python 3.12.11, SQLite 3.50.4, psycopg 3.3.10 and PostgreSQL 18.7 on Apple silicon. All live databases and journals shared a disk. Only [catalog preparation](../../docs/verification.md#primary-setup-under-disk-contention) used a separate memory volume. The Go race detector monitored the producer tests.

The commands use ordinary commits. For the delayed drills, a disposable copy of [the SQLite worker](../../inventory_core/storage.py) slept immediately before `db.commit()` in `private_db`. The pause applied only to writes to an existing `index.db` with `db.total_changes > 0`. Source journals, reads and initialization used normal storage timing.
