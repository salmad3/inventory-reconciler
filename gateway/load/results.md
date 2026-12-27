# Delivery under contention

If the receiver stalls, keep each review at its source until the sender confirms a durable enqueue. In a local fault drill, four pending entries per sender kept the combined queue at 64 or fewer. Another 444 scheduled reviews were still waiting at their sources at the busiest one-second sample. All 1,120 eventually reached the receiver.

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

In the original rollback run, three producers exhausted their capacity waits. The 90-second limit stopped the remaining 13 after the receiver logged 353 new receipts. Repeating the drill on the original code gave the same exit counts and 338 new receipts.

The receiver sometimes started the next write before callers released the previous group’s slots. To isolate the cost, a disposable test copy paused for 400 ms immediately before each SQLite commit that changed the existing receiver index. The rollback journal and full synchronization stayed enabled.

| Admission wait | Wait to fill a group | Result |
| --- | --- | --- |
| 100 ms | None | 768 new receipts logged before timeout |
| 100 ms | 5 ms | 954 new receipts logged before timeout |
| 1 s | 5 ms | All 1,024 receipts verified in 66.47 s |

The first run recorded 96 single writes and 96 groups of seven. That averages four receipts per write. Even without other costs, 256 writes at 400 ms take 102.4 seconds. With both waits enabled, 127 of 129 writes carried eight receipts. A repeat verified all 1,024 in 68.99 seconds.

On a shared disk without the artificial pause, three replicated workloads, database tests and direct submissions competed with the producers. With both waits enabled, the WAL receiver verified 1,024 receipts in 44.72 seconds. Rollback logged 428 new receipts and six worker timeouts before the cutoff. Even a full group on every one of its 70 logged commits would have covered only 560 reviews. Extra queue space cannot make that write rate meet the deadline.

To check recovery, a separate run kept the 400 ms pause through a restart. When the first pass timed out, the worker log showed 544 new receipts and the HTTP log showed 538 successful creations. The harness reopened the same queues and repeated the original input. The receiver created 480 more receipts and the audit verified all 1,024. Recovery took another 76.79 seconds. In an earlier test of the recovery harness under the same delay, one producer exhausted its capacity wait during replay.

A separate WAL test blocked receiver commits for 55 seconds. One producer exited with status 75 after its 45-second capacity wait, and the harness stopped the other 15. Replaying the same input from the same queues took 24.20 seconds, including the rest of the stall. All 16 producers completed and all 1,024 receipts matched. The drill still failed its first deadline.

## Lost replies

One earlier [direct run](README.md) confirmed 749 of 1,120 scheduled submissions. The generator skipped 295 arrivals at its limit of 256 active calls. Of the 76 attempted submissions without verified replies, the receiver had committed six. The temporary store no longer exists.

The [paired drills](README.md#durable-delivery-under-the-same-faults) scheduled the same arrivals, restarted the gateway and asked a competing writer to hold its lock for five seconds. Both used one warm worker, a one-second admission wait and a five-millisecond wait to fill a group. The direct client could make up to six attempts per submission. The outbox kept retrying from disk and paused each source independently when its window filled.

| SQLite journal | Direct receipts before offline replay | Outbox receipts | Outbox receipt p99 |
| --- | ---: | ---: | ---: |
| Rollback | 898 / 1,120 | 1,120 / 1,120 | 17.32 s |
| WAL | 1,120 / 1,120 | 1,120 / 1,120 | 6.29 s |

The direct rollback run skipped 213 arrivals and exhausted nine retry budgets. Offline replay found two existing receipts and created 220. Both outbox runs recovered all 22 deliberately discarded replies. The receipt clock includes time waiting at the source. These tests shared a host with a failover drill and other checks. The two paths have different retry budgets, so compare completion before latency.

With three competing replicated workloads and a two-second admission wait, the direct WAL sender confirmed only 719 reviews. The remaining 401 comprised 317 skipped arrivals and 84 exhausted retry budgets. Replay returned seven existing receipts and created 394. The audit verified all 1,120. The first pass still failed.

With a 175 ms pause before each write commit on rollback storage, both outbox runs recovered all 1,120 receipts, including 22 discarded replies per run. Receipt p99 reached 54.11 seconds with a one-second admission wait and 50.12 seconds with two seconds. The corresponding direct runs confirmed 675 and 647 receipts before replay.

## Failover

The [cutover drill](README.md#read-the-timing-report) stops the old writer and verifies every confirmed receipt on the promotion candidate before resuming delivery. Compare `confirmed_before_promotion` with `rows_before_promotion`. A committed review can reach the standby even if its reply never reaches the sender. A missing confirmed receipt fails the drill immediately.

The five-minute run used a nine-second storage wait, 100 ms for admission and 5 ms to fill a commit group. At promotion the standby held all 4,973 receipts that senders had confirmed. The fence blocked four attempts to restart the former writer. All 14,400 receipts matched the replica after recovery. Senders observed two HTTP 503s and 119 HTTP 429s. Arrival to receipt p99 was 11.48 seconds. The drill shared the host with other tests.

## Reproduction

Use the [database setup](../../docs/verification.md#run-the-full-database-suite) and run the following commands in separate shells. The first starts one replicated workload with the current worker. The second exercises producer restarts with both waits enabled. Set `LOAD_JOURNAL=delete` in the second command to compare rollback behavior on a fresh store.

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

The trials used Go 1.27.4, Python 3.12.11, psycopg 3.3.10 and PostgreSQL 18.7 on Apple silicon. All live databases and journals shared a disk. Only [catalog preparation](../../docs/verification.md#primary-setup-under-disk-contention) used a separate memory volume. The Go race detector monitored the producer tests. These commands use the real storage path without the artificial commit delays. Host contention varied between runs.
