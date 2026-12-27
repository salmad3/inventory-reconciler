# Delivery under contention

A short sender queue can hide a long wait at the source. In one run, 7,200 reviews reached the standby and only two attempts returned HTTP 503. The slowest 72 reviews still waited an average of 31.29 seconds for a producer to take them.

## Shared storage

Each trial ran three independent PostgreSQL workloads, two SQLite producer drills and the database suite on one Mac. Each PostgreSQL workload scheduled 48 reviews per second for 150 seconds. The 16 senders could each have four unconfirmed reviews in their queues. A full queue blocked its own source. The receipt clock started at the scheduled arrival, before that wait.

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

## Producer restarts

Each [producer drill](README.md#producer-restarts) restarted eight of sixteen producers and checked 1,024 receipts. Every receiver used one warm worker, grouped writes and a 100 ms admission wait. Timing includes queue creation, restarts and receipt checks.

| Trial | SQLite journal | Result |
| --- | --- | --- |
| A | Rollback | Missed the 90 s deadline after 353 new receipts appeared in the gateway log |
| A | WAL | Verified all receipts in 54.80 s |
| B | WAL, earlier worker | Verified all receipts in 22.71 s |
| B | WAL, current worker | Verified all receipts in 23.55 s |

Three producers in the rollback run exhausted their 45-second capacity waits. The receiver log counts replies and cannot replace the missing audit. Keep the original input through each complete acknowledgment. After a temporary exit, [resume ingestion](../README.md#queue-a-review-for-durable-delivery) with the original IDs and bytes.

## Lost replies

Four concurrent [fault drills](README.md) each scheduled 1,120 direct submissions, interrupted the gateway, held the SQLite writer for eight seconds and discarded 22 successful replies. Each sender verified every receipt within its original attempt budget. Each run included one HTTP 503. The runs covered grouped rollback with immediate admission or a 100 ms wait, plus individual and grouped writes with WAL and a 100 ms wait.

A heavier run overlapped the failover drill, a second replicated workload and database tests. With rollback and immediate admission, the sender confirmed 749 of 1,120 inputs. The generator reached its limit of 256 active submissions and left 295 inputs unsent. Another 76 went unconfirmed after submission. The receiver had stored six of those. The drill failed and discarded its temporary store.

In a separate repeat with rollback, 20 submissions exhausted all six attempts. Replaying their original IDs and bytes after restart recovered three existing receipts and created 17. The concurrent WAL run with a 100 ms admission wait confirmed all 1,120 on the first pass.

To measure recovery separately, run the burst test from the project root. It schedules 3,000 arrivals in six seconds. In one run, 1,108 receipts reached the sender on the first pass. Replay after restart recovered 22 existing receipts and created 1,870. The audit then matched all 3,000 inputs.

```sh
LOAD_COMMIT_GROUPS=1 LOAD_WARM=1 LOAD_ADMISSION=100ms LOAD_JOURNAL=wal \
  make gateway-load PROFILE=backlog PYTHON=python3.12
```

A [worker stall test](../commits_test.go) withholds the write permit. One request times out in the worker and seven expire in the queue. The first retry creates a receipt and the next returns the same one. The gateway logs `worker_timeout` and `queue_timeout` separately. These counts identify the stage of expiry. They cannot determine why a storage operation stalled.

## Failover

The [cutover drill](README.md#read-the-timing-report) stops the old writer and verifies every confirmed receipt on the promotion candidate before resuming delivery. Compare `confirmed_before_promotion` with `rows_before_promotion`. A committed review can reach the standby even if its reply never reaches the sender. A missing confirmed receipt fails the drill immediately.

With a nine-second storage wait and grouped writes, the standby held 4,970 reviews before promotion. The senders had confirmed 4,967. The fence blocked four attempts to restart the former writer. All 14,400 receipts matched the replica after recovery. Senders observed 5 HTTP 503s and 105 HTTP 429s. Arrival to receipt p99 was 10.14 seconds. The five-minute drill shared the host with other tests.

## Reproduction

Use the [database setup](../../docs/verification.md#run-the-full-database-suite) and run the following commands in separate shells. The first starts one replicated workload with the current worker. The second exercises the producer restart path. Set `LOAD_JOURNAL=delete` in the second command to compare rollback behavior on a fresh store.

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
  LOAD_ADMISSION=100ms LOAD_TIMINGS=1 \
  TEST_PYTHON=python3.12 GATEWAY_LOAD=producers \
  go test -C gateway -race -count=1 -timeout=175s -v -run '^TestGatewayLoad$' .
```

The trials used Go 1.27.4, Python 3.12.11, psycopg 3.3.10 and PostgreSQL 18.7 on Apple silicon. All live databases and journals shared a disk. Only [catalog preparation](../../docs/verification.md#primary-setup-under-disk-contention) used a separate memory volume. The producer tests ran under the Go race detector with extra logging on failure. The commands reproduce the workload settings. Host contention varied, and the earlier build predates the public history.
