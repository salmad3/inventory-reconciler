# Delivery drills

See the [measured results](results.md) for the shared disk and restart tests. Run these tests from the repository root. Each run starts its own loopback listener and generates synthetic counts. The harness compares the delivered bytes with the stored digests, checks receipts and verifies event conflicts against the input. A successful retry can follow one or more failed attempts.

```sh
make gateway-load PROFILE=smoke PYTHON=python3.12
make gateway-load PROFILE=faults PYTHON=python3.12
```

The smoke check sends 45 reviews from 16 identities. The fault drill schedules 32 reviews per second for 35 seconds. It restarts the gateway, requests a five-second writer lock and discards selected successful replies. The log gives the acquisition time and the time from acquisition through release separately. If the lock helper fails, the drill still audits receipts. Exclude reports with `writer_lock_failed` from timing comparisons. The test exits with a failure.

By default the direct sender keeps at most 256 submissions in flight. `client_shed` counts arrivals it skipped at that limit. `unattempted` counts other calls that ended before a transport attempt. A response code of zero means the client obtained no HTTP status. `attempted_unconfirmed` counts submissions that went to the transport without a verified receipt. Check `attempts_exhausted` to see how many used all six attempts.

For `faults`, set `LOAD_SUBMIT_WINDOW=1` or `2` to limit active calls per certificate. The [sender](../submit_load_test.go) leaves later reviews in the input file. Each review has 40 seconds from scheduled arrival, including that wait. A review that expires in the file counts as unattempted. Compare the number confirmed before comparing `ack_p99_ms`, which includes only verified replies.

When a receipt is missing, `faults` restarts the gateway and replays the original IDs and bytes for the missing receipts. The first pass still fails. Look under `replay` for the new audit. HTTP 200 recovered an existing receipt and HTTP 201 created one.

### Durable delivery under the same faults

```sh
for profile in faults durable-faults; do
  LOAD_JOURNAL=wal LOAD_COMMIT_GROUPS=1 LOAD_WARM=1 \
    LOAD_ADMISSION=1s LOAD_COMMIT_WAIT=5ms LOAD_TIMINGS=1 \
    OUTBOX_GROUP=4 OUTBOX_WAIT=50ms OUTBOX_LIMIT=16 \
    make gateway-load PROFILE="$profile" PYTHON=python3.12
done
```

The [durable drill](../durable_load_test.go) gives each identity a separate cursor over the input file and a window of four unconfirmed reviews. When a window fills, the cursor pauses and the receipt clock keeps running. Set `OUTBOX_GROUP` to at least two for this drill. Each watcher starts at two attempts per second and can reach twelve.

The test runs the sender in process and the gateway separately over mutual TLS. For every fiftieth ID the sender discards the first success it sees. A restart can hide the original HTTP 201, so that first success can be HTTP 200. The audit requires all 22 discards, another attempt and an HTTP 200 for each replay. It verifies every receipt against the original bytes and checks the [backlog](results.md#lost-replies) against the window limit.

### SQLite storage

Repeat the paired drills with `LOAD_JOURNAL=persist`. Leave `LAB_STORAGE` unset for the baseline. For the second run, set `LAB_STORAGE_ROOT` to an absolute, owner-only directory on another filesystem and choose what to place there.

| `LAB_STORAGE` | Files on the second filesystem |
| --- | --- |
| `writer` | Receiver state, including the index, journal and registers |
| `senders` | Sender queues, for profiles with an outbox |
| `all` | Receiver state and sender queues together |

Each test creates fresh directories. The input file stays on the original filesystem. For simultaneous runs of `faults` and `durable-faults`, give each process the same `LOAD_START_AT` in RFC 3339 format. Choose a time within the next five minutes and allow for setup. A process that misses the start fails the test. Compare [receipt times](results.md#sqlite-storage) on the storage you intend to deploy.

## Recovery during sustained arrivals

Use the [checkpoint drill](../checkpoint_load_test.go) to test whether the sender can catch up as new reviews arrive. It runs the compiled `init`, `ingest`, `checkpoint`, `drain` and `serve` commands. The receiver checks synthetic inventory over mutual TLS on loopback.

```sh
LOAD_JOURNAL=persist LOAD_COMMIT_GROUPS=1 LOAD_COMMIT_WAIT=5ms \
  LOAD_ADMISSION=1s LOAD_WARM=1 LOAD_TIMINGS=1 OUTBOX_RATE=48 \
  make gateway-load PROFILE=checkpoint PYTHON=python3.12
```

For PostgreSQL, follow the [database setup](../../docs/verification.md#run-the-full-database-suite) first. Use `PROFILE=checkpoint` for the same sender outage or `checkpoint-cutover` to include a partition and promotion.

```sh
LOAD_PYTHON="$PWD/.venv/bin/python" LOAD_JOURNAL=replicated \
  LOAD_STORAGE_WAIT=9s LOAD_COMMIT_GROUPS=1 LOAD_COMMIT_WAIT=5ms \
  LOAD_ADMISSION=100ms LOAD_WARM=1 LOAD_TIMINGS=1 OUTBOX_RATE=48 \
  make gateway-load PROFILE=checkpoint-cutover PYTHON=python3.12
```

To test [checkpoints written with receipts](../README.md#resume-a-retained-source), add `LOAD_RECEIPT_CHECKPOINT=1` to either command. Keep the same rate and poll interval for the comparison.

By default, `checkpoint-cutover` severs the client and replication connections together. To exercise a [planned handoff](../recovery.md#how-the-local-fence-works) instead, run that profile separately with `LAB_WAL_HANDOFF=1`. The writer must still have a working replication connection. Check `planned_handoff` and the `handoff` event before comparing the two runs.

For an abrupt partition with a recoverable replication link, set `LAB_WAL_REJOIN=1` on `checkpoint-cutover` alone. After six seconds of isolation, the lab checks for a replay gap before fencing. A positive gap triggers a [replication-only reconnect](../recovery.md#how-the-local-fence-works). Clients stay disconnected. Under `partition_checks`, look for `rejoin_checks=1`, the initial gap in `rejoin_bytes` and `wal_rejoined=1` if the lab restored the link. Leave the option off to test a permanent partition.

For a coordinated stop, add `LAB_DRAIN_HANDOFF=1` to the planned run. The driver signals every [watcher](../README.md#queue-a-review-for-durable-delivery) at second 104, waits for each to finish its current attempt and then disconnects the writer. It keeps the writer isolated for at least six seconds before fencing. Watchers restart after promotion and both gateway restarts. Check `drained_watches` and the `drain` event. Arrivals continue throughout.

The driver syncs 16 private [source files](../README.md#resume-a-retained-source) before timing begins. Set `OUTBOX_RATE` from 16 to 160 reviews per second across all sources. Each producer waits up to 45 seconds for space. Use these settings to compare the amount of work each sender takes on with the rate at which the receiver can confirm it.

| Setting | Default | Range per source |
| --- | --- | --- |
| `OUTBOX_WAIT` | 500 ms | `1ms` to `1s` to collect a group before enqueue |
| `LOAD_INGEST_WINDOW` | 4 | 1 to 8 pending reviews, up to `LOAD_MAX_AHEAD` when set |
| `LOAD_SENDER_RATE` | 40 | 1 to 40 HTTP attempts per second |
| `LOAD_FLUSH_AFTER` | 250 ms | `1ms` to `1s` for the [age of the oldest unsaved reply](../README.md#commit-a-group) before another send |

With two gateways, `LOAD_ROUTE_POLICY=split` gives each half of the senders a different first choice. Set `LOAD_ROUTE_POLICY=shared` to give all senders the same first choice. Both modes use the same addresses and retry rules. Compare all response codes and attempts without a reply. A busy first choice can return HTTP 429 even when the other gateway has room.

Set `LOAD_MAX_AHEAD=12` to pause each source 12 lines beyond the last consecutive receipt the observer verified. The driver also sets [`ingest -max-ahead`](../README.md#resume-a-retained-source) to the same limit. Choose 4 to 4096 lines per source or leave the variable unset. A 45-second wait for checkpoint progress counts as a capacity timeout.

The driver discards producer output, kills eight producers and verifies that each has a partial checkpoint. It reopens their files from the beginning. Overdue lines are available immediately and the original arrival clock keeps running.

| Profile | Arrivals | Interruption |
| --- | ---: | --- |
| `checkpoint-smoke` | 8 s | Consumers stop at 2 s and restart at 4 s. Producers stop at 3 s. |
| `checkpoint` | 150 s | Consumers stop at 30 s and restart at 45 s. Producers stop at 36 s. |
| `checkpoint-cutover` | 300 s | Producers stop at 84 s during the [cutover drill](#read-the-timing-report). The last gateway restarts at 220 s. |

The driver schedules each producer restart one second after the interruption. A capacity timeout allows one replay and still fails the test. After arrivals end, the driver allows another 120 seconds for all sources to finish. The audit checks the source digests, line positions and receipts against the original inputs and the receiver. Replicated runs also compare the database tables.

### Separate storage

For a checkpoint run, set these variables in the shell before running one of the commands above. Use existing private directories on distinct filesystems. The driver creates and removes a temporary directory inside each one.

```sh
export LAB_STORAGE=isolated
export LAB_SOURCE_ROOT=/mnt/input/reviews
export LAB_SENDER_ROOT=/mnt/queues/journals
export LAB_STORAGE_ROOT=/mnt/writer/data
```

Omit `LAB_SOURCE_ROOT` to keep the input files on the default temporary filesystem. For replicated PostgreSQL also set `LAB_STANDBY_ROOT` and `LAB_CASCADE_ROOT` to two more private directories on separate filesystems. The driver checks every pair before taking measurements. It binds each queue to its source directory. The SQLite gateway checks both the input and sender directories before each dispatch.

To test PostgreSQL on two drives, run the replicated command above with the default layout. Then repeat with only the [write-ahead logs](https://www.postgresql.org/docs/18/wal-internals.html) on the second drive.

```sh
export LAB_WAL_ROOT=/mnt/second-drive/wal
```

Use an absolute, owner-only directory on a filesystem separate from every database node’s data files. The lab creates a temporary directory for each node’s log under that parent. Check `separate_wal` in the report and compare [log sync times, file extension waits and confirmation latency](results.md#postgresql-log-placement-and-handoff).

When running SQLite alongside other writers, list their private data directories in the SQLite process environment. Include any standby that could take over.

```sh
export LAB_WRITER_EXCLUDES=/mnt/primary/data:/mnt/standby/data:/mnt/cascade/data
```

The SQLite drill refuses to start if its receiver shares a filesystem with a listed directory. It checks the directories again on restart and before dispatch. `excluded_writer_roots` reports how many directories you supplied.

Use disk-backed mounts and confirm the physical layout independently. A device number can distinguish two mounted disk images that compete for the same drive. Keep the sender journals on storage with predictable sync times.

### Reading the checkpoint report

The `CHECKPOINT` line measures time from scheduled arrival. `receipt_p99_ms` ends when the sender validates the HTTP reply. The observer runs [`outbox checkpoint -advance`](../README.md#resume-a-retained-source) about once a second per queue. It follows full pages immediately and checks the final result against a separate full scan. Its enqueue and confirmation times include polling, command startup, verification and sync. A later receipt waits for any earlier gap in that file. Each backlog gives the peak at one-second samples, the number still outstanding at the end of arrivals and the extra time to finish.

To follow the [receipt stream](../README.md#receipt-stream), set `LOAD_CHECKPOINT_STREAM=1` and `LOAD_RECEIPT_CHECKPOINT=1`. The observer reads complete checkpoint lines from each watcher in place of the periodic command. A restart can repeat a position. The final full audit still runs in a separate process.

A streamed checkpoint can first reveal an enqueue after its receipt arrives. Compare `receipt_p99_ms` across modes to isolate the time to a validated HTTP reply. Use `observed_confirmation_p99_ms` to include the time until the producer can act on a consecutive prefix.

With `LOAD_TIMINGS=1`, `slowest_confirmations` tracks the 1% of reviews that took longest to confirm. The means cover the wait until the producer records its enqueue timestamp, the journal write and queue delay including retries, the last HTTP attempt and the wait for the observer. The producer timestamps each entry to the millisecond before syncing it.

Use `arrivals_5s` to find when the slowest reviews were due. Each five-second group reports its own `confirmation_p99_ms`, the count over five seconds and the number in the slowest 1% of the entire run. The last group includes only reviews due in that interval, even if recovery takes longer. A review due before a replay pause can spend part of its wait inside the pause.

The report splits the first interval into time before the driver attempts to feed the line (`before_pipe_mean_ms`), time writing it to the producer pipe (`pipe_write_mean_ms`) and time from that write to the journal timestamp (`after_pipe_mean_ms`). Two measurements explain the time before the pipe. `late_at_source_mean_ms` measures how late the driver was when it reached the line. `credit_wait_mean_ms` measures how long that line then waited for checkpoint progress. Both are already part of `before_pipe_mean_ms`, which also includes reading the line. Replay preserves the first successful handoff. If the producer timestamps a line before the driver sees the write return, the report caps the intervals at the journal timestamp and increments `pipe_overlaps`.

With an eight-line limit, line nine needs a verified checkpoint through line one. If that checkpoint arrives four seconds after line nine falls due, the window blocks it for four seconds, even if the driver reaches it five seconds late. `window_blocked_mean_ms` measures this overlap across the same slowest reviews. Subtract it from `before_pipe_mean_ms` to see how long the driver took to begin writing once the line was eligible.

The driver uses a monotonic clock for arrivals and observations. It reads the wall clock just before each successful write to align the producer's journal and reply times with that schedule. `early_journal_stamps` counts journal timestamps that would appear at least a millisecond early against the initial wall clock. If the times still disagree at handoff, the drill checks receipts and replicas, then fails without reporting latency.

`lines_advanced_by_sender` counts lines the consumer verified between polls. `checkpoint_poll_writes` counts polls that committed a new position. An idle poll still syncs the journal. Neither count measures physical writes.

With `LOAD_MAX_AHEAD`, compare `source_window.peak` (the largest lead for one source) with `limit`. The report sums `waits` across sources and gives the longest individual wait in `longest_wait_ms`. Check `enqueue_backlog` too. Reviews waiting in the input files still count toward [confirmation latency](results.md#competing-writers-and-source-limits).

To make the driver wait for space before handing off a line, set `LOAD_MAX_AHEAD` equal to `LOAD_INGEST_WINDOW`. With both at eight, the driver waits for the receipt for line one before it offers line nine. A timing sample that reports a capacity refusal with matching limits fails the trial. Check the number of lines still waiting at the source before judging the effect on delivery.

Use `source_5s` with `LOAD_TIMINGS=1` to locate a growing queue. Each interval counts arrivals due, lines offered to the producer, verified replies and confirmations observed at the checkpoint. The first interval starts at second zero. A completion at exactly five seconds falls in the next interval. The report continues through the final drain.

| At the end of the interval | Reviews still waiting |
| --- | --- |
| `unreached` | The driver is still working through earlier lines. |
| `waiting_for_credit` | The driver has reached the line and needs a checkpoint to free space. |
| `reading` | The line fits, but the driver has yet to start writing it to the pipe. |
| `awaiting_reply` | The driver started the handoff and the sender has yet to verify a reply. |
| `awaiting_checkpoint` | The sender verified the reply and the observer still needs a consecutive receipt through this line. |

The five counts sum to all arrivals due so far minus all observed confirmations. Compare `oldest_source_ms`, the age of the oldest line still before the pipe, with the queue depth. A full window can leave many lines upstream while only one line per source waits directly for space.

When `awaiting_reply` grows, compare `producer_5s` with `sender_timings`. With `LOAD_TIMINGS=1`, the driver sums producer times across sources in five-second intervals. Each group falls in the interval when its journal operation finished.

| Producer field | What it measures |
| --- | --- |
| `groups`, `rows` | Completed groups and the rows they covered, including replays. |
| `refusals`, `prior_us` | Earlier attempts that found no room and the microseconds those attempts and their backoff took. |
| `access_us` | Microseconds spent preparing the successful attempt, acquiring the lock, opening the journal and checking its identity. |
| `commit_us` | Microseconds from the end of the transaction callback through commit, close and unlock. |

Divide each duration by `groups` for the mean per group. The timings exclude the wait to collect a batch. A killed producer can lose its last sample. `producer_rows_without_timing` counts rows missing from those samples. The driver allows one unreported group per interrupted process. A capacity timeout can discard the entire process trace and always fails the trial. Check delivery against the receipts and the retained files.

Each backlog includes `floor_p99_ms`, the [lower bound](../tail_test.go) on its p99 given the peak number waiting and the arrival rate. If the enqueue floor alone exceeds the confirmation target, the run has already missed it. Later retries can recover receipts but cannot erase that wait.

If `before_journal_mean_ms` dominates and `enqueue_backlog` keeps growing, check the [retained inputs and storage placement](results.md#checkpoint-writes-and-cutover-recovery). Keep the original arrival clock running. Move competing writers off the device or reduce concurrent producers, then repeat at the same arrival rate before increasing queue capacity.

The driver fails the trial if a gateway exits during startup or takes more than five seconds to listen. It waits up to 18 seconds per start to finish the receipt audit. If the read-only preflight times out or reports a connection failure, database startup, statement cancellation or lock timeout, the driver can launch one fresh process. The original failure still counts. Scheduled arrivals continue throughout.

For the long runs, each sample must cover every review older than five seconds for 15 consecutive seconds after service returns. The final 15 samples must also pass. `caught_up_s` gives the end of the first qualifying interval, or zero on failure. The short smoke test checks correctness only.

If `caught_up_s` is zero, check `first_window_s` for an earlier qualifying interval and `last_late_s` for the last missed sample after service returned. Zero means no such interval or miss. A review due before the final 15 seconds can still block [recovery](results.md#source-checkpoints) even when the final arrival cohort has a low p99.

### After a drain timeout

The drill fails if the queues still need work 120 seconds after arrivals end. It also fails if a producer times out waiting for capacity. If the producer times out again after service returns, the driver starts the shutdown audit early. In either case it stops the clients and gateways, then checks the original files, sender journals and receiver records. The `INTERRUPTED` report describes the state **after shutdown**. A write can finish between the last poll and shutdown.

Compare `before.observed_confirmations` from the last polls with `before.acknowledged`, which includes every saved receipt that matched the receiver. The rows below account for the whole input.

| Field in `before` | Evidence at shutdown |
| --- | --- |
| `acknowledged` | The journal and receiver agree on the receipt, even if an earlier gap hid it from the poll. |
| `uncertain_commit` | The receiver stored the review. The sender has no saved receipt. |
| `uncommitted` | The sender queued the review. The receiver has no matching row. |
| `source_only` | The review remains in the input file alone. |

The drill checks each queued ID and payload digest against the original file before replaying it from the first byte. After allowing up to 240 seconds for delivery, the drill checks the journals, receiver and any replica again. A `RECOVERED` line records a successful audit. The original timeout still fails the test.

## Producer restarts

Run the [producer drill](../producer_load_test.go) with the receiver settings you intend to use. Each invocation creates its own empty store.

```sh
LOAD_JOURNAL=delete LOAD_TIMINGS=1 make gateway-load PROFILE=producers PYTHON=python3.12
LOAD_JOURNAL=wal LOAD_ADMISSION=100ms LOAD_TIMINGS=1 make gateway-load PROFILE=producers PYTHON=python3.12
```

Sixteen producers each submit 64 reviews through a four-entry window. The test kills eight producers after their first four entries reach disk. Their replacements repeat the original input without using any earlier acknowledgments. Consumers start once every producer has filled its window. Each queue has 16 slots.

Each batch can wait 45 seconds for space. The test allows 90 seconds from queue creation through receipt checks, including restarts. An unexpected producer exit, a missing acknowledgment or a late drain fails the run. After all queues have started, a timeout or exit 75 triggers a separate recovery check. The harness restarts the gateway, reopens the same queues and repeats the full input. The original failure stands. Each completed pass compares every receipt with the receiver’s records. With `LOAD_TIMINGS=1`, the report groups refusals by cause and five-second interval.

## Receiver commits

Run the [producer restart drill](#producer-restarts) with the same journal and admission wait in each run. Set `LOAD_COMMIT_GROUPS=0` for individual transactions and `1` for [shared commits](../README.md#commit-waiting-reviews-together).

```sh
for groups in 0 1; do
  LOAD_COMMIT_GROUPS="$groups" LOAD_WARM=1 LOAD_TIMINGS=1 \
    LOAD_JOURNAL=wal LOAD_ADMISSION=100ms \
    make gateway-load PROFILE=producers PYTHON=python3.12
done
```

With grouped writes, use `LOAD_COMMIT_LIMIT=4` to cap each transaction at four reviews. The default is eight. Compare `created_per_commit` with `commit_limit` and `queue_deferrals` in the timing report. Retries can share a group without creating a new receipt.

To isolate the cost of the rollback journal, hold both waits constant and change only the journal setting. Each run starts with a fresh index. Use the same settings with `PROFILE=durable-faults` to measure receipt latency through a restart and a blocked writer.

```sh
for journal in delete persist wal; do
  LOAD_JOURNAL="$journal" LOAD_COMMIT_GROUPS=1 LOAD_WARM=1 \
    LOAD_COMMIT_WAIT=5ms LOAD_ADMISSION=1s LOAD_TIMINGS=1 \
    OUTBOX_GROUP=4 OUTBOX_WAIT=50ms OUTBOX_LIMIT=16 \
    make gateway-load PROFILE=producers PYTHON=python3.12
done
```

`delete` uses SQLite’s default rollback journal. `persist` selects [journal reuse](../README.md#configure-the-writer) on every gateway start. It requires grouped writes. Compare the [shared disk results](results.md#producer-restarts) with repeats on your filesystem.

With `LOAD_TIMINGS=1`, the producer log reports handler responses even when the deadline expires. The grouped receiver logs the number of new, verified receipts per commit. A retry that finds an existing receipt adds nothing to this count. The replicated drill reports the same distribution per gateway in `created_per_commit`. A crash can interrupt logging. Use the final receipt audit to check completeness.

## Isolate a running writer

First follow the [database setup](../../docs/verification.md#run-the-full-database-suite). The interpreter passed to the harness must have this checkout installed with its PostgreSQL extra. Use a disposable machine with adequate free disk space.

```sh
export LOAD_PYTHON="$PWD/.venv/bin/python"
export GOMAXPROCS=4 OUTBOX_GROUP=8 OUTBOX_WAIT=500ms OUTBOX_RATE=48
export LOAD_WARM=4 LOAD_ADMISSION=100ms LOAD_TIMINGS=1
export LOAD_JOURNAL=replicated
make gateway-load PROFILE=outage PYTHON=python3.12
make gateway-load PROFILE=outage-cutover PYTHON=python3.12
```

Both drills schedule 48 reviews per second for 45 seconds through two gateways. At 10 seconds the test isolates the running primary. At 16 seconds it requests a fence and checks every receipt the senders have confirmed against the designated standby. The `outage` drill waits until second 22 to request promotion. The `outage-cutover` drill requests it as soon as those checks pass. Both restart the gateways in sequence. In a deployment, the [operator](../recovery.md#replace-a-failed-primary) must verify the fence and the candidate before allowing writes.

For `checkpoint-cutover`, the driver checks that every receipt on the fenced candidate appears in the final sender journals. The `resolved_503` report counts saved 503 replies (`attempts`) and the distinct deliveries they affected (`deliveries`). The final successful replies split those deliveries into `created` and `replayed`. Of the same deliveries, `on_candidate` counts receipts already present at the fence. A later 200 alone cannot establish when a receipt first existed.

Read `confirmed_before_promotion` alongside `rows_before_promotion`. An interrupted reply can leave the standby with more rows than the senders have confirmed. A missing confirmed receipt fails the drill before replay can conceal the loss. At the end, the test compares the replicated tables and checks every sender queue.

## Read the timing report

The receipt clock starts at scheduled arrival and stops when the sender validates the reply. It includes queuing, interrupted attempts and retry delays. The `OUTBOX` line counts attempts separately from the final outcomes of reviews.

| Field | Interpretation |
| --- | --- |
| `receipt_p99_ms` | Time to a verified reply at the 99th percentile across all scheduled reviews. |
| `flow_5s` | Reviews due, dispatched to producers, durably queued and confirmed per interval. The report continues through the drain. |
| `backlog.floor_p99_ms` | Lowest possible p99 given the sampled peak of outstanding reviews and the spacing between arrivals. |
| `writer_5s` | Samples of active PostgreSQL sessions. Look for file growth (`extend`), relation reads and writes (`relation_io`), log writes and syncs (`wal_io`), locks and synchronous replication waits. |
| `primary_setup_ms` | Time to prepare a fresh primary data directory before server startup, including any [staging](../../docs/verification.md#primary-setup-under-disk-contention). |
| `link_timeouts` | Connection timeouts during replication link and replay polling. |
| `outage.floor_p99_ms` | Lower bound for that percentile. Count only the wait until promotion starts for reviews due during isolation. Assign zero to every other review. |
| `outage.slowest` | Mean time in each phase for the same slowest 1% of reviews, including any that started before isolation. |
| `outage.p99_ms` | Time from the start of promotion to a verified reply for reviews due during isolation, at the 99th percentile for that subset. |
| `sender_timings.post.outcomes` | Completed sender attempts, including 503s, 429s and attempts with no HTTP status. An interrupted process can lose its last timing sample. |
| `sender_timings.post.after_503` | Attempts whose previous saved status for that ID was 503. A 201 counts as `created`, a 200 as `replayed`. Other outcomes retain their usual labels. An interrupted attempt may leave the previous status unchanged. |
| `sender_timings.post.outcomes_5s` | Sender attempts by completion time, including the drain. The keys give the start of each five-second interval in seconds. |
| `lock_timeouts` | PostgreSQL lock timeouts by gateway and lock strength, including waits that ended in a successful retry. |
| `lock_waits_5s` | The `waits` total counts timeouts. One delivery per group reports those waits. Its outcome adds one to `receipts` (200 or 201), `unavailable` (503) or `other` in the interval when the log arrived. |
| `refusals_5s` | Reasons the gateways logged a 429 or 503 in each interval. A disconnected sender can miss the response. The windows cannot pair individual attempts. |
| `queue_deferrals` | Requests the gateway pulled from the commit queue because an earlier group reported a storage failure. The worker never saw these requests on that pass. |
| `standby_deferrals` | Requests that returned to the storage check after a read-only standby lookup failed. These can still succeed. |
| `diagnostics` and `probe_checks` | Gateway failure causes and internal transaction retries by gateway, followed by separate totals for read-only checks. |

Use `outage.slowest` to locate a delay. Subtracting two percentiles can mix different reviews. Check [which receipts survived promotion](results.md#failover) before comparing latency.

To measure queue growth without injecting faults, run `make gateway-load PROFILE=paired PYTHON=python3.12` for a two-minute schedule. For a longer exercise, run `make gateway-load PROFILE=cutover PYTHON=python3.12` with the same environment. Over five minutes the test also interrupts WAL traffic and replication feedback separately, kills senders and gateways, pauses replay and rotates a certificate.

## Backlog and admission

Keep the replicated settings above. The `pressure` drill schedules 48 reviews per second and limits each of 16 senders to one attempt per second for 30 seconds. It then restarts the consumers at 40 attempts per second each and continues scheduling arrivals for 30 seconds. The longer drill extends the initial slowdown to two minutes. Both wait for every receipt and check the replica.

```sh
OUTBOX_LIMIT=256 make gateway-load PROFILE=pressure PYTHON=python3.12
OUTBOX_LIMIT=16 make gateway-load PROFILE=pressure PYTHON=python3.12
LOAD_ADAPTIVE=1 make gateway-load PROFILE=pressure PYTHON=python3.12
make gateway-load PROFILE=pressure-long PYTHON=python3.12
```

The harness retains uncommitted rows and retries for up to two minutes per batch. The command-line producer allows at most one minute. The arrival clock keeps running even when a blocked producer delays dispatch to other senders. Compare `receipt_p99_ms` with `scheduled_to_durable_p99_ms` and `backlog.after_enqueue_p99_ms`. Each percentile ranks its own samples.

The harness samples the backlog once per second during scheduled arrivals. It reports separate peaks for reviews still upstream, accepted reviews awaiting replies and all outstanding reviews. The peaks can occur at different times. Each enqueue checks the limit, including held reviews. In `backlog`, `deferred_reviews` counts the rows still waiting at the first capacity refusal in each batch. `full_attempts` counts every refusal.

Find the first interval in `flow_5s` where confirmations fall behind arrivals. At each boundary, `outstanding` counts reviews without a verified reply. Look at `at_source` for the number still waiting for dispatch and `oldest_source_ms` for the longest such wait. Dispatch hands work to the producer. The source must retain it until durable enqueue succeeds.

Compare that interval with `writer_5s` and `sender_timings`. Several sessions can be waiting at one sample. Use `cohorts_5s` to see how long reviews due in that interval took to finish.

For a [storage comparison](results.md#database-and-sender-storage), point `LAB_STORAGE_ROOT` at an absolute, owner-only directory on a second filesystem. Leave `LAB_STORAGE` unset for shared storage. The lab creates fresh directories on each run and keeps each node on its original filesystem after promotion.

| `LAB_STORAGE` | Files on the second filesystem |
| --- | --- |
| `bootstrap` | Temporary files for primary setup |
| `writer` | Original primary |
| `candidate` | First synchronous standby |
| `pair` | Original primary and first synchronous standby |
| `followers` | Both standbys |
| `database` | All three database nodes |
| `senders` | Sender journals |
| `all` | All three database nodes and sender journals |

To separate the two nodes on the synchronous commit path, give each one a private directory on its own filesystem. The cascading standby stays on the default filesystem. Set `LAB_STORAGE=split` to keep sender journals there too. Use `split-all` to put them on a fourth filesystem. Keep the [replication settings](#isolate-a-running-writer) and set the three paths before running this example.

```sh
LAB_STORAGE=split-all LAB_STORAGE_ROOT="$primary" \
  LAB_STANDBY_ROOT="$standby" LAB_SENDER_ROOT="$journals" \
  LOAD_SPLIT_SOURCES=1 LOAD_SOURCE_WINDOW=4 LOAD_WARM=1 \
  LOAD_COMMIT_GROUPS=1 LOAD_COMMIT_WAIT=5ms LOAD_STORAGE_WAIT=9s \
  make gateway-load PROFILE=outage-cutover PYTHON=python3.12
```

Use absolute paths. The lab rejects repeated filesystem IDs. Separate filesystems can still share a physical disk, cache and failure domain.

With `LOAD_TIMINGS=1`, check `wal_sync_method` alongside the [storage results](results.md#disk-backed-volumes). The lab checks that all three nodes use the same method. To request write-through sync on a supporting system, set `LAB_WAL_SYNC=fsync_writethrough`. The run fails if PostgreSQL cannot apply it.

To compare full-page image compression, repeat the same workload with `LAB_WAL_COMPRESSION=off` (the default) and `LAB_WAL_COMPRESSION=pglz`. The lab verifies `wal_compression` on all three nodes. In `storage_5s`, compare `bytes`, `wal_records`, `full_page_images` and `wal_buffers_full` over the same intervals. Sum `sync_us` and divide by the total `syncs` to get the mean sync time in microseconds. A change in log volume alone cannot establish a latency improvement.

### Source isolation and delivery capacity

Keep the replicated settings above. These runs use the same original arrival clock and the same restart schedule. A window of four limits each producer to four unconfirmed reviews. The test calls the grouped journal directly and runs the compiled drainers against both gateways.

```sh
(
  export LOAD_SOURCE_WINDOW=4
  LOAD_SLOW_PEERS=1 make gateway-load PROFILE=pressure PYTHON=python3.12
  export LOAD_SPLIT_SOURCES=1
  LOAD_SLOW_PEERS=1 make gateway-load PROFILE=pressure PYTHON=python3.12
  make gateway-load PROFILE=pressure-long PYTHON=python3.12
  LOAD_SLOW_RATE=4 LOAD_START_RATE=1 make gateway-load PROFILE=pressure-long PYTHON=python3.12
  LOAD_SLOW_RATE=4 make gateway-load PROFILE=pressure-long PYTHON=python3.12
  LOAD_SLOW_RATE=8 LOAD_START_RATE=2 make gateway-load PROFILE=pressure-long PYTHON=python3.12
)
```

In the short runs a single sender can attempt one review per second. A shared reader must hand off each record before dispatching the next. Independent readers use separate cursors into the same synthetic input, so a full queue blocks only its own cursor. Compare `sources.other_p99_ms` with `sources.paced_p99_ms` for the constrained sender.

To test the same risk during failover, keep the window fixed and change only how the reader dispatches reviews. These drills keep the normal sender rates.

```sh
LOAD_SOURCE_WINDOW=4 make gateway-load PROFILE=outage-cutover PYTHON=python3.12
LOAD_SOURCE_WINDOW=4 LOAD_SPLIT_SOURCES=1 \
  make gateway-load PROFILE=outage-cutover PYTHON=python3.12
```

Retain a separate position for each source. A single blocking loop writing to multiple pipes can still stall every sender.

### Sustained overload

At one attempt per second, 16 senders can start at most 1,920 attempts before the restart at 120 seconds. By 41.50 seconds, 1,993 reviews have come due, including the first at time zero. Even if every attempt succeeds instantly, at least 73 reviews must wait 78.50 seconds or more. Only 72 of 7,200 observations can fall above p99. The [load report](../source_load_test.go) gives this lower bound in `sources.floor_p99_ms`.

A short queue can hide a much older backlog at the source. Compare the [per-stage measurements](results.md#shared-storage) with the age of the oldest unacknowledged source record. Use the same arrival schedule when comparing settings.
