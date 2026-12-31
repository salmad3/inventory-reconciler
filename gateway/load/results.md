# Delivery under contention

Keep a retained input file until the final audit verifies its digest and every receipt. With a window of four per sender, the combined outboxes held at most 64 pending reviews. In one [delayed rollback run](#delayed-commits), another 928 scheduled reviews waited at their sources. The receiver eventually confirmed all 1,120.

## Missing confirmations

In the [cutover that ended six confirmations short](#cutover-with-retained-inputs), only source 11 timed out. Its last poll showed 898 of 900 reviews queued and 894 consecutive receipts. The producer could have queued two more reviews after that poll. A single missing reply could also hide later receipts. The drill deleted its temporary journals before checking those six IDs against the receiver.

The [recovery test](../recovery_load_test.go) reproduces the same gap with known outcomes. Of six reviews outside the last poll, two already had saved receipts. The receiver had stored a third whose reply the test discarded. A fourth waited in the queue and two remained in the source file. Replaying the files recovered all 96 receipts in the test. The original six remain unverified.

In separate tests of the [shutdown audit](README.md#after-a-drain-timeout), a local test override stopped the eight-second smoke drill at 6.5 seconds. Both runs failed their deadlines and recovered all 384 receipts on replay. The PostgreSQL replica matched. An earlier PostgreSQL attempt timed out during setup, before any submissions.

| Receiver | Last poll | Saved receipts at shutdown | Stored without a saved reply | Queued only | Source only |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 270 | 292 | 5 | 1 | 86 |
| PostgreSQL | 266 | 290 | 3 | 3 | 88 |

## WAL and maintenance

On a shared disk, test moving index maintenance away from peak writes before changing PostgreSQL settings. In the first four trials, 575 of the 576 reviews in the slowest 1% on the sudden route were due between seconds 165 and 185. An indexing job started at second 150. Standby replay paused for six seconds at second 180.

Each trial repeated the [same workload](#sudden-isolation) with the competing writers using SQLite write-ahead logs. Each source allowed eight pending reviews and eight lines past its checkpoint. The collection wait stayed at 500 ms. PostgreSQL 18.7 used `fsync_writethrough`. The first four trials tested PostgreSQL compression in both orders. The last two moved the same indexing job to second 35, during arrivals and before the competing writers started. All six trials shared one SSD.

| PostgreSQL compression | Index start | Planned p99 | Sudden p99 | Mean log sync | 503s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Off | 150 s | 15.65 s | 15.76 s | 78.30 ms | 9 |
| PGLZ | 150 s | 15.38 s | 12.39 s | 71.36 ms | 5 |
| PGLZ | 150 s | 12.15 s | 10.68 s | 65.68 ms | 8 |
| Off | 150 s | 11.58 s | 12.11 s | 76.48 ms | 3 |
| Off | 35 s | 9.62 s | 8.88 s | 41.71 ms | 4 |
| Off | 35 s | 9.25 s | 9.20 s | 31.08 ms | 6 |

The table measures confirmation from scheduled arrival. Mean log sync covers seconds 150–180 on the sudden route. With compression off, moving the job earlier coincided with a drop in the pooled mean from 77.33 to 35.91 ms. Only 14 of the 288 slowest reviews then [fell due](README.md#reading-the-checkpoint-report) between seconds 165 and 185. The trials ran sequentially, so changes in host load could also affect the comparison.

Between seconds 115 and 220, the sudden route generated 121.23 MiB of WAL across the first two uncompressed trials and 117.39 MiB across the two compressed trials. No trial reported full WAL buffers in that interval. The [lab](README.md#separate-storage) leaves compression off by default.

All 35 HTTP 503s occurred on the sudden route in the interval containing the disconnect at second 104. Eleven came during lookup, four before writing and 20 during commit. Thirteen next attempts returned 429 and seven had no HTTP status. The [final journal audit](README.md#read-the-timing-report) found 29 new receipts and six existing ones. Six of the affected receipts were already on the standby before promotion.

All six trials caught up during arrivals and verified 259,200 receipts, including 172,800 replicated rows. The [deployment decision](../recovery.md#deployment-decision) still depends on independent storage, fencing and recovery tests.

## Sudden isolation

For a planned cutover, [drain the senders](README.md#recovery-during-sustained-arrivals) before disconnecting the writer. Across four trials the planned handoffs returned no 503s. All 24 on the sudden route fell in the five-second interval containing the cut at second 104. The [gateway log](../README.md#commit-waiting-reviews-together) placed seven at lookup, six before the write, ten at commit and one at receipt verification.

Keep the ID and bytes after a 503. Of the next attempts, ten created a receipt and five returned an existing receipt. Six returned 429 and three ended without an HTTP status. All four trials recovered during arrivals and verified 172,800 receipts, including 115,200 replicated rows.

Each PostgreSQL route received 48 scheduled reviews per second for five minutes. Each source could have eight pending reviews and advance eight lines beyond its last checkpoint. The collection wait stayed at 500 ms. The table shows confirmation p99 from scheduled arrival. Attempt counts combine both PostgreSQL routes.

| Competing SQLite jobs | Planned p99 | Sudden p99 | 503 | 429 | No status |
| --- | ---: | ---: | ---: | ---: | ---: |
| Persistent rollback journal | 16.82 s | 16.93 s | 5 | 23 | 311 |
| Repeat | 14.72 s | 11.25 s | 6 | 8 | 302 |
| Write-ahead log | 8.60 s | 8.21 s | 10 | 6 | 304 |
| Repeat | 10.26 s | 11.89 s | 3 | 23 | 311 |

Two SQLite receivers and four [competing writers](#source-backlog-during-failover) shared the same SSD with PostgreSQL. Only the competing writers changed journal mode. Each kept `synchronous=FULL` and `fullfsync=ON`. They began writing at second 115, after the disconnect. Mean PostgreSQL log sync time on the sudden route from seconds 115 to 180 was 43.28 and 42.98 ms with rollback journals, then 33.49 and 37.28 ms with write-ahead logs.

In the first two runs, [earlier checkpoints](README.md#reading-the-checkpoint-report) blocked the slowest 1% on the sudden route for an average of 11.13 and 6.01 s. Once eligible, the driver began writing within 0.05 ms on average. The final HTTP attempt averaged 471 and 547 ms. The receiver now [looks up a group](../../inventory_core/receiver.py) in one query. These trials cannot isolate its effect on p99 or establish performance on separate drives.

An earlier control failed during restart. Both PostgreSQL gateways timed out in preflight and one SQLite producer exhausted its second checkpoint wait. Those three runs ended without a final audit. The other SQLite receiver recovered 7,200 receipts after its deadline. The driver now allows one fresh process after a preflight timeout and [audits a second producer stall](README.md#after-a-drain-timeout) after service returns. Injecting that stall into separate SQLite and PostgreSQL smoke tests recovered all 384 receipts in each. Both tests still failed the deadline.

## Delivery locks and upstream limits

When several reviews return 503 together, compare `refusals_5s` with [`lock_waits_5s`](README.md#read-the-timing-report). A group can time out on the same lock several times. One delivery reports the waits for the group.

In a local PostgreSQL drill, one worker held the ordered delivery lock. Another worker paused for 500 ms within its 7.5 s retry budget before trying to write eight reviews. The first worker released the lock after the seventh timeout. The original receiver refused all eight because another 900 ms wait would exceed its budget. With a [shorter final wait](../README.md#commit-waiting-reviews-together), all eight returned 201. Replaying the batch returned the same receipts with status 200. Holding the lock through the deadline produced eight 503s and no writes. Replay after release stored all eight.

The [four workloads](#producer-waits-under-contention) shared one SSD. Each kept the 500 ms collection wait, 48 arrivals per second and eight pending reviews per source. The lead is the maximum number of lines the driver can offer beyond the last verified checkpoint. PostgreSQL p99 includes time waiting in the input file. Attempt counts combine both routes.

| Receiver | Lead | Planned p99 | Sudden p99 | 503 | 429 | No status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 12 | 30.95 s | 29.86 s | 8 | 64 | 300 |
| Shorter final wait | 12 | 17.66 s | 21.75 s | 7 | 4 | 307 |
| Repeat | 12 | 28.45 s | 34.11 s | 8 | 65 | 310 |
| Shorter final wait | 8 | 19.90 s | 15.46 s | 9 | 36 | 295 |
| Repeat | 8 | 16.32 s | 20.23 s | 5 | 27 | 298 |

Both original PostgreSQL receivers missed the [recovery target](README.md#reading-the-checkpoint-report). All four revised trials recovered during arrivals and verified 172,800 receipts and 115,200 replica rows in total. All 29 HTTP 503s in those trials coincided with broken database connections during sudden isolation.

At second 220 in the 34.11 s run, the driver had yet to reach 1,431 of 1,639 outstanding reviews on the sudden route. For the slowest 1%, it reached the line an average of 25.92 s late. The final HTTP attempt averaged 148 ms.

With [both limits set to eight](README.md#reading-the-checkpoint-report), the sudden-route drivers waited for checkpoint progress 1,305 and 1,409 times. Neither run recorded a journal capacity refusal. Nine deliveries accounted for 50 lock timeouts across both routes. All nine returned receipts. Storage speed also varied. Mean log sync time on the sudden route during seconds 115–180 ranged from 42.41 to 69.38 ms across the revised trials. The lower p99 with matching limits needs confirmation on independent devices.

A separate experiment added newly available rows to blocked batches. At a lead of 12, sudden-route p99 reached 31.62 s and 33.70 s. All four receivers missed recovery in the second trial. At a lead of eight the planned route missed recovery. The producer still keeps each collected batch separate.

## Producer waits under contention

If a full queue keeps the producer waiting, compare `OUTBOX_WAIT=750ms` with the [500 ms setting](#checkpoint-delivery-under-load). At three reviews per second per source, a third review can join the batch after 667 ms. On the sudden route the producers recorded 4,706 and 4,631 completed groups, compared with 5,884 at 500 ms. Each run covered 14,400 reviews on that route.

The [four workloads](#backpressure-during-restarts) shared one SSD and used the same collection wait within each run. The code, arrival rate, queue limits and [competing write schedule](#source-backlog-during-failover) stayed the same. PostgreSQL p99 includes all time between scheduled arrival and observed confirmation. The last two columns count attempts across both routes.

| Collection wait | Planned | Sudden | Planned 503 | Sudden 503 | HTTP 429 | No status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 750 ms, first run | 10.23 s | 12.40 s | 0 | 7 | 20 | 296 |
| 750 ms, second run | 18.47 s | 15.10 s | 0 | 2 | 52 | 301 |
| 500 ms | 23.21 s | 30.99 s | 8 | 5 | 56 | 305 |

For reviews due in the last 15 seconds, sudden-route p99 was lowest at 500 ms. It measured 0.84 s against 1.60 s and 1.56 s at 750 ms. Storage performance also varied. Mean log sync time on that route during seconds 115–180 was 48.25 ms at 500 ms, compared with 38.16 ms and 34.40 ms at 750 ms. The trials cannot isolate the effect of the collection wait.

In the 500 ms run the driver reached the slowest 1% of sudden-route reviews an average of 20.62 s late. At second 220 it had yet to reach 1,288 of the 1,496 outstanding reviews. A run before the [retry fixes](../retry_test.go) recorded 26.99 s on this route. A separate experiment that read the next batch while saving receipts reached 31.13 s and both SQLite controls missed recovery during arrivals. The sender still reads the next batch separately.

Use [producer timings](README.md#reading-the-checkpoint-report) to check short stalls. During seconds 165–170 of the second 750 ms run, 240 reviews came due on the planned route and the driver observed 25 confirmations. The seven producer groups that finished then averaged 5.23 s on earlier refusals and backoff. At second 185 the backlog reached 901 reviews.

All 14 sudden-route 503s coincided with broken database connections during isolation. The eight on the planned route came from delivery lock timeouts during the replication cut at second 50. The next attempts after a saved 503 returned 14 new receipts, four existing receipts and three 429s. One attempt had no HTTP status.

Every receiver met the [recovery target](README.md#reading-the-checkpoint-report). The three runs verified 129,600 receipts and 86,400 PostgreSQL replica rows. All scheduled gateway restarts passed. One journal timestamp appeared early against the initial wall clock and passed the check against the actual handoff.

## Backpressure during restarts

Check the [source backlog](README.md#reading-the-checkpoint-report) before raising the sender limit. At second 220 of the first repeat below, the sudden route had 1,212 outstanding reviews. The driver had yet to reach 1,004 lines. Another 16 waited for checkpoint space, 165 for a reply and 27 for a checkpoint. All 16 sources had reached their 12-line limit.

For the slowest 1% on that route, the driver reached each line an average of 20.15 s late. Each line then waited 0.62 s for space. The final HTTP attempt averaged 148 ms. One blocked line can delay every later line in the file.

The [sender](../drain.go) checks the next eight lines beyond the checkpoint first. The load driver assigns message IDs in order. [Separate tests](../retry_test.go) shuffle IDs and restart the sender with a pending retry.

The [four workloads](#source-backlog-during-failover) shared one SSD at 48 scheduled reviews per second per receiver. PostgreSQL used the [streamed settings](#checkpoint-delivery-under-load) with transaction logs on native APFS. Both SQLite controls used the same sender limits, streamed checkpoints and write-ahead logging. Times measure PostgreSQL p99 from scheduled arrival to observed confirmation. The last two columns count attempts across both routes.

| Trial | Planned | Sudden | Planned 503 | Sudden 503 | HTTP 429 | No status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Before the standby changes | 35.13 s | 37.32 s | 0 | 4 | 46 | 308 |
| Check again after commit | 18.65 s | 24.73 s | 0 | 8 | 46 | 300 |
| With startup retry | 20.46 s | 21.94 s | 6 | 5 | 29 | 300 |
| Both standby checks, first repeat | 21.07 s | 26.08 s | 0 | 4 | 6 | 302 |
| Both standby checks, second repeat | 19.36 s | 21.86 s | 0 | 12 | 45 | 304 |

Both repeats met the [recovery target](README.md#reading-the-checkpoint-report). Each verified 43,200 receipts and both replicas. All 16 HTTP 503s in the repeats came from database connections that broke during sudden isolation. The next attempts returned nine new receipts, five existing receipts and two HTTP 429s. Keep the original ID and bytes until the sender saves a receipt.

The sudden route confirmed 40.23 and 46.63 reviews per second during seconds 115–180, below the arrival rate of 48. During seconds 220–260, after competing writes stopped, it confirmed 77.70 and 74.35 per second. The competing writers completed 2,376 and 2,533 transactions. These trials cannot establish a consistent improvement over the [earlier 26.15 s run](#checkpoint-delivery-under-load).

The six 503s on the planned route occurred during a pause in standby replay. An earlier trial with SQLite rollback journals also recorded eight 503s during a pause. [PostgreSQL tests](../../tests/test_replication.py) reproduced failures on either side of a commit. Before writing, the receiver can wait after rollback releases the lock. After commit, it [reads both copies of the receipt again](../README.md#commit-waiting-reviews-together) on the original connections.

Three earlier trials ended before either PostgreSQL audit could finish. In each trial both gateways due to restart at second 216 failed to start. The last pair failed preflight. Those logs cannot identify the cause. A separate [PostgreSQL test](../../tests/test_replication.py) stalls two primary connections in a row. The read-only check now succeeds on its third attempt. A change to the configured pair still stops the retry.

In a separate trial, PostgreSQL wrote its logs to dedicated disk images on the same SSD. Mean log sync time on the sudden route reached 182.59 ms during seconds 115–180. Planned and sudden p99 reached 92.83 s and 91.97 s. Both receivers missed the recovery target and verified all receipts after arrivals stopped.

## Checkpoint delivery under load

If senders fall behind during a partition, try the [receipt stream](../README.md#receipt-stream) with the usual split between gateways. In the [earlier 40.80 s run](#source-backlog-during-failover), the driver reached the slowest 1% of reviews an average of 33.06 s late. With streaming, the driver can offer the next line as soon as it sees a durable checkpoint.

Each trial repeated the [competing writes](#source-backlog-during-failover) at 48 reviews per second per receiver. Each PostgreSQL source allowed eight pending reviews, eight attempts per second and 12 lines beyond its checkpoint. Senders collected input for up to 500 ms and saved replies at a one-second threshold. The gateways allowed one second for admission and 25 ms to form groups of up to eight reviews. The last three rows each change one setting from the streamed run.

Times measure PostgreSQL p99 from scheduled arrival to observed confirmation. The 503 columns separate the planned handoff from the sudden partition. The other attempt counts cover both routes.

| Configuration | Planned | Sudden | Planned 503 | Sudden 503 | HTTP 429 | No status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Poll every second | 32.90 s | 37.79 s | 0 | 11 | 31 | 306 |
| Stream checkpoints | 23.71 s | 26.15 s | 0 | 13 | 45 | 306 |
| Prefer the same gateway | 23.91 s | 27.52 s | 0 | 16 | 234 | 310 |
| Limit commits to four reviews | 66.02 s | 67.70 s | 4 | 7 | 36 | 304 |
| Collect input for up to one second | 38.35 s | 31.54 s | 8 | 10 | 55 | 306 |

On the sudden route, p99 to a validated HTTP reply fell from 36.45 s with polling to 25.47 s with streaming. The peak backlog fell from 1,785 reviews to 1,186. The driver still reached the slowest 1% an average of 20.90 s late.

All workloads shared one physical SSD. The competing writers completed between 1,653 and 2,340 commits per trial. Mean PostgreSQL log sync time on the sudden route during seconds 115–180 ranged from 48.64 to 66.29 ms. One run per setting cannot separate the effect of streaming from changes in host load.

### Retries after a 503

With the original group size and split routing, the streamed run recorded seven lookup failures and six other database connection failures during the sudden partition. Of the [attempts following a saved 503](README.md#read-the-timing-report), 11 returned new receipts, one returned HTTP 429 and one ended without an HTTP status.

With the [four-review limit](../README.md#commit-waiting-reviews-together), the gateway deferred six queued requests on the sudden route. All seven retries after a 503 returned existing receipts. A smaller group limited exposure to each failed write, but the backlog peaked at 3,068 reviews. With the longer input wait, eight requests on the planned route exceeded the worker deadline. Their retries also returned existing receipts. Preserve the ID and bytes until the sender saves the receipt.

Each trial verified 43,200 receipts and both PostgreSQL replicas. Both PostgreSQL receivers missed the [recovery target](README.md#reading-the-checkpoint-report) with polling. All four receivers met it in each streamed trial, including the two SQLite controls that continued polling.

## Source backlog during failover

In the [133.80 s handoff](#postgresql-log-placement-and-handoff), the slowest 1% of reviews spent an average of 128.82 s waiting for the driver to start writing them to the producer. The last HTTP attempt averaged 344 ms. In the same trial, both PostgreSQL receivers still had over 5,500 reviews outstanding when arrivals stopped.

The [driver](README.md#reading-the-checkpoint-report) measures how far behind schedule it was when it reached each line and how long the line then waited for checkpoint progress. In the first handoff below, those waits averaged 14.45 s and 0.56 s for the slowest 1%. With larger batches and slower sends, they fell to 0.54 s and 0.16 s. The wait in the sender queue rose from 1.49 s to 7.13 s.

Each trial repeated the [four workloads](#competing-writers-and-source-limits) on one SSD. No source could advance more than 12 lines past its verified checkpoint. Both PostgreSQL receivers used a 25 ms commit wait. The [paced senders](README.md#recovery-during-sustained-arrivals) allowed eight pending reviews instead of four, capped attempts at eight per second instead of 40 and raised the [receipt save threshold](../README.md#commit-a-group) from 250 ms to one second. The table gives PostgreSQL confirmation p99 from scheduled arrival and attempt counts across both routes.

| Senders | Planned | Sudden | HTTP 503 | HTTP 429 | No status |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original | 19.86 s | 19.69 s | 13 | 19 | 304 |
| Paced | 10.15 s | 9.99 s | 20 | 3 | 306 |
| Original with competing writes | 42.21 s | 38.03 s | 7 | 31 | 301 |
| Paced with competing writes | 35.90 s | 40.80 s | 10 | 39 | 295 |

In the last two trials, four SQLite writers each tried to replace an 8 KiB row every 100 ms on the log filesystem from second 115 to 220. They completed 2,111 and 1,692 commits respectively. Mean log sync time on the sudden route rose from 52.85 to 59.94 ms during seconds 115–180. In the last sudden partition, the driver reached the slowest 1% of reviews an average of 33.06 s late. With pacing, p99 fell on the planned route and rose on the sudden route.

In the [earlier sudden partition](#postgresql-log-placement-and-handoff), five of the 15 HTTP 503s came from failed receipt lookups and ten from database connections that broke without a verified outcome. The [queue check](../commits.go) deferred three unsent requests in the first trial with competing writes and none in the second. Database connection failures during sudden isolation accounted for all 17 HTTP 503s across those two trials. A lost connection can leave the outcome uncertain. The sender retries with the original ID and bytes.

Each trial verified all 43,200 receipts and both PostgreSQL replicas. The first trial with competing writes missed the [recovery target](README.md#reading-the-checkpoint-report) on one SQLite receiver. It still had 278 reviews outstanding when arrivals stopped and took another 7.66 s to confirm them. All four receivers met the target in the final trial.

## PostgreSQL log placement and handoff

For a planned handoff, [let each sender finish its current request](../README.md#queue-a-review-for-durable-delivery) before disconnecting the writer. In both full trials with that stop, the planned route recorded no 503s, 429s or attempts without an HTTP status between seconds 100 and 115. In the same interval, the final sudden partition produced 15 HTTP 503s and three HTTP 429s. Another 22 attempts returned no status.

The [four workloads](#competing-writers-and-source-limits) shared one SSD. Each row keeps the preceding changes. Times measure p99 from scheduled arrival to observed confirmation. Counts cover both PostgreSQL runs over the full trial. An attempt without a status can still reach the database.

| Change | Planned | Sudden | HTTP 503 | HTTP 429 | No status |
| --- | ---: | ---: | ---: | ---: | ---: |
| Repeat the previous layout | 112.27 s | 97.66 s | 28 | 645 | 297 |
| Separate logs from data | 48.43 s | 52.02 s | 22 | 534 | 335 |
| Raise admission wait from 100 ms to 1 s | 133.80 s | 134.97 s | 55 | 89 | 280 |
| Stop senders before the planned handoff | 39.41 s | 39.93 s | 13 | 27 | 282 |
| Raise commit wait from 5 to 25 ms | 29.42 s | 28.40 s | 15 | 47 | 309 |

The [placement test](README.md#separate-storage) put the PostgreSQL write-ahead logs on APFS with the sender journals. The planned cluster used one journaled HFS+ image for data files. The sudden partition used one per node. During seconds 115–180, samples showing file extension waits on the planned writer fell from 547 to 17. Mean log sync time on the other writer fell from 113 to 46 ms, then rose to 113 ms in the next trial. Host load varied.

Only the final trial met the [recovery target](README.md#reading-the-checkpoint-report) on all four receivers. It verified all 43,200 receipts and both replicas. The SQLite p99s were 15.40 and 15.63 s. For the slowest 1% of PostgreSQL reviews, the largest delay came before the driver handed work to the producer. That wait averaged 23.97 s in the planned handoff and 22.50 s in the sudden partition.

The first trials with a 1 s admission wait and a 25 ms commit wait each blocked one promotion. Their disconnected standbys still had 712 and 32 bytes to replay, respectively. The table omits those pairs because the planned runs then faced less competition.

### Incomplete log records

A repeat blocked promotion with 72 bytes left to replay. The candidate held all 4,628 saved receipts. The gap stayed at 72 bytes through 285 samples with replay enabled and the link down.

In fresh clusters, cutting a single log record at each of those byte offsets reproduced all three stalls. With the link down, the lab refused all three promotions. In separate trials, [reconnecting only the standby](../recovery.md#how-the-local-fence-works) let both followers replay a new marker. Each gap reached zero before fencing and promotion. The [recovery test](../../tests/test_replication.py) also checks that the promoted writer returns the original receipt on retry. The original cutovers remain unverified.

## Competing writers and source limits

If one missing receipt holds up a file, [limit the producer](../README.md#resume-a-retained-source) to bound how many later lines it can queue. The time those lines spend in the file still counts toward confirmation. Every verified PostgreSQL cutover below missed the [recovery target](README.md#reading-the-checkpoint-report).

Each row repeats the [four concurrent drills](#recovery-under-competing-writes) at 48 reviews per second per receiver. The table gives confirmation p99 from scheduled arrival. The planned PostgreSQL handoff ran on APFS. The sudden partition used separate filesystems for each database node. All sender journals used APFS on the same SSD. A [SQLite indexing job](#local-checks) started at second 150.

| Change from previous run | Planned handoff | Sudden partition | SQLite, input on APFS | SQLite, separate input |
| --- | ---: | ---: | ---: | ---: |
| Control (`8cae2a3`) | 88.67 s | 68.78 s | 69.40 s | 15.53 s |
| Separate SQLite writers | 107.07 s | 89.06 s | 15.75 s | 15.29 s |
| Limit each source to 12 lines ahead | 125.67 s | 97.62 s | 15.95 s | 15.75 s |
| Raise SQLite commit wait from 5 to 25 ms | 110.99 s | 82.45 s | 15.72 s | 15.87 s |
| Move the indexing job to its own filesystem | 122.99 s | Unverified | 15.44 s | 15.40 s |
| Repeat after fixing the audit | 103.50 s | 77.91 s | 15.62 s | 15.58 s |

In the control, one SQLite writer shared APFS with the queues. The other shared the original primary’s filesystem in the partition drill. Each writer then moved to its own journaled HFS+ image. Competing disk traffic varied across runs. The [placement checks](README.md#separate-storage) cannot establish the benefit of independent drives.

In the first run with the 12-line limit, the slowest 144 reviews in the partition drill waited an average of 93.32 s before the driver tried to send each line to the producer. The producer then took 3.28 s on average to record the enqueue after handoff, down from 81.22 s. The last HTTP request averaged 0.25 s. At the peak, 4,334 scheduled reviews still lacked a visible enqueue.

With the longer [commit wait](../README.md#commit-waiting-reviews-together), the SQLite receivers logged 3,909 commits for 14,400 reviews, down from 6,840. The PostgreSQL receivers still had 2,773 and 1,876 reviews awaiting confirmation when arrivals stopped.

During the fifth partition drill, PostgreSQL closed the idle transaction while the verifier rebuilt evidence from the input files. The [verifier](workload.py) now reads deliveries, movements and counts in one snapshot and releases it before processing the files. The original run remains unverified.

The repeat verified all 43,200 receipts and both replicas without a producer timeout. Both SQLite runs met the recovery target. The planned handoff took another 28.46 s to drain and the sudden partition took 18.63 s. Of 48 HTTP 503 responses, 29 fell in the five-second interval containing the disconnection, five accompanied canceled statements and 14 fell in the interval when replay paused.

## Checkpoint writes and cutover recovery

A PostgreSQL cutover at 48 reviews per second met the [recovery target](README.md#reading-the-checkpoint-report) at second 237 when it ran alone. Confirmation p99 was 9.72 s overall and 1.73 s for the final 15 seconds. Despite six HTTP 503 responses during disconnection, all 14,400 receipts matched the input and replica.

With four concurrent [delivery drills](README.md#recovery-during-sustained-arrivals), only SQLite on separate filesystems caught up during arrivals. The drills verified all 43,200 receipts and both PostgreSQL replicas without a producer timeout. Each used [`outbox drain -advance`](../README.md#resume-a-retained-source), as did the single cutover.

| Receiver and placement | Confirmation p99 | Extra time after arrivals | HTTP 503 |
| --- | ---: | ---: | ---: |
| PostgreSQL, shared, planned handoff | 107.23 s | 56.83 s | 13 |
| PostgreSQL, separate, sudden partition | 90.15 s | 52.20 s | 9 |
| SQLite, shared | 106.11 s | 98.65 s | 24 |
| SQLite, separate | 15.91 s | 0.97 s | 0 |

All PostgreSQL 503s fell in the five-second interval when the writer lost connectivity. SQLite reported 24 worker timeouts. Each drill scheduled 48 reviews per second on [one shared SSD](#recovery-under-competing-writes), with an indexing job starting at second 150.

During the sudden partition drill, the observer counted as many as 3,668 reviews due without a visible enqueue. That backlog put the [lower bound](README.md#reading-the-checkpoint-report) on observed enqueue p99 at 73.40 s. The measured value was 88.88 s.

For the 144 slowest confirmations, the driver took an average of 17.45 s to start writing each line to the producer and 0.33 s to finish the write. Another 72.91 s passed before the producer recorded the journal timestamp. The last HTTP request averaged 0.23 s.

Without competing drills, the backlog peaked at 369 on the same separate filesystems. From second 115 to the replay pause at 180, the writer averaged 19 ms per log sync alone and 84 ms with competing drills. Test concurrent writers on the intended storage before setting an arrival rate.

Confirmation p99 for the same partition under contention on `9cb7d91` was 116.69 s, close to the [earlier 114.88 s](#source-delays-and-storage-placement). A 104-byte replay gap blocked promotion in the shared PostgreSQL control. Competing work varied between runs.

### Checkpoint frequency

Two PostgreSQL runs on the same filesystem started together at 48 reviews per second each. Both stopped senders for 15 seconds, restarted eight producers and verified all 7,200 receipts against the receiver and replica. Only `LOAD_RECEIPT_CHECKPOINT` differed.

| Checkpoint writer | Polls that committed progress | Confirmation p99 | Final 15 s p99 | Recovery target |
| --- | ---: | ---: | ---: | --- |
| Observer | 2,102 | 16.09 s | 4.44 s | Met at 97 s |
| Consumer with receipts | 0 | 16.00 s | 5.14 s | Missed |

The consumer advanced all 7,200 lines, though the polls still synced the journal. Fewer separate commits gave no clear latency advantage in this pair.

An earlier control and a single cutover remain unverified because a timing error stopped the audit. A [regression test](../checkpoint_load_test.go) shows how a small clock adjustment and millisecond rounding can make an enqueue appear early. The repeats [align timestamps at the input write](README.md#reading-the-checkpoint-report).

### The 40-byte gap

In two disposable PostgreSQL 18.7 clusters, a log record crossed a page boundary inside an open transaction. The standby had received through `0/3002000` and replayed through `0/3001FD8`. Disconnecting it there left 40 bytes it could not replay. The lab refused promotion after fencing the writer.

With the same gap and a working replication link, the [planned handoff](../recovery.md#how-the-local-fence-works) closed client connections and waited for both followers to replay a committed marker. Receive and replay reached `0/30028A8` before promotion. This reproduces a possible cause of the [earlier gap](#replica-verification). The original cutovers lack the evidence for a final audit.

## Source delays and storage placement

A queue limit can move the wait back to the source. In the final PostgreSQL cutover on separate filesystems, the [slowest 144 reviews](README.md#reading-the-checkpoint-report) averaged 113.53 s before the producer recorded their enqueue times. Journal writes, queuing and retries took another 1.25 s, the last HTTP request 0.28 s and observation 1.00 s.

The [four workloads](#recovery-under-competing-writes) each scheduled 48 reviews per second. A SQLite indexing job started at second 150. The control used `4e3db43`. The first repeat added [refill batching](../README.md#stream-reviews-into-a-grouped-queue) and a larger SQLite cache. The final repeat changed the replica check and overlapped with the database test suite. Disk traffic varied across runs on the same SSD.

| Confirmation p99 | Control | First repeat | Final repeat |
| --- | ---: | ---: | ---: |
| PostgreSQL, one filesystem | Drain timeout | Replica check failed | Promotion blocked |
| PostgreSQL, separate filesystems | 121.49 s | 108.16 s | 114.88 s |
| SQLite, one filesystem | Drain timeout | Drain timeout | 111.60 s |
| SQLite, separate filesystems | 20.60 s | 15.46 s | 19.72 s |

Only SQLite on separate filesystems met the [recovery target](README.md#reading-the-checkpoint-report) in these trials. Replay verified all receipts after each drain timeout. At shutdown in the first repeat, shared SQLite lacked 1,000 receipts. The receiver held 20 of those reviews, queues held 38 and 942 remained upstream. In the final repeat, shared SQLite finished 92.72 s after arrivals stopped. Fourteen worker timeouts and two queue timeouts accounted for all 16 HTTP 503s.

### One cutover alongside SQLite

A separate trial kept the shared PostgreSQL cutover, SQLite on separate filesystems and the indexing job. The drill scheduled 48 arrivals per second for each receiver. PostgreSQL caught up at second 256. All 14,400 receipts matched the input and replica. Confirmation p99 was 31.33 s overall and 1.66 s in the final 15 seconds. All six HTTP 503s came in the five-second interval when the drill disconnected the writer.

SQLite verified 7,200 receipts and drained in 0.98 s. Its confirmation p99 was 15.26 s overall and 7.39 s in the final 15 seconds. It missed the recovery target despite finishing quickly after arrivals stopped.

### Replica verification

The first shared PostgreSQL repeat ended with a 5,976-byte replay gap. Flushing part of a log record reproduced that gap. The original run lacked the receive position to establish the cause. The [lab](../../tests/cluster.py) now commits a complete marker and waits for every replica to replay it before comparing tables. With the same gap in two disposable clusters, the old check took 8.24 s and the new one took 12 ms.

In the final shared PostgreSQL repeat, the disconnected candidate still had 40 bytes to replay. The lab blocked promotion. Both incomplete cutovers remain unverified.

### Local checks

In a [refill test](../checkpoint_test.go) with one free slot, four waiting reviews and receipts 10 ms apart, batching cut enqueue commits from 24 to 12 over 12 trials. At 300 ms apart both versions needed 48.

Run `python3 -m tests.sqlite_cache` with `TMPDIR` on the volume under test. The [diagnostic](../../tests/sqlite_cache.py) times indexing and commit separately on copies of the same history. In the control, indexing 1,800 movements on top of 20,000 took 35.18 s with the default cache and 6.13 s with a 16 MiB target. Commits took 0.20 s and 2.62 s respectively. The larger cache also had slower trials. With 60,000 movements already stored during the two-workload run, indexing took 0.64 s at the default and 8.50 s at 16 MiB.

In that run the 8 MiB target indexed the 1,800 movements on the shorter history in 285 ms against 301 ms at 16 MiB. Both histories showed file changes before commit at 8 MiB. Neither showed them at 16 MiB. These sequential trials saw different levels of competing traffic.

## Recovery under competing writes

Two [PostgreSQL cutovers](README.md#recovery-during-sustained-arrivals) ran together for five minutes. Two SQLite workloads started 75 seconds later and ran for 150 seconds at the same rate of 48 reviews per second. All 43,200 receipts matched the inputs, and both surviving PostgreSQL replicas matched their primaries. Only SQLite on separate filesystems met the [recovery target](README.md#reading-the-checkpoint-report).

| Receiver and placement | Receipts verified | HTTP 429 | HTTP 503 | No status | Confirmation p99 | Extra time after arrivals |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL, one filesystem | 14,400 | 463 | 28 | 157 | 130.44 s | 87.22 s |
| PostgreSQL, separate filesystems | 14,400 | 325 | 17 | 151 | 100.26 s | 64.80 s |
| SQLite, one filesystem | 7,200 | 555 | 88 | 0 | Incomplete | Exceeded 120 s |
| SQLite, separate filesystems | 7,200 | 31 | 0 | 0 | 17.98 s | 1.11 s |

The HTTP columns count sender attempts through the original drain. A review can take several attempts. On shared SQLite the gateway logged 87 worker timeouts and one queue timeout. At shutdown the journals held 2,641 receipts, 40 more than the last polls showed. Another 64 reviews waited in queues and 4,495 remained at the sources. Restarting delivery and verifying all 7,200 receipts took 57.79 seconds after the shutdown audit.

At the peak on shared PostgreSQL, the observer had yet to see 5,327 scheduled reviews enter the queues. Even setting aside the slowest 144 reviews, the remaining 5,183 span at least 5,182 arrival intervals. At 48 arrivals per second, that puts [a lower bound](../tail_test.go) of 107.96 seconds on observed enqueue p99. The measured value was 129.12 seconds. The outboxes could hold only 64 pending reviews across all senders.

From second 115 until the replay pause at 180, the shared PostgreSQL writer averaged 55 ms per log sync. The writer on separate filesystems averaged 111 ms. The standby reported flushed data awaiting replay in 618 of 1,148 samples on shared storage and 196 of 1,147 on separate filesystems.

The sender journals used APFS on one Mac. The separate layout put the input and each database node on individual journaled HFS+ images on the same SSD. PostgreSQL 18.7 used 128 MiB of shared buffers per node and `fsync_writethrough`. SQLite reused a rollback journal. Independent drives remain untested.

### HTTP 503 during failover

In the [earlier run with 11 HTTP 503 responses](#cutover-with-retained-inputs), all 14,400 receipts matched. The report lacked gateway reasons. A repeat with [five-second intervals](README.md#read-the-timing-report) recorded 16 connection failures in the interval when the drill isolated the writer and two failed standby checks when it paused replay. The gateways also logged 16 cancellations when the drill killed the senders. The clients recorded no 503s in that interval.

With the [standby recheck](../README.md#start-the-service) enabled, the shared PostgreSQL gateways logged 16 connection failures around isolation, four canceled statements just before the replay pause and eight worker timeouts around its release. The other pair logged 14 connection failures around isolation and two more plus a failed standby check during the pause. Sender counts matched in each interval.

Without competing drills, the separate layout verified all 14,400 receipts. The gateways deferred four standby lookups and senders saw no HTTP 503s during the replay pause. All 14 came in the interval when the writer lost connectivity. Eight connection failures occurred during read-only lookups. For the other six, the logs could not rule out a write. The sender retried with the original IDs and bytes.

Senders also recorded 51 HTTP 429s and 152 attempts without an HTTP status. The observer met the recovery target at second 238. Confirmation p99 was 13.27 seconds overall and 1.70 seconds for the final 15 seconds of arrivals. Individual runs vary too much to estimate how many refusals the recheck prevented.

## Checkpoint cost

Use [incremental polling](../README.md#resume-a-retained-source) to follow deliveries. Each call verifies the previous receipt and reads up to 128 more lines. A blocked line stops progress for that file. Keep the full scan for restarts and the final check.

| Saved receipts | Previous full scan | Current full scan | Idle poll | Bytes allocated per idle poll |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 4.00 ms | 4.34 ms | 3.98 ms | 6,187 |
| 16,384 | 42.80 ms | 44.83 ms | 4.97 ms | 6,321 |

At 16,384 receipts, checking and saving a full page took 9.19 ms and allocated 173,558 bytes per call. The complete audit now also verifies the line index. Its allocations rose from 7,762,219 to 8,018,664 bytes per call.

Each figure is the median of three runs of five calls on an Apple M3 Max with Go 1.27.4. The [benchmarks](../advance_test.go) include locking, opening the journal and syncing it. They exclude process startup and fixture creation. The earlier full scan used the same receipt data at commit `a5b5b85`.

```sh
GOMAXPROCS=4 go test -C gateway -run '^$' -bench '^BenchmarkCheckpoint' -benchtime=5x -count=3 .
```

## Storage under load

Two [replicated runs](README.md#separate-storage) started together on one Mac with PostgreSQL 18.7, 128 MiB of shared buffers per node and `fsync_writethrough`. Each scheduled 7,200 reviews over 150 seconds, stopped consumers for 15 seconds and killed eight producers. Both verified every receipt against the receiver and replica after arrivals stopped. Neither met the [recovery target](README.md#reading-the-checkpoint-report).

Times start when each review was due. Reply time ends when the sender validates the HTTP response. Confirmation includes the wait for earlier receipts and the next checkpoint poll.

| PostgreSQL placement | Reply p99 | Confirmation p99 | Unconfirmed at 150 s | Extra time to confirm |
| --- | ---: | ---: | ---: | ---: |
| One filesystem | 80.24 s | 81.17 s | 2,484 | 68.22 s |
| Separate filesystems | 44.65 s | 45.43 s | 1,918 | 40.25 s |

At 150 seconds, 2,425 reviews on shared storage and 1,858 on separate filesystems still lacked a visible enqueue. Each run allowed 64 pending reviews across all queues. The shared run recorded 50 HTTP 429 responses and 20 HTTP 503 responses. The separate run recorded neither. No producer exhausted its capacity budget in these runs.

The queues used native APFS. The separate run put the retained files and each database node on their own journaled HFS+ disk images. Both ran alongside a cutover and other setup work. Every filesystem shared one SSD. The results cannot establish the benefit of independent drives.

PostgreSQL reported an average of 28 ms per log sync on shared storage and 68 ms on separate filesystems during arrivals. In 2,757 samples per run, the standby reported flushing data ahead of replay 1,242 times on shared storage and 407 times on separate filesystems. A faster local sync alone did not predict faster confirmation.

### SQLite recovery

Two SQLite runs used the same arrival schedule and a persistent rollback journal. They overlapped with the cutover drills below. Both missed the scheduled start on the first attempt during setup. On the repeat, the run with separate filesystems met the recovery target at second 112 and verified all 7,200 reviews. Observed confirmation p99 was 19.47 seconds overall and 3.66 seconds for the last 15 seconds of arrivals.

The shared run reached its 270-second deadline. The last polls covered 2,595 enqueues and 2,461 consecutive confirmations. Later receipts can sit behind a gap. These partial observations cannot establish a loss count.

### Cutover with retained inputs

Each [cutover](README.md#recovery-during-sustained-arrivals) scheduled 14,400 reviews over five minutes. Under competing disk traffic, all three runs exhausted the extra 120 seconds. The table shows the last observed positions across the 16 files. None reached the final audit.

| Placement | Enqueued | Confirmed | Unverified |
| --- | ---: | ---: | ---: |
| Journals and database nodes on separate images, inputs on APFS | 4,333 | 4,283 | 10,117 |
| All on APFS | 12,097 | 12,037 | 2,363 |
| Journals on APFS, inputs and nodes on separate images | 14,398 | 14,394 | 6 |

The first drill overlapped with the replicated runs above. The last two ran together. During those runs, four database tests exceeded the 35-second initialization budget. A separate promotion exceeded its 25-second limit. After the load stopped, the database suite passed with the original deadlines.

Repeating the last layout without the competing drills verified all 14,400 receipts against the surviving pair. The candidate held all 4,920 receipts confirmed before promotion. The fence blocked four attempts to restart the old writer. Senders recorded 136 HTTP 429 responses, 11 HTTP 503 responses and 161 retryable attempts without an HTTP status. No producer exhausted its capacity budget.

The last gateway restarted at second 220. At second 247 the observer completed its first 15 consecutive checks within five seconds of the arrival schedule. Reply p99 was 11.84 seconds. Confirmation p99 was 12.89 seconds overall and 1.74 seconds for the final 15 seconds of arrivals. The last 49 confirmations took another 0.96 seconds after arrivals stopped.

After a clean unmount, the queue refused to open with the source offline. Once both filesystems remounted, the sender verified the first receipt and resumed at the second line. Power loss and independent drive failures remain untested.

## Source checkpoints

The following runs used full scans for every poll. In the [150-second drill](README.md#recovery-during-sustained-arrivals), the driver discarded every producer’s output and restarted eight producers during a 15-second consumer outage. Each run scheduled 48 reviews per second. The observer checked each queue about once per second. Its confirmation time includes the wait for earlier receipts in that file and the cost of checking the journal.

| Receiver and load | Reply p99 | Confirmation p99 | Unconfirmed at 150 s | Drain time | Recovery |
| --- | ---: | ---: | ---: | ---: | --- |
| Replicated PostgreSQL, busy disk | 25.93 s | 26.74 s | 396 | 9.86 s | Failed |
| SQLite, busy disk | 33.73 s | 34.45 s | 1,266 | 25.11 s | Failed |
| Replicated PostgreSQL, lighter load | 18.99 s | 19.77 s | 54 | 0.96 s | Passed at 131 s |
| SQLite, standalone | 14.22 s | 14.89 s | 50 | 0.96 s | Passed at 64 s |

Each run verified all 7,200 receipts. At 150 seconds on the busy disk, the observer still lacked enqueue confirmations for 360 PostgreSQL reviews and 1,204 SQLite reviews. The outboxes could hold only 64 unconfirmed reviews in total per run. Neither busy run exhausted the producer’s capacity budget.

The first two runs overlapped on one Mac with a cutover drill, other storage tests and the Go race detector. The PostgreSQL repeat overlapped with the cutover and race tests. PostgreSQL dispatched groups immediately. SQLite reused its rollback journal and waited up to 5 ms. The runs started at different times. These timings cannot establish which store is faster.

In an earlier overload control, a test worker held the SQLite writer lock for an extra 175 ms before committing changes. Even full groups of eight could sustain fewer than 46 reviews per second. At 48 per second, observed confirmation p99 reached 101.02 seconds. All 7,200 receipts eventually matched.

### Promotion under load

The first two attempts at the five-minute cutover stopped before promotion. After fencing, the first standby still had 32 bytes of received log beyond its replay position. In the second drill the gap was 256 bytes. Neither position moved during the 15-second check. The lab refused both promotions.

In a third drill with less competing disk traffic, the standby passed the same checks. It held all 4,972 receipts confirmed before promotion. The fence blocked four attempts to restart the former writer. Senders recorded 173 HTTP 429 responses, three HTTP 503 responses and 156 retryable attempts without an HTTP status. All 14,400 reviews matched the surviving pair.

The last gateway restarted at 220 seconds. At 268 seconds the observer completed its first 15 consecutive checks covering every review older than five seconds. Arrivals continued at 48 per second until 300 seconds. Receipt p99 reached 8.88 seconds. Observed confirmation p99 was 9.70 seconds overall and 1.61 seconds for reviews due in the final 15 seconds. The test used PostgreSQL 18.7 with 128 MiB of shared buffers per node and `fsync_writethrough`. All nodes shared one host.

## Shared storage

Three PostgreSQL workloads shared one Mac with eight [SQLite drills](#sqlite-storage). Each PostgreSQL workload scheduled 7,200 reviews at 48 per second. Each of 16 senders retained at most four unconfirmed reviews in its outbox. Once those slots filled, later reviews waited at their sources. The clock kept running.

With 128 MiB of shared buffers, receipt p99 reached 70.13 seconds. When the senders restarted at 120 seconds, they had confirmed 2,836 of the 5,760 reviews due. The slowest 72 reviews waited an average of 67.72 seconds before dispatch. Their final HTTP attempts averaged 0.45 seconds, with no retries in the journals.

Between seconds 50 and 65, senders spent about 99% of their combined time in HTTP calls. The producers completed 15 commits of at most four reviews each while 720 more came due. The gateways logged six worker timeouts between seconds 60 and 65, then 76 overload responses in the next 25 seconds. With the queues full, even a review that succeeded on its first attempt could wait a minute at the source.

At the busiest one-second sample, 2,939 scheduled reviews still lacked receipts. At most 72 could finish above p99. Even if those 72 were the oldest, the remaining 2,867 arrivals spanned at least 2,866 intervals. At 48 arrivals per second, that puts [a lower bound](README.md#read-the-timing-report) of 59.71 seconds on p99. Repeating the same configuration with the original worker gave 19.18 seconds. Host load varied enough to make comparisons across runs unreliable.

### Replicated writes

The revised worker verifies each distinct index key once per write attempt. After commit, it reads the delivery row and checks replication in one query per node. In a separate trace of eight new deliveries in one transaction, calls to `Connection.execute` fell from 130 to 79. Replaying the same IDs and bytes took 29 calls instead of 45. Both workers checked each receipt on the primary and standby.

Each workload used its own primary and two replicas with 128 MiB of shared buffers per node. The three workloads started together in each trial. The SQLite drills started 32 seconds later. Trial B also overlapped a failover drill, database checks and producer restarts. All six workloads verified 7,200 receipts each against the replica.

| Trial | Worker | Receipt p99 | Peak outstanding | Confirmed by 120 s |
| --- | --- | ---: | ---: | ---: |
| A | Original | 16.80 s | 586 | 5,296 |
| A | Revised | 15.78 s | 569 | 5,371 |
| A | Revised, 20 ms group wait | 22.52 s | 628 | 5,199 |
| B | Original | 118.69 s | 3,877 | 2,981 |
| B | Revised | 111.95 s | 3,815 | 3,036 |
| B | Revised, primary in memory | 72.00 s | 2,492 | 4,193 |

In A, waiting up to 20 ms increased the average number of new receipts per logged commit from 2.12 to 3.15. Receipt p99 rose too. Start with immediate dispatch and compare [completion rates](README.md#read-the-timing-report) before increasing the wait.

In B, the revised worker on shared storage fell behind within the first 30 seconds. Senders confirmed 1,010 of 1,440 scheduled reviews. In the last 20 seconds of arrivals, 960 more came due and only 65 finished. All three workloads then went five seconds without a confirmation. The slowest 72 reviews on the revised worker waited an average of 110.21 seconds before dispatch, then 1.61 seconds for durable enqueue. Their final HTTP attempts averaged 0.36 seconds. Their journals recorded no retries. At the peak, 3,761 reviews were still upstream of durable enqueue. The outboxes held at most 64.

Moving just the primary to a volatile memory volume left the sender journals and both standbys on the shared disk. During the first 120 seconds, the sampler saw active sessions waiting for file growth 869 times on the shared primary and twice on the memory volume. Over roughly 1,980 samples per primary, the sampler saw sessions waiting for the standby 648 and 1,361 times respectively. A long wait can appear in many samples.

### Database and sender storage

A separate 60-second test ran three copies of the revised worker alongside the failover drill. Each scheduled 48 reviews per second and restarted its senders at 30 seconds. In the five seconds before that restart, 240 reviews came due per workload.

| Files on the memory volume | Confirmed from 25 to 30 s | Peak outstanding | Receipt p99 |
| --- | ---: | ---: | ---: |
| No live files | 17 | 374 | 8.38 s |
| Sender journals | 28 | 366 | 7.37 s |
| Primary and both standbys | 230 | 114 | 2.29 s |

Each workload verified all 2,880 receipts. Moving the databases helped most during this stall. The memory volume cannot survive a power failure. Repeat the comparison on independent durable disks before using these numbers to plan capacity.

### Synchronous replication

Two more trials repeated the 150-second schedule alongside a [cutover drill](#failover). Each row had its own cluster and 16 independent source cursors. The sender journals stayed on the shared disk. Within each trial the workloads started together. All six verified their 7,200 receipts against the replica.

| Trial | Database files in memory | Confirmed by 120 s | Peak outstanding | Receipt p99 |
| --- | --- | ---: | ---: | ---: |
| C | None | 4,460 | 1,711 | 52.98 s |
| C | Both standbys | 5,229 | 870 | 35.26 s |
| C | All three nodes | 5,712 | 140 | 2.74 s |
| D | None | 3,317 | 2,860 | 70.32 s |
| D | Synchronous standby | 4,048 | 1,713 | 48.07 s |
| D | Primary and synchronous standby | 5,713 | 223 | 4.96 s |

In D, moving the synchronous standby alone reduced observations of sessions waiting for replication from 996 to 15 over the first 120 seconds. The primary still recorded 1,631 observations of sessions waiting for files to grow. With both nodes in memory and the cascading standby still on disk, the sampler recorded 24 replication waits and no file growth waits. Each primary had about 2,250 samples. Repeated observations can cover the same wait.

At second 150 on shared storage, 2,752 of the 2,860 reviews without a reply still awaited dispatch. The oldest had waited 69.02 seconds. With the synchronous pair in memory, the oldest wait across all five-second samples was 4.19 seconds. Check the [source age](README.md#read-the-timing-report) alongside the durable queue size before adding capacity. A larger queue can move the same wait downstream.

![Unconfirmed reviews on shared storage in trial D. At 150 seconds, 2,752 were at the source and 108 had been dispatched. By 190 seconds all had receipts.](../../docs/diagrams/backlog.svg)

### Disk-backed volumes

Each row scheduled 7,200 reviews over 150 seconds and verified every receipt against the replica. The journaled HFS+ images shared one SSD with the native APFS filesystem. Each image retained a test file across unmount and remount. The tests cover neither independent drives nor power loss.

| Trial | Files moved off APFS | Confirmed by 120 s | Peak outstanding | Receipt p99 |
| --- | --- | ---: | ---: | ---: |
| E | None during delivery | 4,871 | 1,170 | 33.25 s |
| E | Primary and synchronous standby on one image | 5,731 | 103 | 1.93 s |
| E | All nodes and sender journals on one image | 851 | 6,146 | 403.74 s |
| F | None during delivery | 2,584 | 3,579 | 121.87 s |
| F | Primary and synchronous standby on one image | 3,032 | 3,362 | 117.67 s |
| F | Primary and synchronous standby on separate images | 3,566 | 2,519 | 85.22 s |
| G | None during delivery | 5,568 | 435 | 12.91 s |
| G | Primary and synchronous standby on separate images | 5,593 | 337 | 7.76 s |

In E, the slowest 72 reviews on the crowded image waited an average of 402.08 seconds **before dispatch**. A separate 4 KiB write and sync probe on that image took 1.10 seconds at p99 during seconds 32–150. On the image holding only the synchronous pair it took 31 ms. The probe used ordinary `fsync` and sampled a different file from the database.

F and G requested `fsync_writethrough` on every node. In F, with the synchronous pair on separate images, the sampler recorded one wait for file growth, 1,210 for log I/O and 1,399 for replication over the first 120 seconds. At second 150, 2,416 reviews still awaited dispatch. F overlapped the slow drain from E and changed the SQLite workload.

G ran fewer writers. With the synchronous pair on separate images, the slowest 72 reviews waited an average of 5.37 seconds for dispatch, down from 10.43 seconds on APFS. Neither set of senders received HTTP 503. The gateways logged 16 worker cancellations on separate images and five on APFS, all in the five-second interval when the drill restarted the senders. Compare placements within each trial.

### One slow sender

With the databases in memory, one sender could start just one attempt per second for 30 seconds. It confirmed 29 reviews during that period in each run. The other 15 senders had 1,350 reviews due. With a single reader they confirmed 540 by second 30. With [separate cursors](README.md#source-isolation-and-delivery-capacity) they confirmed 1,279. Receipt p99 for those 15 senders fell from 18.29 to 1.69 seconds across the full minute. Both runs verified all 2,880 receipts.

When both gateways lost the writer, all senders had to wait. In two concurrent 45-second cutovers on disk, p99 was 19.77 seconds with a shared reader and 20.41 seconds with separate cursors. Both runs verified all 2,160 receipts. Use independent cursors to keep a blocked producer from stalling its peers. When all producers fall behind, check database capacity.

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

In the first row, the peak waiting at the source fell from 928 to 629 with journal reuse. At 51.45 seconds p99, the slowest 12 reviews waited an average of 44.14 seconds for dispatch. They averaged another 3.34 seconds entering the queue, 4.12 seconds waiting for the final attempt and 0.39 seconds on that attempt.

### SQLite storage

Four [outbox drills](README.md#sqlite-storage) reused their rollback journals with the same 175 ms pause. A temporary memory volume held selected files. Input stayed on the internal disk. The loaded trial added three replicated PostgreSQL workloads and four direct senders. All eight SQLite drills in that trial shared a scheduled start.

| Files on the memory volume | Baseline p99 | Loaded p99 | Peak waiting at source under load |
| --- | ---: | ---: | ---: |
| None | 7.80 s | 29.40 s | 535 |
| Sender queues | 9.70 s | 30.36 s | 552 |
| Receiver state | 8.82 s | 19.35 s | 458 |
| Receiver state and sender queues | 8.89 s | 15.56 s | 339 |

All eight runs verified 1,120 receipts each, including 22 lost replies. Under contention, moving the receiver cut the mean wait for dispatch among the slowest 12 reviews from 23.40 to 14.81 seconds. Moving only the queues left the receiver competing for disk writes. The memory volume was volatile. Repeat on independent durable storage before sizing a deployment.

During [trial D](#synchronous-replication), all four outboxes recovered the 22 dropped replies and confirmed all 1,120 reviews each. Receipt p99 reached 84.74 seconds on shared storage and 93.27 seconds with only the sender journals in memory. Moving the receiver alone gave 19.88 seconds. Moving both gave 7.28 seconds.

### Direct submissions

In a [paired drill](README.md#durable-delivery-under-the-same-faults) with journal reuse and a 175 ms commit delay, the direct sender exhausted its retries for six of 1,120 reviews. Replay recovered two existing receipts and created four. The outbox recovered all 22 discarded replies and confirmed every review at 9.21 seconds p99. It could keep retrying after the direct sender stopped.

During trial D, the direct client on shared storage received 450 of 1,120 confirmations. The client shed 438 and exhausted its retries for 232. Replay found 10 receipts and created 660. The paced run on shared storage stopped at a locked SQLite index during the audit. Its receipt count remains unknown.

A [regression test](../../tests/test_receiver.py) exposed a separate failure when an interrupted writer left a rollback journal. The audit now runs the receiver’s startup check before opening a read-only connection for the full integrity check. A later paced run confirmed all 1,120. The direct run alongside it needed replay for nine.

In the direct drill alongside the 51.45-second outbox run, 612 of 1,120 submissions returned receipts. The client skipped 354 arrivals at its limit of 256 active submissions. Another 154 exhausted six attempts each. The receiver had already committed six of those. Replaying the 508 original IDs and bytes recovered those six receipts and created 502 in 121.25 seconds. The first pass failed. The direct control with the default rollback journal failed to acquire the test lock, so it provides no comparison.

In the synchronized trial, the same client confirmed 739 submissions on shared storage and 1,030 with the receiver on the memory volume. Limiting the [test sender](../submit_load_test.go) to one active call per certificate confirmed all 1,120 on each layout. Each review had 40 seconds from scheduled arrival, including the wait in the input file. Receipt p99 was 31.28 seconds on shared storage and 14.72 seconds with the receiver on the memory volume. On shared storage, HTTP 429 responses fell from 2,057 to 49.

Two more trials compared direct senders on the internal disk during a failover drill. Each cell counts verified receipts before replay, out of 1,120 scheduled reviews.

| Receiver commit | Up to 256 active calls | Two per certificate | One per certificate |
| --- | ---: | ---: | ---: |
| Added 175 ms | 924 | 1,117 | 1,120 |
| No added delay | 1,096 | 1,118 | 1,120 |

The second trial also ran two replicated workloads. Replay recovered five existing receipts and created 19 for the original sender. Both missing receipts for the sender with two active calls required new commits. With one active call per certificate, receipt p99 reached 18.16 seconds. A separate outbox verified all 1,120 at 11.44 seconds p99. The outbox can retry past the direct client’s deadline.

In three later tests with delayed commits on shared storage, even one call per certificate left 75, 192 and 85 reviews unconfirmed. In the last test, replay found 39 existing receipts and created 46. The outbox confirmed all 1,120 in each test.

In D the sender with 256 slots missed 670 confirmations. It skipped 438 submissions at the concurrency limit and exhausted six attempts on 232. Replay recovered 10 receipts and created 660. On native storage in E and F, one call per certificate still left 187 and 473 unconfirmed. The durable outbox verified all 1,120 in both runs, with p99 of 56.20 and 83.00 seconds.

In a separate run with one receiver per image and the same 175 ms write delay, the sender with 256 slots missed two receipts. Replay recovered one and created one. One call per certificate verified all 1,120 at 6.37 seconds p99. The outbox verified all 1,120 at 9.81 seconds. Use [streamed submissions](../README.md#submit-from-a-retained-source) only when the source can recover missing receipts.

During G, the paced sender and the outbox again verified all 1,120 each. Receipt p99 was 7.22 seconds for the paced sender and 10.19 seconds for the outbox. Both clocks included the wait at the source. Only the outbox could keep retrying after the direct sender’s deadline.

## Failover

The [cutover drill](README.md#read-the-timing-report) stops the old writer and verifies every confirmed receipt on the promotion candidate before resuming delivery. Compare `confirmed_before_promotion` with `rows_before_promotion`. A committed review can reach the standby even if its reply never reaches the sender. A missing confirmed receipt fails the drill immediately.

The completed five-minute PostgreSQL runs below allowed nine seconds for storage recovery, 100 ms for admission and 5 ms to fill a commit group. Each candidate held every confirmed receipt at promotion. The fence blocked four attempts to restart the former writer in each run. After recovery all 14,400 receipts matched the replica. The HTTP columns count responses the senders observed.

| Run | Confirmed at promotion | Receipt p99 | HTTP 429 | HTTP 503 |
| --- | ---: | ---: | ---: | ---: |
| Earlier | 4,973 | 11.48 s | 119 | 2 |
| During the journal comparison | 4,972 | 7.49 s | 81 | 4 |
| During the direct submission trials | 4,973 | 23.48 s | 304 | 2 |
| During the database and sender storage test | 4,977 | 10.39 s | 107 | 3 |

The gateways logged four 503s during the direct submission trials and five during the storage test. Senders saw two and three respectively. Count unique receipts when checking delivery, since a client can disconnect before the response arrives. In the storage test, 126 of the slowest 144 reviews spent most of their time between durable enqueue and the final attempt.

A cutover during [trial B](#replicated-writes) stopped before promotion. The lab could not confirm within 15 seconds that the standby had replayed all received log records. The log omitted the gap in bytes, so we could not determine why replay went unverified. The database suite also hit its 35-second limit during primary setup, once while unpacking a catalog and again during `initdb` under contention in D. Both deadlines remain in force. With less competing work, all 104 tests passed and the database checksum scan found no errors.

In C, the original sender confirmed 2,780 reviews before promotion. The candidate held 2,785. All 14,400 receipts eventually matched, but p99 reached 135.03 seconds. With 6,457 reviews outstanding at the peak, the backlog alone put the minimum possible p99 at 131.50 seconds.

In D, the [promotion check](../recovery.md#how-the-local-fence-works) refused to proceed. The standby had disconnected and replay was enabled. The first and last of 285 samples over 15 seconds both showed a gap of 2,016 bytes. The replay position never changed. A [separate test](../../tests/test_replication.py) reproduced a persistent gap by interrupting a single log record in transit. The samples cannot establish whether a partial record caused the gap in D. Keep the writer fenced and the candidate in recovery until the gap is resolved.

A fresh five-minute run kept D’s source settings and the same promotion checks. The standby held all 4,974 confirmed receipts. The fence blocked four restart attempts, and all 14,400 receipts matched after recovery. Senders saw 125 HTTP 429s and four HTTP 503s. Receipt p99 was 10.40 seconds. The three sustained PostgreSQL workloads from D were absent, so this run cannot establish recovery time under the same contention.

In E the standby remained 80 bytes behind across 284 checks and promotion stopped. The cutover in F missed its scheduled start. Neither run verified recovery. In a separate [45-second drill](README.md#isolate-a-running-writer) with `split-all` and write-through sync, promotion succeeded but the final comparison timed out waiting for replay. No gap measurement was available for that timeout.

On the next attempt the standby held all 288 confirmed receipts at promotion. The fence blocked four old-writer restarts. All 2,160 receipts matched the replica. Senders saw four HTTP 503s and receipt p99 reached 23.87 seconds. The lab now reports the peer, sample count and first and last gaps on a convergence timeout. The 15-second limit still applies even when the last sample shows no gap.

## Reproduction

Use the [database setup](../../docs/verification.md#run-the-full-database-suite) and run the following commands in separate shells. The first starts one replicated workload. For the [worker comparison](#replicated-writes), install the original worker from `12aae3d` in its own environment. Run the current harness with `LOAD_PYTHON` pointing to the interpreter for each worker. Set `LAB_BUFFER_MB=128` and give the processes the same future `LOAD_START_AT` timestamp. Set `LOAD_COMMIT_WAIT=20ms` only for the delayed group. Use `LAB_STORAGE=writer` for the primary on the memory volume and `bootstrap` elsewhere.

For the [storage test](#database-and-sender-storage), use `PROFILE=pressure` and the revised worker for all three runs. Set [the alternate filesystem](README.md#backlog-and-admission) in `LAB_STORAGE_ROOT`. Use `LAB_STORAGE=bootstrap`, `senders` and `database` respectively.

```sh
LOAD_PYTHON="$PWD/.venv/bin/python" GOMAXPROCS=4 \
  OUTBOX_GROUP=8 OUTBOX_WAIT=500ms OUTBOX_RATE=48 \
  LOAD_JOURNAL=replicated LOAD_WARM=1 LOAD_COMMIT_GROUPS=1 \
  LOAD_ADMISSION=100ms LOAD_TIMINGS=1 LOAD_SOURCE_WINDOW=4 \
  LOAD_SPLIT_SOURCES=1 LOAD_SLOW_RATE=8 LOAD_START_RATE=2 \
  make gateway-load PROFILE=pressure-long PYTHON=python3.12
```

For C and D, run three copies of the first command with `LAB_BUFFER_MB=128` and `LOAD_COMMIT_WAIT=0ms`. Both trials used `LAB_STORAGE=bootstrap` for the shared control. At `945365a`, the other two workloads in C used `followers` and `database`. For D, use `candidate` and `pair` with the watcher that rescans a refilled queue immediately. Compare placements within each trial because the host load also changed.

Start a [cutover](README.md#isolate-a-running-writer) alongside each set with `LOAD_COMMIT_GROUPS=1`, `LOAD_WARM=1`, `LOAD_COMMIT_WAIT=5ms` and `LOAD_STORAGE_WAIT=9s`. Leave the pressure rate settings unset for the cutover. C used a shared reader and the default 16 slots per sender. D used independent readers and a four-entry window. Start the SQLite drills 32 seconds later with 175 ms of added write delay. At second 90, run the producer restarts with journal reuse and ordinary storage timing. D also overlapped the database suite from second 124.

For [the disk trials](#disk-backed-volumes), use D’s schedule and a separate image for each relocated workload. In E (`e3ea9b0`), use `bootstrap`, `pair` and `all` with the PostgreSQL default sync method. Run the eight [SQLite drills](README.md#sqlite-storage) with rollback journal reuse. Put all relocated SQLite files on a third image. Three gateways missed their restart check on that image and one outbox ran out of time waiting for capacity.

For F, use `bootstrap`, `pair` and [`split`](README.md#backlog-and-admission) with `LAB_WAL_SYNC=fsync_writethrough`. Leave SQLite on APFS. For both `persist` and `wal`, run the direct, single-call and durable drills with one second for admission. Repeat the single-call drill with two seconds. Three WAL drills failed to verify the test lock. Exclude them from delivery comparisons. F also overlapped the database suite.

For G, keep write-through sync and run only `bootstrap` and `split`. Start two delayed SQLite receivers at second 32, each on its own image. Use `persist`, one second for admission and one active call per certificate for the direct sender. Run the durable drill on the other receiver. Both database workloads missed the scheduled start on the first attempt. The repeat allowed 108 seconds for setup. All latency measurements start at the scheduled arrival of each review.

The next command exercises producer restarts. Repeat with `LOAD_JOURNAL=delete` and `LOAD_JOURNAL=persist` to compare rollback journals on fresh stores.

```sh
LOAD_WARM=1 LOAD_COMMIT_GROUPS=1 LOAD_JOURNAL=wal \
  LOAD_COMMIT_WAIT=5ms LOAD_ADMISSION=1s LOAD_TIMINGS=1 \
  TEST_PYTHON=python3.12 GATEWAY_LOAD=producers \
  go test -C gateway -race -count=1 -timeout=5m -v -run '^TestGatewayLoad$' .
```

The journal comparisons used Go 1.27.4, Python 3.12.11, SQLite 3.50.4, psycopg 3.3.10 and PostgreSQL 18.7 on Apple silicon. Live databases and journals shared one disk unless a row specifies a different location. Some runs used a separate memory volume for [catalog preparation](../../docs/verification.md#primary-setup-under-disk-contention). The Go race detector monitored the producer tests.

The commands use ordinary commits. For the delayed drills, a disposable copy of [the SQLite worker](../../inventory_core/storage.py) slept immediately before `db.commit()` in `private_db`. The pause applied only to writes to an existing `index.db` with `db.total_changes > 0`. Source journals, reads and initialization used normal storage timing.
