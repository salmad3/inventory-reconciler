# Private review delivery

A sender submits one count over HTTPS. The gateway checks its client certificate and loads the operator’s grant. The worker compares the submission with a separate register, then commits the receipt and review together. A sender that loses the reply can repeat the same delivery. See [recovery](recovery.md) for a pair of gateways with a synchronous standby.

**A receipt confirms storage.** The operator can inspect the assessment and any later conflicts. The sender receives only the delivery ID and receipt.

![The sender reports 10 boxes for in-71 and the register expects 12. The sender receives a storage receipt and the operator sees a quantity mismatch.](../docs/diagrams/delivery.svg)

## Try the full path locally

From the repository root, use Go 1.26 or later and Python 3.12 or later on macOS or Linux.

```sh
make gateway-test PYTHON=python3.12
```

The [integration tests](integration_test.go) create temporary certificate authorities and an isolated Python environment. They run both endpoints on loopback, discard a successful reply, restart the listener and verify that replay returns the original receipt. Run `go mod verify` in `gateway/` to check the [dependencies](go.mod). The [load harness](load/README.md) can interrupt the writer during delivery.

## Decide what each party may send

Use a private network and a dedicated unprivileged service account. Give each independent trust domain its own receiver and store. A shared ledger lets the index detect a scan reused at another site. Only compare data that the operator is authorized to see.

The receiver grants a partner access to one ledger, site, item and unit. The operator prepares an independent register for each message. A partner can still misreport quantities or omit records. Retain the original sources for investigation.

| Input | Owner | Purpose |
| --- | --- | --- |
| Client certificate and private key | Sender | Authenticate the submitting service |
| Server certificate and private key | Receiver | Authenticate the configured HTTPS origin |
| Partner grant | Receiver | Bind the client's certificate fingerprint to one partner and scope |
| [Independent register](../docs/evidence.md) | Receiver | Specify the opening count, window, expected lines, event IDs and quantities |
| [Movement batch](../fixtures/matched.json) | Sender | Report each movement and the closing count |
| Claims key and index | Receiver | Link observations across reviews and recognize retries |

## Prepare the receiver

Build in a trusted environment. Deploy the Go binary and Python package from the same revision. Before listening, the server checks the store and requires version 2 of the worker protocol. Pin and verify build inputs through your normal release process.

```sh
umask 077
mkdir -p private
python3.12 -m venv private/venv
private/venv/bin/python -m pip install .
(cd gateway && go build -trimpath -o ../private/gateway .)
```

The following layout creates a new SQLite receiver. For [PostgreSQL](#use-postgresql), stop before the init command and install the optional driver and configuration first. Preserve the key and database together during an upgrade. Never generate a replacement key over an existing one.

```sh
state="$PWD/private/operator"
python="$PWD/private/venv/bin/python"
mkdir -m 700 "$state" "$state/partners" "$state/registers"
(set -C && openssl rand -hex 32 > "$state/claims.key")
"$python" -I -B -m inventory_core.receiver init "$state"
"$python" -I -B -m inventory_core.receiver check "$state"
```

Use separate identity directories on the client and server. Provision these files from the organization's private certificate authority. Set directories to mode 0700 and files to 0600, owned by the process that uses them. Keep parent directories trusted and avoid symlinks or hard links.

| File | Contents |
| --- | --- |
| `cert.pem` | Leaf first, then intermediates. Give the leaf exactly one extended key usage, server authentication or client authentication. Include the server origin in its subject alternative names. |
| `key.pem` | Matching private key, readable by the service without a prompt |
| `ca.pem` | Dedicated trust anchors for the opposite party, in PEM format |

### Enroll a client and authorize a message

Confirm the sender's public certificate through an authenticated channel. Calculate the lowercase SHA-256 fingerprint of the DER leaf. Keep the private key at the sender.

```sh
openssl x509 -in client-leaf.pem -outform DER | openssl dgst -sha256
```

Create `partners/<fingerprint>.json` under the state directory. The following grant matches the synthetic example. Assign each real partner a distinct stable UUID.

```json
{
  "partner": "00000000-0000-0000-0000-000000000006",
  "ledger": "warehouse",
  "site": "north",
  "item": "filter-12",
  "unit": "box"
}
```

Agree on a new, nonzero lowercase UUID for the delivery. Stage the operator's register before the first attempt. This example uses the repository's [synthetic register](../fixtures/register.json).

```sh
partner=00000000-0000-0000-0000-000000000006
message=db8b8ddd-f677-4de8-a694-dc1493e4fb8b
mkdir -m 700 "$state/registers/$partner"
install -m 600 fixtures/register.json "$state/registers/$partner/$message.json"
```

Use a new message ID for corrections. Stage each register atomically before admission and keep it immutable during delivery. The gateway refuses a different scope, an unlisted line or an event ID assigned to the wrong line. A missing line, a void or a quantity mismatch produces a stored exception. Preserve both inputs in an authorized archive. The index retains keyed identifiers, the initial result and reason codes. It cannot reconstruct the original submission.

### Configure the writer

One gateway coordinates the write phase across its workers. Each worker verifies evidence before it requests a turn. A worker waiting for that turn holds no database transaction. A matching receipt lookup takes a read snapshot and can complete while another writer is active. The receiver rechecks the grant, key and delivery ID inside the write transaction before updating conflicts and recording a receipt.

For concurrent readers on a local filesystem, enable SQLite write-ahead logging (WAL) explicitly. Back up the verified index and key first. Stop the gateway and other database users, then run the following commands on the receiver.

```sh
"$python" -I -B -m inventory_core.receiver enable-wal "$state"
"$python" -I -B -m inventory_core.receiver check "$state"
```

This operation persists the journal mode. It refuses an absent index or the wrong claims key. Workers keep an idle connection open so independent transactions can share WAL state. Commits use `synchronous=FULL`. Use the SQLite backup API for a live database. Copying the main file alone can omit committed entries. Monitor checkpoint progress, long readers, free space and WAL size. Keep the database, WAL and shared memory on the same local host.

Run one gateway per SQLite store. Splitting a ledger across stores can hide reuse of a movement ID. On a busy disk, [compare receiver commits](load/README.md#receiver-commits) with `-commit-groups -warm-workers 1 -admission-wait 1s -commit-wait 5ms`.

If another workload competes for writes, [test the receiver on separate storage](load/README.md#sqlite-storage). Keep the full state directory on durable local storage. On a host that also runs a producer and a sender, add `-separate-from /srv/input -separate-from /srv/queues` to `serve`. Give the absolute path of each existing directory you want to keep off the SQLite filesystem.

The gateway refuses to start if any listed directory shares a filesystem with `index.db`. Before each dispatch it checks the index and every directory again. If a path disappears or points to a different object, the dispatch fails with HTTP 503 and the gateway logs `storage_placement`. Stop the gateway and verify the mounts before restarting. The check cannot stop a transaction in progress. Two filesystems can still share a physical disk.

If you need rollback journaling, try adding `-persist-journal`. SQLite clears the journal header after a commit and reuses the file for the next write. Reusing the file can [reduce the time a producer waits for space](load/results.md#producer-restarts). The gateway requires grouped writes and refuses this option on WAL or PostgreSQL. The single writer requests a [16 MiB page cache](https://www.sqlite.org/pragma.html#pragma_cache_size) per write connection. SQLite can still write dirty pages before commit and uses `synchronous=FULL`.

**Old pages can remain in `index.db-journal`.** Protect it like the database and allow space for the largest transaction. Keep it with the index after a crash so SQLite can recover. To return to the default, restart the gateway without the flag. The setting applies only to that worker’s write connections.

### Use PostgreSQL

The following instructions cover a single Unix socket. Use the [replicated configuration](recovery.md#configure-the-pair) for a primary and standby over mutual TLS.

Choose a new, dedicated local database when separate workers need to commit concurrently. The supported configuration uses one trusted Unix socket directory, local peer authentication and a database role matching the service account. Use a private service account, a non-superuser role and a database with no untrusted authors. Give the initializer permission to create the `inventory` schema. Restrict access to the operator. The service needs up to eight connections plus room for preflight, checks and maintenance.

Install the extra in the same environment as the receiver. The example assumes an existing empty database named `reviews`, a socket directory owned by the service user with mode 0700, and a server configured for peer authentication. The driver requires a libpq version that supports [`require_auth`](https://www.postgresql.org/docs/16/libpq-connect.html#LIBPQ-CONNECT-REQUIRE-AUTH).

```sh
"$python" -m pip install '.[postgres]'
(set -C && printf '%s\n' '{"socket":"/run/reviews","port":5432,"database":"reviews"}' > "$state/postgres.json")
"$python" -I -B -m inventory_core.receiver init "$state"
"$python" -I -B -m inventory_core.receiver check "$state"
```

Use a clean service environment without libpq service names, host overrides, command options or credentials. The client restricts the connection to a local socket and refuses password challenges. Enforce peer authentication in the server's access rules. The client cannot distinguish a server configured to trust every local connection from one checking peer credentials. Keep the socket private and all parent directories trusted.

The receiver requires server fsync and requests synchronous commits. A worker reuses its connection and checks for an existing receipt in a read-only snapshot. For a new review it rechecks the key, grant and previous delivery inside a serializable transaction. A serialization failure, deadlock or racing unique insert triggers up to four retries, with randomized waits after rollback. If the worker cannot finish, the sender keeps the same bytes and ID.

On an empty store, concurrent deliveries can exhaust those retries. While the delivery key index occupies fewer than 16 database blocks, the receiver orders new writes with a self-conflicting table lock before taking the write snapshot. Once a worker sees a larger index, the first two attempts normally run concurrently. On subsequent attempts the lock orders retries while allowing ordinary writers to continue.

On a synchronous pair, a serialization failure moves that worker's next attempt straight to the ordered lock. For another two to four seconds, the worker also takes the lock on new writes. Each worker picks its own interval so they resume concurrent writes at different times. Closing the session clears the timer. A lookup for an existing receipt always uses a read-only snapshot without the delivery lock.

If all four attempts fail with a serialization error, the fifth takes `SHARE ROW EXCLUSIVE` before reading. This temporarily blocks other delivery writers. Readers can still look up committed receipts. A delayed synchronous commit can extend the wait for other writers. Watch for `delivery_lock_timeout` alongside `serialization`. A mixed sequence of deadlocks, unique violations and serialization errors never triggers the stronger lock. See the [retry tests](../tests/test_postgres.py).

A delivery table lock can time out before the first read. Once PostgreSQL confirms rollback and the connection is idle, the worker can retry at the same lock strength. Local PostgreSQL allows one retry with a three-second wait. A synchronous pair allows seven retries of up to 900 ms each. If only 300 ms remain in the original 7.5-second budget, the paired worker can spend at most that much on the next lock wait. It stops when less than a millisecond remains.

The worker restores the normal lock timeout before checking the pair and rechecks the grant before writing. Later lock failures and uncertain commits have no such retry. The gateway still enforces nine seconds per worker request.

For the conflict check, the worker looks up prior uses of each line, event and count window. It discourages sequential and bitmap scans for the remainder of that transaction. PostgreSQL's [isolation guidance](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-SERIALIZABLE) explains how broad reads can increase serialization failures. The [planner settings](https://www.postgresql.org/docs/16/runtime-config-query.html) express a preference. They do not guarantee an index lookup. Check query plans and retry rates with a representative history.

The configuration and SQLite index cannot coexist in a state directory. Do not swap stores under a running service. There is no automatic migration of history or receipts. Keep the original receiver authoritative for existing deliveries. A new empty database cannot recognize them. The check command verifies the schema, version and claims key. Schedule physical integrity checks, backups and restore drills separately.

### Start the service

```sh
private/gateway serve -listen 127.0.0.1:8443 \
  -identity "$PWD/private/server" -state "$state" -python "$python"
```

By default a full worker pool refuses another request immediately. Use `-admission-wait 100ms` to let a short burst wait for an available worker. The maximum is 250 ms for individual writes and two seconds with `-commit-groups`. At most eight requests can wait in addition to eight active slots. The two-request limit per certificate includes both. The gateway reads the body only after assigning a slot. A timeout or full queue returns HTTP 429. Use `-warm-workers 4` to start four checked processes before listening. Startup time and connection use increase with that setting.

Keep the fixed eight slots unless [load tests](load/README.md#backlog-and-admission) show that reducing concurrency helps. With `-adaptive-admission`, a worker timeout, an exhausted delivery lock wait or two consecutive verified replies taking at least 750 ms each can halve the active limit to a minimum of four. The [controller](admission.go) times the worker call, excluding uploads and the wait for storage readiness.

Eight consecutive verified replies within 125 ms each can restore one slot. Changes are at least a second apart. A gap over two seconds breaks a streak. Existing requests finish, and waiting callers keep their place. Watch for `admission changed` in the gateway log and compare HTTP 429s with queue age.

If a worker reports a database connection failure, startup, shutdown or a failed primary or standby check, the [gateway](storage_gate.go) pauses new submissions. One admitted request at a time runs the read-only startup check without sending the review body. The first check can run after 150 ms. Further failures increase the interval to 300, 600 and finally 750 ms. A successful check lets one review through. Only a verified receipt restores normal concurrency.

On a replicated store, a read-only readiness check can retry once after a connection failure or during database startup. If both connection attempts time out, the worker can try a third time. Before each retry it waits 150 ms and checks that the configured pair is unchanged. A failed role or replication check ends the attempt. These rules apply to preflight, warmup and recovery probes.

Waiting requests keep their slots. The gateway allows 3.5 seconds for storage recovery by default, measured from the start of admission. Set `-storage-wait` to a positive duration up to nine seconds. Admission, recovery and delivery share a 13-second deadline. A request that spends nine seconds waiting has at most four seconds left for the worker.

With grouped writes, the gateway checks for a storage failure again as each group leaves the queue. If an earlier group reported an outage, the gateway can wait once, check the grant again and dispatch the unsent review. The gateway can also repeat a failed read-only standby check once. Both paths keep the original admission slot and deadline. A request that already waited gets no second wait. The sender handles connection failures and uncertain writes by retrying with the same ID and bytes.

After a wait, the gateway rechecks the certificate and grant. An expired storage wait returns HTTP 503. A full admission queue still returns HTTP 429. A gateway restart can interrupt a waiting caller without a reply. Compare all three outcomes when [testing a longer wait](load/results.md#failover).

The listener accepts a loopback or private IP literal. Restrict routing and firewall access to approved networks. Terminate TLS at the gateway so it sees the actual client certificate. The service uses HTTP/2 and TLS 1.3. It rechecks the client chain and enrollment on each stream. The [Go TLS configuration](https://pkg.go.dev/crypto/tls#Config) and [request checks](server.go) define the authentication boundary.

### Commit waiting reviews together

If the receiver spends most of its time waiting for writes, [compare delivery times](load/README.md#receiver-commits) with `-commit-groups`. This option uses one worker per gateway. Set `-warm-workers` to zero or one. By default the worker takes the oldest waiting reviews as soon as it is free. A group can contain up to eight requests and 1 MiB of combined bodies.

To limit how many reviews share one uncertain write, set `-commit-limit 4` with `-commit-groups`. The limit accepts one to eight reviews per gateway transaction. A smaller group can require more disk syncs for the same traffic. Admission still allows eight active requests per gateway. A disconnect can affect both gateways and interrupt replies to earlier commits.

If the worker alternates between single reviews and large groups, try `-commit-wait 5ms`. This gives callers taking over released slots time to join the next write. The wait also adds latency when traffic is light. It ends early when the group fills or the next review needs a separate group. New arrivals never reset the timer. The maximum is 25 ms.

The nine-second worker budget includes queue time and the wait to fill a group. The earliest deadline applies to the group. The gateway starts a separate group if adding the next request would put the deadlines more than one second apart.

A `queue_timeout` means the request expired before dispatch. A `worker_timeout` means the worker budget expired during dispatch or execution. Both return HTTP 503. A single stalled worker can cause both outcomes. Retain the original ID and bytes for every unconfirmed request.

The receiver validates each submission separately. PostgreSQL looks up the group's delivery IDs in one query. The worker releases the read snapshot before opening registers or waiting for a writer. Invalid requests and existing receipts stay outside the write transaction.

Inside the transaction the worker rechecks each grant and looks up each ID again. A repeated ID sees the earlier decision in that group. A rollback leaves every new review unconfirmed. On a synchronous pair, the worker verifies each committed receipt against the standby before returning it.

For a 503 during [sudden isolation](load/results.md#sudden-isolation), check the gateway log. The cause identifies the last stage the worker reached. A lost connection during commit can leave a durable receipt. Retry the original ID and bytes even if the first response never arrived.

| Cause | Where the worker lost the connection |
| --- | --- |
| `connection_lookup` | During the group's read-only lookup |
| `connection_prewrite` | While opening the write transaction, taking the lock or checking the pair |
| `connection_write` | While processing reviews inside the transaction |
| `connection_commit` | While finishing the transaction, before a successful commit reply |
| `connection_verify` | A connection was unavailable when checking a new or existing receipt |

If the PostgreSQL standby fails its readiness check, the next step depends on when replay paused.

- **Before the first write**, the worker waits only after PostgreSQL rolls back and releases the delivery lock. A fresh transaction checks the roles, grant and delivery ID again.
- **After commit**, the worker reads the receipt again on both original connections. Each read checks the database role and replication state. After a wait the worker rechecks the grant and database configuration before releasing the receipt.

Both paths share a retry cutoff 7.5 seconds after group processing starts. The nine-second worker deadline still applies.

The review stays unconfirmed if a row is missing, the rows differ or a connection breaks. The worker never repeats the write during verification. Retry with the original ID and bytes. Keep separate trust domains on separate services and stores.

## Submit once and inspect

Use the sender's own identity directory. Preserve the message ID and exact bytes until a receipt arrives. The example assumes a certificate valid for the loopback IP and a private copy of the fixture.

```sh
install -m 600 fixtures/matched.json private/batch.json
private/gateway submit -identity "$PWD/private/client" \
  -to https://127.0.0.1:8443 -id "$message" -batch private/batch.json
```

The endpoint accepts `POST /v1/reviews` with `Content-Type: application/json`, a known content length and one `Idempotency-Key` header. The body contains one complete batch of at most 1 MiB and 2,048 records. Compression, trailers, URL parameters and remote registers are unsupported.

![After a lost 201 response, the sender retries the same ID and bytes. The gateway returns the original receipt with status 200.](../docs/diagrams/retry.svg)

| HTTP | Interpretation | Action |
| --- | --- | --- |
| 201 | First commit | Preserve the message ID and receipt. |
| 200 | Identical retry | Use the original receipt. |
| 403 | Enrollment, scope or independent approval unavailable | Check the operator's grant and register. |
| 409 | This partner used the ID for different bytes | Investigate. Never change the ID automatically. |
| 400, 404, 405, 411, 413, 415, 422 | Invalid route, framing, batch or evidence | Correct the input before another attempt. |
| 429, 503 | Admission limit or receiver unavailable | Back off. Verify service health if failures continue. |

The client checks the echoed ID and receipt format and follows no redirects. The `submit` command makes up to six attempts within 40 seconds, with a 17-second limit per attempt. After an uncertain delivery or transient response, the minimum delay starts at 200 ms and doubles after each failure. The client adds a random delay to spread retries across callers.

The gateway asks clients to wait at least one second on HTTP 429 and 503. Consecutive 429 replies with that header raise the admission delay to two seconds and then four, plus jitter. The longer of the admission and transport delays applies. If the fifth attempt returns 429 with that header, the client reserves 17 seconds for the last attempt when time permits. It spreads that retry over the final third of the spare time, subject to the existing minimum delay. An unsupported `Retry-After` stops automatic retries.

### Submit from a retained source

If your application already stores the original ID and bytes, run one stream per client identity. Each line uses the [grouped queue input format](#stream-reviews-into-a-grouped-queue). The client writes one JSON receipt to standard output before sending the next review.

```sh
private/gateway submit -identity "$PWD/private/client" \
  -to https://127.0.0.1:8443 -stream < private/reviews.ndjson
```

Keep the source until your application saves the matching receipt. The stream can buffer input and stops at the first invalid line, delivery failure or output error. It has no local journal. The 40-second budget applies to each delivery. Include time waiting upstream when measuring [end-to-end latency](load/results.md#direct-submissions).

After recovery, replay only unconfirmed entries at a controlled rate. A 200 recovers an existing receipt and a 201 records a new delivery. Investigate a 409 before sending more evidence under that ID. Use `outbox` below to retain pending reviews across restarts.

On the receiver, use the returned receipt to look up the initial assessment. Run the conflict listing to find later changes affecting its review ID.

```sh
"$python" -I -B -m inventory_core.receiver inspect "$state" --receipt "$receipt"
"$python" -I -B -m inventory_core.receiver conflicts "$state"
```

The conflict command exits 1 when it finds issues. A retry always returns the original storage receipt. It cannot erase a void or refresh a historical verdict.

## Queue a review for durable delivery

Use a separate private directory for each sender and receiver. Keep the queue outside the checkout on encrypted local storage. A pending record contains the original evidence, including movement identifiers that anyone with file access can decode. Files use owner-only permissions. The checksum detects accidental damage, so the operator must still protect the directory from replacement, tampering and rollback.

Create the queue once. The parent must already exist. The queue binds the HTTPS origin and client leaf certificate without copying a private key.

```sh
queue="$HOME/.inventory-sender-queue"
origin=https://127.0.0.1:8443
client="$PWD/private/client"
private/gateway outbox init -dir "$queue" -identity "$client" -to "$origin"
private/gateway outbox enqueue -dir "$queue" -id "$message" -batch private/batch.json
```

Wait for a successful enqueue before releasing the upstream copy. If the process stops before that result, repeat the same ID and exact bytes. Keep the source evidence in the authorized archive even after delivery.

Each queue accepts up to 16 unconfirmed reviews by default. Set `-max-pending` from 8 through 4,096 at initialization. Pending and held reviews share the limit. The default bounds their combined payload at 16 MiB. Reserve additional space for encoding, receipts, database pages and temporary files.

If an `enqueue` or `enqueue-group` request would exceed the limit, the producer exits with status 75. It inserts no part of the refused group. Retain the input, let the queue drain and retry the original IDs and bytes. An exact replay consumes no new slot. A conflicting ID still fails even when the queue is full.

Stop old producers and consumers before upgrading. Older queues inherit the default limit and retain every existing review. An oversized queue can drain and answer retries. New queues and rotated routes store the limit in a format older binaries cannot read.

Run one consumer per queue under a supervisor. Start conservatively and budget the combined rate of all senders. Each consumer sends one request at a time and closes an idle HTTP/2 connection after two seconds to free the listener slot. Producers can enqueue while a delivery waits for a reply.

```sh
private/gateway outbox drain -dir "$queue" -identity "$client" \
  -to "$origin" -rate 20 -watch
```

For a planned stop, start the watcher with `-finish-current`. On SIGTERM or SIGINT it stops taking new work and lets the active request finish within its original 17-second budget. Allow extra time to save the outcome. Without this flag, the signal cancels the request. A clean exit can still leave pending or held entries. Check the queue before retiring a sender.

Treat `-rate` as a ceiling per consumer. Allow for retries when comparing the combined rate with the receiver's measured capacity. With `-start-rate 1 -rate 4`, a consumer begins at one attempt per second. With queued work, one verified reply raises the rate to two. Two more raise it to three and three more bring it to four. A retryable failure halves the rate, rounding down to at least one. After a gap over two seconds, the next reply resets the rate to at most the starting rate before counting toward recovery. The [sender](pace.go) still observes retry deadlines. Without `-start-rate`, pacing stays fixed.

Omit `-watch` for one pass through the directory. A single pass returns a nonzero status if it sees outstanding or held work. A grouped watcher scans again immediately if it clears a full batch or sees more entries when it saves the last receipt. The next send still respects the rate limit. When the queue empties, the watcher polls every 40 ms for one second, then returns to 250 ms. Pending or held work restores the slower cadence. File queues always use 250 ms. A one-shot drain attempts each eligible ID once. A transport failure or transient response saves a jittered retry time on disk and slows the route. Delays start at 200 ms and grow to under 52 seconds. An interrupted send can reach the receiver before the queue records its reply. After restart the receiver returns the original receipt for matching bytes.

A grouped watcher tracks up to 16 refused or interrupted sends. After a verified reply, it can retry several IDs before finishing the batch. It checks each saved retry time separately and keeps later IDs for the next verified reply. With a single refusal it normally waits for the end of the batch. Each retry requires a fresh journal read and respects the [route pause](recovery.md#route-around-a-gateway-outage). The watcher retries an ID at most once per pass.

With [`-advance`](#resume-a-retained-source), the consumer starts each scan with pending entries from the next eight source lines after the checkpoint. A random message ID can otherwise sort behind much newer work. One gap can block the producer, so a watcher in this mode revisits even a single eligible ID after a verified reply. After a restart, it can send later lines while a saved retry deadline runs down. The checkpoint still stops at the first missing receipt.

```sh
private/gateway outbox status -dir "$queue"
private/gateway outbox show -dir "$queue" -id "$message"
```

Status reports pending and held counts, the oldest pending enqueue time in Unix milliseconds, `max_pending` and `available`. A concurrent producer can use a slot between this snapshot and your next write. Only a successful enqueue confirms acceptance.

Track the age of the oldest unacknowledged input at each source. A short queue can hide a [long wait before enqueue](load/README.md#sustained-overload). If arrivals keep exceeding verified deliveries, slow the source or add delivery capacity before its retained input fills the disk.

| State | Operator action |
| --- | --- |
| `pending` | Monitor queue age and free space. Restart the consumer after an outage. |
| `held` | Investigate a permanent refusal or invalid acknowledgment. After correcting the cause, use `private/gateway outbox retry -dir "$queue" -id "$message"` to release the original bytes. Resolve ID conflicts with the receiver. |
| `confirmed` | Preserve the receipt. The sender keeps the ID, digest and acknowledgment, then removes the queued body. |

In a file queue, a successful delivery syncs the receipt and its directory before unlinking the pending record. If both files survive a crash, the matching receipt wins. The queue fails closed on damaged entries. Reserve disk space for the backlog, retained receipts and temporary writes. On a storage error, stop intake, preserve the source copy and repair the queue before retrying. Never infer success from a missing file. A stopped producer can leave a private `.stage-` file that was never accepted into the queue.

### Commit a group

A running process checks that the grouped journal is still the file it opened. If you restore a backup, stop both producer and consumer, reconcile receipts against the original source and reopen the queue. File identity cannot detect a rollback within the same file.

Create a new queue with `-grouped` to store multiple entries in one local transaction. The existing `enqueue` command still accepts one entry. Separate invocations commit separately. To share a commit, supply a single private manifest to `enqueue-group`. A file queue cannot accept groups. Drain existing queues before retiring them and retain their receipts.

```sh
queue="$HOME/.inventory-grouped"
private/gateway outbox init -grouped -dir "$queue" -identity "$client" -to "$origin"
private/gateway outbox enqueue-group -dir "$queue" -batch private/group.json
```

The manifest is a JSON array of one to eight objects. Each has exactly two fields. Give `message_id` a distinct delivery UUID and `body` the standard padded base64 encoding of the original bytes, without line breaks. Limit each decoded review to 1 MiB, the group to 4 MiB decoded and the manifest to 6 MiB. The manifest itself contains private evidence. Protect and dispose of it according to the same retention policy as the source.

A conflicting ID aborts the local transaction. If the enqueue result is uncertain, replay the entire original manifest. Producers remain responsible for every buffered item until commit succeeds. Replaying the same bytes retrieves the same receipt. Queue order does not imply execution order.

The consumer saves up to eight outcomes together. It saves them on failure or before another send would leave the oldest reply waiting at least 250 ms. An outstanding request can still delay that write. Use `outbox drain -flush-after` with a value from `1ms` to `1s` to change the threshold. A longer interval can reduce disk writes under load. It also leaves more replies to recover by replay after a crash. The consumer never waits for another review to fill a batch.

A grouped consumer lists pending IDs and reads ahead by up to 64 records or 512 KiB of encoded input. If a record exceeds the remaining space, the consumer completes the current batch in one additional transaction. Large records still need space for a batch of up to eight bodies. The ID list grows with the backlog. Decoding holds the local lock, which the consumer releases before any network wait. Each saved result still has to match the current entry on disk.

For large records in the standard queue format, the [reader](outbox.go) checks the envelope checksum, verifies that the metadata re-encodes exactly and decodes the body with strict base64. It compares the decoded bytes with their stored digest before use. Other formats go through the original JSON decoder. The [compatibility tests](envelope_test.go) compare the optimized path against Go’s standard library.

The grouped store removes a pending body from the active records when it writes the receipt. Old pages and backups may retain bytes. Use encrypted storage, protect the whole directory, and stop producers and consumers before taking a filesystem copy. Losing the database loses local delivery history. Never rebuild a missing queue from an empty file.

### Stream reviews into a grouped queue

For a long-lived producer, write one manifest **object** per line and end every line with a newline. Use a private pipe or an owner-only input file. Each response line is a JSON array of locally committed entries, without the bodies. A queued entry still needs the consumer.

```sh
private/gateway outbox ingest -dir "$queue" -wait 500ms < private/reviews.ndjson
```

The timer starts with the first row. The producer collects up to eight rows or stops earlier at the end of the stream. Set `-wait` from 1 ms to one second. The default is 500 ms. The producer splits the collected rows into separate commits at a repeated ID or before exceeding 4 MiB.

Add `-capacity-wait 5s` to retry a group when the queue lacks space. The producer releases the journal lock between attempts. If the first delay would consume the budget and at least 2 ms remain, it schedules one retry three quarters of the way through the remaining time. The maximum retry budget is one minute. Waiting for a lock or finishing a write can extend the elapsed time.

Use `-window 4` to stop this stream from adding new reviews when the queue already has four unconfirmed entries, including holds. The window can range from one through the queue limit. Other producers retain their own limits. When space is tight, the stream commits the first rows that fit. All parts of the collected batch share one retry budget. The producer can exit with status 75 after committing part of that batch. Each complete output line identifies one committed group.

When the queue is full, a windowed producer records the journal’s modification time under the queue lock. For retry delays of at least 100 ms, it checks for changes every 25–50 ms. This catches receipts saved between unlocking and sleeping. A change prompts another capacity check under lock. If the timestamp stays the same or the lookup fails, the regular retry still applies.

With `-source-id` and `-window`, several receipts can free slots in quick succession. If only part of a batch fits and at least 400 ms of the capacity budget remains, the producer allows up to 200 ms for the rest to fit. It then accepts as many rows as it can. Each batch gets one such pause within its original deadline.

The producer limits decoded input awaiting acknowledgment to eight rows or the window size, whichever is smaller. The pipe can hold more bytes. Read responses while writing input so a full output pipe cannot stall both processes. Give independent sources separate queues and feeds. Restart each stalled producer from its last complete acknowledgment. Use the [restart drill](load/README.md#producer-restarts) to check the time budget under load.

Retain each input until a complete output line confirms its ID and digest. An incomplete input line, storage error or conflicting ID stops ingestion. Earlier groups can already be durable. Replay uncertain submissions with the original keys. To commit a specific group atomically, supply the entire manifest to `enqueue-group`.

After a 503, `outbox show` keeps the number of saved 503 replies in `unavailable_attempts`. The count survives later 429s, connection failures and restarts. A confirmed entry can have a nonzero count. Check its receipt and final `http_status` to see whether the receiver created the review (201) or returned an existing receipt (200). Older journals and attempts interrupted before a save can have gaps in the count.

After delivery, `outbox show` includes `receipt_unix_us` for new confirmations. It records when the sender observed the successful reply, before the confirmation was persisted. The optional `final_attempt_us` field measures the last successful HTTP attempt, including receipt validation. Older records can lack both fields.

For a private investigation, add `-timings` to `outbox drain`. It writes one JSON record per completed sender operation to standard error. Redirect it to a protected, fast sink. An unread pipe can delay the sender. The samples contain a phase, an end timestamp and elapsed microseconds. Each completed POST also records one of five outcomes. These distinguish verified receipts, HTTP 429, HTTP 503, retryable attempts with no status, and all other failures. If the previous saved status for that same ID was 503, `after_503` distinguishes a new receipt from a replay or another failure. The samples can reveal traffic patterns. Preserve the normal outbox and receipt checks even when collecting diagnostics.

If the queue fills, run `outbox ingest` with `-timings` as well. Its [producer timings](load/README.md#reading-the-checkpoint-report) separate waits for space from the time to open and commit the journal. Read standard error continuously and keep it private. Use the replies on standard output to track accepted rows.

### Resume a retained source

Use a dedicated grouped queue when a producer might restart without its last output. Save the original newline-delimited file durably before offering the reviews. Assign the file a stable, nonzero lowercase UUID. Give each line a distinct delivery ID.

Initialize the queue once. Run the [consumer](#queue-a-review-for-durable-delivery) separately with the same queue, identity and origin.

```sh
queue="$HOME/.inventory-north"
source_id=97d1bd55-773e-44d7-b622-6b2d3d6aa946
private/gateway outbox init -grouped -dir "$queue" -source-id "$source_id" \
  -identity "$client" -to "$origin"
```

To keep the queue on a different filesystem from the input, add `-separate-from "$PWD/private"` to `outbox init` above. Use the absolute path of the private source directory (mode `0700`). Redirect a private file on that filesystem into `ingest`. If you use a pipe, the producer must verify where it saved the original file.

The queue records the directory path and inode. Opening it requires that directory and a journal on a different filesystem. While running, the sender checks for replacement before a new delivery. Keep parent directories under your control. Inode reuse, restored copies and volumes sharing a physical disk limit what this check can detect.

On every restart, including after exit 75, give the producer the same file **from the first byte**. It checks the saved length and SHA-256 digest through the last committed newline before accepting new lines. Append only. Even a change in whitespace in that prefix stops the import.

```sh
private/gateway outbox ingest -dir "$queue" -source-id "$source_id" \
  -window 4 -capacity-wait 45s < private/reviews.ndjson
private/gateway outbox checkpoint -dir "$queue"
```

The journal commits the source position and queued reviews together. Output lists only new entries, each with its `source_line`. The checkpoint reports two line numbers, both starting at zero for an empty queue.

| Field | What it covers |
| --- | --- |
| `enqueued_through` | Every line through this one has reached the local journal. `prefix_bytes` and `prefix_sha256` cover those original bytes. |
| `confirmed_through` | Every line through this one has a saved receipt. If lines 1 and 2 are confirmed and line 3 is held, a receipt for line 4 leaves this at 2. |

For progress during delivery, poll a new source queue with this command.

```sh
private/gateway outbox checkpoint -dir "$queue" -advance
```

Each call checks the previous boundary receipt at `checked_after`, then examines up to 128 more lines. It saves progress through consecutive receipts and stops at the first gap. If `page_full` is true, poll again to examine the next page. A false value can also mean a review is still pending. Older source queues support only the full check.

If line 3 stalls, later receipts free slots in the pending window. To limit how far the producer can go past that gap, add `-max-ahead 12` to the `ingest` command on every start. With two consecutive receipts saved in the checkpoint, the producer can queue through line 14. Line 15 waits for the checkpoint to move.

Use an indexed source queue and set `-window` explicitly. Set `-max-ahead` at least as high as the window and at most 4096. Omitting it or setting it to zero disables this extra limit. Advance the saved position by polling or using the receipt stream below. A full check alone leaves that position unchanged. If the capacity wait expires, the producer exits with status 75. Retain the file and check for a stalled poll or a missing receipt before restarting.

For frequent polling on an indexed source queue, add `-advance` to `outbox drain`. The consumer saves each group of receipts and checks up to 128 consecutive lines in the same transaction. If an earlier receipt is missing, the consumer saves later receipts and stops advancing at the gap. A damaged checkpoint aborts the entire write.

If you poll with `checkpoint -advance`, the consumer can move `checked_after` beyond the position you last observed. An idle poll still verifies the boundary and syncs the journal. In a [paired test](load/results.md#checkpoint-frequency), only the default mode met the recovery target. Compare [writes and latency](load/README.md#reading-the-checkpoint-report) on your storage before enabling this option.

#### Receipt stream

If your producer waits for each checkpoint, have the consumer report progress directly. On an indexed queue, start one watcher and read its standard output continuously.

```sh
private/gateway outbox drain -dir "$queue" -identity "$client" \
  -to "$origin" -watch -advance -emit-checkpoints
```

The watcher replaces progress counts with one JSON line per checkpoint. It syncs the starting position and reports it even when the queue is empty. The watcher reports subsequent advances once the journal commits them. A full page triggers another bounded check. A slow reader can stall the watcher while it writes the next line. The watcher releases the journal lock before writing.

Check the source ID and use `confirmed_through` as an absolute position. For a 12-line window, a value of 40 lets you offer lines through 52. Seeing 40 again after a restart grants no extra space. Discard a partial output line and restart the watcher on the same queue. Keep the original file until the full audit succeeds.

If progress stops, check the first line after `confirmed_through`. If it falls beyond `enqueued_through`, check the producer and resume from the original file. Otherwise, use [`outbox show`](#queue-a-review-for-durable-delivery) with that line’s message ID. A missing reply can leave the review pending even after the receiver saved it.

**Before releasing a file**, run `outbox checkpoint` without `-advance`. Verify both positions equal the file’s line count, compare its byte count and SHA-256 digest and retain the receipts. The full check can detect damage behind the polling position. It reads the whole journal under lock, as does a producer restart. Split long imports into files with separate queues and source IDs.

After a restore, compare the queue with the original evidence before resuming. An older copy can pass its own checks.

### Renew the sender certificate

Verify with the operator that the replacement certificate is enrolled under the same partner UUID and scope. Stop the consumer, keep the same origin, and use the previous leaf's lowercase SHA-256 fingerprint. This operation changes the active certificate binding without rewriting delivery history. Restart the consumer with the replacement identity.

```sh
private/gateway outbox rotate -dir "$queue" -to "$origin" \
  -previous "$previous_fingerprint" -identity "$PWD/private/next-client"
```

## Operate and recover

- **Rotation.** Stage a new client grant under the new fingerprint with the same partner UUID and scope. Verify a retry, then remove the old grant. Replace server certificate files as a unit and send SIGHUP. A failed reload retains the previous configuration. Check the logs. Revocation blocks subsequent requests. Drain active work if immediate isolation is required.
- **Capacity.** The server caps accepted sockets at 64, concurrent HTTP/2 streams at eight per connection, active submissions at eight globally and two per certificate. SQLite serializes writers. Measure response times, storage latency and refusals on the target host before setting a service objective.
- **Workers.** By default the gateway runs up to eight isolated Python processes. Each handles one submission at a time with a nine-second budget. [Group commits](#commit-waiting-reviews-together) share a transaction across waiting submissions. Workers read the current grant and key for each request and the register for each new review. A worker handles at most 256 submissions. The gateway retires it early if the next group would cross that limit or a reply fails validation.
- **Monitoring.** Gateway logs contain status, elapsed time, a fixed failure category and the count of internal transaction retries. A worker that encountered a delivery lock timeout also reports counts by lock mode, even if the review succeeded. The client never receives that category. Keep the logs private. Monitor repeated refusals, overload, storage pressure, certificate expiry and unresolved conflicts. The gateway does not expose a public diagnostics endpoint.
- **Shutdown.** SIGTERM and SIGINT stop admission and allow up to 22 seconds for shutdown. On abrupt exit, SQLite recovers unfinished transactions when the existing database reopens. The service refuses to recreate a missing database.
- **Recovery.** Use encrypted local storage, a consistent backup of the selected database and separately protected key backups. Restore and check the database before admitting traffic. Reconcile deliveries since the backup with retained receipts and source evidence. Restoring an older valid database can lose later retry history. Avoid multiple independent writable copies.

The [local outage drill](load/README.md) runs two gateways, three databases and a separate fencing process on one host. Operators must provide independent fencing and promotion authority in a distributed deployment.
