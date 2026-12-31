# Recovering a replicated receiver

A sender can retry through another gateway without changing its HTTPS origin or delivery ID. A database promotion is an operator decision. The receiver refuses a receipt if it cannot confirm the same delivery on the configured primary and its synchronous standby.

The [local drill](load/README.md) cuts the connection to a running primary. All nodes share one host. Verify recovery on independent hosts and storage before deployment.

## Deployment decision

Choose a maximum confirmation delay, a recovery deadline and a peak arrival rate for the warehouse before testing. Measure from the scheduled scan through the saved receipt. Include work still in source files. A successful replay can recover every review after the deadline has passed.

Rehearse a [primary replacement](#replace-a-failed-primary) on independent test hosts with the storage and fencing mechanism you intend to deploy. Keep synthetic arrivals running through the cut and verify that the fence blocks a restart of the old writer. Stop if it can accept writes, if a confirmed receipt is absent from the candidate or if the new pair disagrees. Restore a backup separately and reconcile the source files, review outcomes and receipts.

Repeat under the busiest expected maintenance schedule. Require the agreed latency and recovery targets on each run. The [local results](load/results.md#wal-and-maintenance) cover one host and one SSD. They leave independent fencing, power loss and restore time unverified.

## Plan for a storage stall

Give the sender journals, primary and synchronous standby independent durable storage. Separate directories on the same volume can still contend for writes. Check the physical storage behind virtual disks. Test write-cache behavior against [PostgreSQL's durability guidance](https://www.postgresql.org/docs/16/wal-reliability.html). Preserve fsync, full-page writes, data checksums and synchronous replay. A volatile volume is only suitable for a disposable diagnostic.

Measure the oldest pending review and time to a validated receipt from scheduled arrival. Compare sender commit times with the primary's WAL write time and the standby's reported write, flush and replay positions. A sustained gap between flush and replay warrants checking the standby's CPU, data-file I/O, replay pause state and conflicting read queries. A widening queue after replay resumes means the system has yet to catch up. Check both gateways for refusals and wait for the backlog to drain before raising the admission rate.

Ordinary writers can proceed alongside most retries. The [last database attempt](../tests/test_postgres.py) can still block them after four serialization failures. Drain workers before upgrading both gateways.

## Where a receipt lives

| Component | State that must survive |
| --- | --- |
| Sender | Pending bytes, original IDs, outbox binding, confirmed receipts and upstream archive |
| Both gateways | Same claims key, partner grants, registers and application revision. Separate private TLS keys |
| Primary | The authoritative review and receipt tables, committed together |
| Designated standby | A physical copy with WAL replay enabled. This is the only promotion candidate |
| Cascading standby | A follower of the candidate that can become the new synchronous standby |

Use a dedicated PostgreSQL cluster and a common trust domain for the two gateways. PostgreSQL replication does not copy files from the gateways. Stage grants and registers on both before accepting a submission. Coordinate revocation across both. Keep the claims key and trust material in a separately protected recovery system. Never run two consumers on independent copies of the same queue.

## Configure the pair

The database administrator provisions physical streaming replication. Use PostgreSQL 16 with data checksums, fsync, durable storage and enough WAL retention for the expected outage. Follow the [streaming replication guide](https://www.postgresql.org/docs/16/warm-standby.html) and monitor retained WAL, free space, replay delay and sender connectivity. Use an independently recoverable backup. Replication also copies application mistakes.

In the example the primary is `alpha`, its direct standby is `bravo` and the cascading standby is `charlie`. Assign each server a different `cluster_name` and TLS certificate. Set the primary's `synchronous_standby_names` to the single bare name `bravo`. Configure `bravo` with `charlie` as its designated standby for use after promotion. The cascading link can lag before promotion. Never promote that third node in place of the designated candidate on the strength of this test.

For each replication link, use the downstream node name as the replication role and application name. In `primary_conninfo`, set `host` to the upstream certificate name, `hostaddr` to its private address and `port` to its real port. Require TLS 1.3, a trusted CA and [full hostname verification](https://www.postgresql.org/docs/16/libpq-ssl.html). Restrict `pg_hba.conf` to the expected addresses and certificate identities. The test's [provisioner](../tests/cluster.py) illustrates these settings for loopback only.

Run [replication.sql](replication.sql) once as the administrator of a **fresh dedicated database** with the `reviewer` login already created. Change its two grants if using another service role. The script creates a monitoring role without login rights. The application can query a boolean function about the current pair. It needs no replication, superuser or general statistics privilege. Allow schema creation for initialization. Restrict access to the receiver schema, driver credentials and service account.

Install the [PostgreSQL extra](README.md#use-postgresql) and use a recent libpq that supports the connection parameters in [replication.py](../inventory_core/replication.py). The drill used libpq 18. Use a private directory containing `ca.pem`, `cert.pem` and `key.pem` for each gateway's database client. Use directory mode 0700 and file mode 0600. The database server must request and verify the client certificate. Use a clean environment without PG-prefixed variables. The worker connects to literal private or loopback addresses and verifies the configured node names against the certificates.

Create an owner-only `postgres.json` in each receiver state directory before initialization. Replace the addresses and system identifier with the values independently verified by the administrator. A physical replica shares its primary's system identifier.

```json
{
  "database": "reviews",
  "user": "reviewer",
  "system_id": "7412345678901234567",
  "identity": "/srv/reviews/db-client",
  "primary": {"name": "alpha", "address": "10.0.1.10", "port": 5432},
  "standby": {"name": "bravo", "address": "10.0.2.10", "port": 5432}
}
```

Run `inventory_core.receiver init` once for a new store, then `inventory_core.receiver check` at both gateways. The receiver checks database role, system identifier, peer status and replay state. A write requests `remote_apply`. After the transaction, both connections must return the same entire delivery row. This also applies to a retry and a conflicting ID. A replication wait can be canceled after a local commit. On uncertainty the gateway returns HTTP 503 or the client sees a transport failure. Retain the same ID and bytes.

Budget up to eight workers per gateway. Each can hold one connection to each node. Reserve additional capacity for preflight, administration, WAL senders and rolling restarts. Use `serve -warm-workers 4` to initialize and check four workers before listening. The default starts workers on demand.

## Route around a gateway outage

Issue each gateway a certificate valid for the same service name. Use the same origin when initializing and draining the outbox. The optional address list replaces only the TCP destination. TLS still verifies the original host. Each address must be a private or loopback IP with a port.

```sh
private/gateway outbox drain -dir "$queue" -identity "$client" \
  -to https://reviews.internal:8443 \
  -routes 10.0.1.20:8443,10.0.2.20:8443 -watch
```

The sender tries the next address on a retryable transport failure or a retryable 502, 503 or 504. A 429 preserves the route and its delay. An identity verification error, a permanent refusal or an invalid acknowledgment holds the item for investigation. The sender makes one attempt at a time. It never follows a redirect to a different origin. A one-shot `submit` accepts the same route list.

The outbox slows the entire route when the same transient status repeats across deliveries. This applies to 429, 502, 503 and 504. The first pause respects the server's one-second minimum when supplied. For the second response the consumer waits between 1 and 1.5 seconds, then between 1.5 and 2 seconds for subsequent responses. The sender measures each pause from the reply, including time spent syncing the result. The intervals include jitter. Changing the delivery ID or destination between these responses does not reset the counter. Any other outcome resets it. Restarting the consumer resets the route counter but leaves each delivery's deadline on disk.

Repeated transport failures with no HTTP status have their own pause. It starts at 200 ms, grows to 400–800 ms on the second failure and then stays between 800 and 1,600 ms. A response resets this counter. The sender still honors the later of its pacing limit and each entry’s saved retry time. The [gateway](README.md) separately limits probes while its database is unavailable.

With `-watch` and a positive `-start-rate`, the sender distinguishes a connection that closes during TLS negotiation from a lost HTTP reply. If the transport reports a close or reset during the handshake and never acquired a connection, the next delay for that ID tops out at 3.2 to 6.4 seconds. The route pause and rate limit still apply. A prolonged handshake outage can generate more connection attempts. An ambiguous send keeps the usual backoff, which can reach 51.2 seconds.

Distribute the first address across senders. After a failure on the preferred address, each sender normally waits a randomized 12.8 to 25.6 seconds before a successful fallback reply can return the next delivery to that address. If that return fails, the delay rises to 25.6 to 51.2 seconds. A successful preferred delivery resets it.

When failures have moved a sender through every address since its last verified reply, many queues can land on the same gateway. The first fallback success then shortens any remaining delay to at most a randomly selected 400–800 ms. A subsequent success after the delay returns the sender to its preferred address. The next ordinary delivery tests that route and can still fail if the preferred gateway remains offline.

## Replace a failed primary

Promotion requires a verified fence, a designated candidate and a comparison of confirmed receipts. Elapsed time alone cannot authorize the switch.

![After the operator fences alpha and checks bravo, bravo becomes primary and charlie becomes its synchronous standby.](../docs/diagrams/promotion.svg)

1. Stop admission on the failed route. Preserve the sender queues. Establish that the former writer cannot accept writes or restart in isolation. Use an independent fencing mechanism. [PostgreSQL's failover guidance](https://www.postgresql.org/docs/16/warm-standby-failover.html) explains why this matters. If fencing is uncertain, leave the service unavailable.
2. Verify the designated standby's cluster identity, timeline and received WAL. Wait for replay through the last received position. Compare retained receipts with the candidate **before** permitting retries. A deterministic receipt can be recreated by replay and conceal an earlier loss. If a confirmed receipt is missing, stop and investigate.
3. Promote only the designated standby. Confirm the cascading standby follows the new timeline and is streaming synchronously from the promoted writer. Keep admission closed until the pair can confirm the same history.
4. Replace the two endpoint records on each gateway while stopped. Keep the system identifier, database, grants and claims key unchanged. Run the receiver check, restart both gateways, and verify an existing receipt and a new controlled delivery. SIGHUP reloads gateway certificates only.
5. Drain retained entries with bounded rates. Compare the final receipt set and operator conflicts with the source archive. Rebuild or rewind the former primary against the current timeline before allowing it back as a follower. Never simply restart it as a writer.

## How the local fence works

In the partition drill the [lab supervisor](../tests/cluster.py) routes connections to the original primary through a [loopback relay](../tests/link.py). The relay can hold either direction of the standby's encrypted stream or disconnect all clients and refuse new connections. A separate Unix socket lets the test verify that the isolated primary is still running. Losing contact alone leaves the candidate in recovery.

For a planned handoff, the lab first closes the client routes and keeps only the original synchronous replication connection. After the last application session exits, the writer commits a marker. Both followers must replay it. The lab then closes the remaining connection and checks that the WAL sender has exited. Fencing, receipt comparison and the promotion checks still apply. A lost replication link rules out this procedure.

After an abrupt disconnect, the [optional reconnect drill](load/README.md#recovery-during-sustained-arrivals) checks whether the standby received more log bytes than it replayed. If so, the lab checks the identity of the running primary and verifies that no application sessions remain. Only the standby reconnects. Both followers must replay a new marker before the lab disconnects the standby again. A failed reconnect blocks promotion even if the byte gap later closes. The lab never reconnects to a fenced writer.

If a replay check times out, keep admission closed. Compare the [received and replayed positions](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-RECOVERY-CONTROL) in the error with the target, when available. A disconnected standby can hold part of a record even with replay enabled. Preserve both log histories. A small gap alone cannot establish that the missing bytes are safe to discard.

The [fencing controller](../tests/fence.py) runs in a separate process in this drill. The supervisor starts it before the outage and uses a private pipe outside the relay. Each request carries a fresh nonce. The controller accepts no target from the pipe. It verifies the database system ID, directory identity, process ID, start time and port captured at startup. A mismatch, stale response, timeout or controller loss blocks promotion. The shorter handoff and endurance drills run the same storage checks inside the supervisor.

The controller stops the old postmaster and waits for exit. It reserves the old loopback address and closes incoming connections. It moves the lab's data directory, removes its access bits and writes a synchronized marker in its place. The marker binds the cluster ID to the original device and inode. An open directory descriptor lets the controller verify the detached copy.

Before and after promotion the controller tries to start the real PostgreSQL binary against each stale path. A restart must fail because the directory is inaccessible. The controller verifies the listener, marker and detached volume again before comparing the final stores. It restores cleanup permissions only on the original descriptor after stopping the surviving test nodes.

This simulates service isolation and loss of access to storage. The supervisor, controller and databases share one local account and kernel. A privileged process or the account owner can undo those controls. This drill cannot demonstrate power isolation, partition tolerance, automatic election or safe recovery from a supervisor crash on independent hosts. Keep an independent external fence in the [promotion procedure](#replace-a-failed-primary).
