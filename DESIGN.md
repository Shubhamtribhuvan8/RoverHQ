# One durable acceptance decision per webhook

**Decision.** Use a stateless Rust ingress fleet and a sharded PostgreSQL inbox that doubles as a durable work queue. Archive exact accepted bytes to tenant-owned object storage independently of processing. Keep historical queries off the ingestion database.

The critical invariant is simple. **Every successful receipt identifies a durable event with either recoverable work or a recorded outcome.** A committed business mutation has a unique effect record in the same transaction. Execution attempts may repeat.

## 1. Contract and sizing

The brief specifies volume, retry suppression and crash survival. The following are proposed bounds to validate with the sender.

| Assumption | Consequence |
|---|---|
| Decimal 1 TB/day before compression, 2,000 bytes per unique event | 500 million new events/day, 5,787/s and 11.57 MB/s on average |
| Tenfold peak for 15 minutes, 20 extra retries per 100 new events | 57,870 new/s, 69,444 total attempts/s and 138.9 MB/s at the edge before framing |
| 500-byte bodies at the same byte rate | 23,148 new/s average and 277,778 peak attempts/s with retries. Index and request costs dominate. |
| Stable event ID per authenticated tenant and source, identical body on retries | Seven days of retry protection from first acceptance. No global ordering. |
| One region, three availability zones | Target zero acknowledged loss for one zone failure under fenced synchronous failover. Regional loss has a separate recovery budget. |
| Proposed objectives | Monthly 99.95% availability for valid in-quota requests, peak p99 receipt under 250 ms, 99% processed within 60 s when dependencies are healthy |

Count service overload responses as availability failures. Measure processing delay during outages separately, including the oldest pending item. The budget covers all unique bodies. Matching retries receive the original receipt and add metrics only. Rejected traffic is outside archival scope. If compliance requires every delivery attempt, append a separate attempt journal at acceptance and budget for its traffic.

## 2. Follow event 42

```mermaid
flowchart TD
  A["Sender"] --> B["Load balancer and Rust ingress"]
  B --> C["Shard transaction"]
  C --> D["Replicated inbox and raw bytes"]
  D -->|"Commit confirmed"| B
  B -->|"Receipt"| A
  D --> E["Processing workers"]
  E --> F["Effect ledger and local mutation"]
  D --> G["Archive workers"]
  G --> H["Tenant bucket and manifest"]
  H --> I["Independent query compute"]
```

1. POST /v1/hooks/{source} carries Event-Id, Sent-At, Signature and raw bytes. Resolve tenant and source from the registered endpoint and signing credential. Verify a provider-specific signature covering the ID, timestamp and exact bytes with a maintained library. Require fresh signatures on retries under a proposed five-minute skew policy. Adapters must preserve a stable signed ID. Reject missing identity, never silently deduplicate by content.
2. For tenant acme, source iam and ID 42, route a length-prefixed encoding of that tuple to a virtual bucket. All ingress replicas use the same versioned map. A stale owner rejects writes. To migrate, freeze the bucket, drain writers, copy and reconcile all related rows, fence the old owner and then switch the map. Return 503 during the pause.
3. Insert the identity first. Only the winning transaction inserts immutable body bytes, processing work and archive work. Commit with synchronous durability. Return 202 with an opaque receipt UUID. A response timeout is ambiguous. The sender retries the same ID.
4. A concurrent insert waits for the winner or succeeds after rollback. On conflict, read the committed digest and receipt in a **new statement** at READ COMMITTED. Same digest returns 200 with the original receipt even if processing is pending. Different digest returns 409 and alerts the integration owner. If expiry raced the read, restart the transaction. Never replace the original bytes.

Example first response

```json
{"receipt":"813af70b-453e-47d3-af49-987a48cc9aed","accepted":true,"duplicate":false}
```

Return 400 for malformed envelopes, 401 for invalid signatures, 413 above 1 MiB and 429 with Retry-After for tenant limits. Use 503 with Retry-After for unavailable durability, overload or unknown commit status. Clients retry timeouts, 429 and 5xx with capped exponential backoff and jitter. A sender that abandons a failed request cannot be recovered by the receiver.

### Per-shard write path

Illustrative SQL for the identity table and the concurrency decision. Bind parameters through the driver. Generate a new receipt for each proposed insert.

```sql
CREATE TABLE receipts (
  tenant uuid NOT NULL, source uuid NOT NULL, event_id text NOT NULL
    CHECK (octet_length(event_id) BETWEEN 1 AND 256),
  receipt uuid UNIQUE NOT NULL, digest bytea NOT NULL,
  accepted_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, source, event_id)
);

INSERT INTO receipts(tenant,source,event_id,receipt,digest)
VALUES ($1,$2,$3,$4,$5)
ON CONFLICT (tenant,source,event_id) DO NOTHING
RETURNING receipt,accepted_at;
```

Keep this index independent of the arrival date. Otherwise a retry across midnight could insert a second copy. Store raw(received_day, receipt, body, schema_version) in daily partitions using the database acceptance time in UTC. Work rows carry the day and receipt, a kind, state, next attempt, attempt count, lease generation and deadline. Primary key (receipt, kind) and a partial ready index on (kind, next_attempt, receipt) keep claims bounded. Insert both kinds and raw inside the same transaction as receipts. No HTTP success on a partial write.

Keep fsync enabled, synchronous_commit on and require remote WAL flush from at least one of two cross-zone standbys. Disable automatic asynchronous fallback. Failover requires a quorum-controlled leader lease, fencing of the former primary and selection of the most advanced surviving valid WAL history including confirmed commits. If safety cannot be established, stop writes. Never serve duplicate decisions from a lagging replica.

## 3. Processing and the limit of exactly once

Claim a bounded batch of due rows with FOR UPDATE SKIP LOCKED. Set a deadline using database time, increment generation and commit. Compute outside the transaction. Reclaim expired leases through an indexed sweeper. A slow worker may finish after reassignment.

In a short final transaction lock the work row and require the current generation and a valid lease. Insert effects(receipt, action) with a unique key. Only a newly inserted effect may update the business aggregate. Mark work complete and commit together. Keep the aggregate on the same shard, summing shard-local counts at read time. A stale worker must discard its result. Repeated computation is harmless only if it has no external side effects.

For an external alert, insert an outbox row in that same transaction. Dispatch with a stable receipt/action key. A crash after remote success but before local confirmation requires the destination to atomically deduplicate that key for the entire retry horizon. Without this contract, mark ambiguous deliveries for reconciliation or accept possible duplicates. No queue can independently guarantee one remote action.

Retry transient errors with full jitter up to five minutes. Open a circuit for widespread outages so healthy events do not exhaust their budgets. Quarantine permanent schema failures or ten isolated failures with a reason and pointer. Preserve the raw record, alert the owner and redrive the same receipt after repair. Archive work remains independent and retries until verified.

## 4. Archive, retention and replay

Group unassigned raw records by tenant, UTC hour and shard. Persist immutable batch membership with a unique assignment per receipt, object key and expected checksum before upload. Aim for 128 MiB or close after five minutes. Small tenants create smaller objects. Encode receipt, source, event ID, timestamps, digest and original binary body as compressed Parquet. Pin encoder settings and ordering for deterministic retries.

Write to tenant/date/hour/shard/batch-id.parquet with conditional create. Verify checksum, byte length and row count. On restart after upload, compare the existing object to the batch record. Quarantine mismatches. Publish a unique manifest entry and mark archive work complete in one database transaction. Queries read only committed manifests. Export manifest snapshots to the bucket for recovery. Reconcile assigned counts, object checksums and manifest counts daily.

Keep at least 72 hours of hot bytes. Drop a day only after **every** row has verified archive coverage and no pending processing, quarantine or replay hold. A single stuck row can pin a partition. Monitor pinned bytes and move held rows to a verified exception table with transactional pointer updates before dropping. Retain identity at least seven days and until all work is settled. Purge in small batches. A retry after expiry can be accepted as new. Extend identity retention if providers cannot bound retries.

Assume 90 days of object retention and keep effect keys through that replay horizon plus active holds. Backfill from manifest ranges into a separate projection version with external actions disabled. Use original receipts, verify counts and digests, then switch the query alias. Never POST archived bytes as fresh webhooks. Customer bucket deletion or revoked access requires a retention agreement, monitoring and a stop on local eviction.

## 5. Capacity and failure budget

Start benchmarking with 16 primary shards, each with two standbys. At the baseline peak each primary sees about 3,617 new transactions/s plus duplicate checks, work updates and archive traffic. This is a test hypothesis. Size from measured mixed-workload throughput with one zone down. Use at most 60% of measured sustainable capacity in steady operation. Scale by the tighter of bytes/s and requests/s. Limit concurrent requests and pooled connections per shard. Set per-tenant quotas on both dimensions and fair worker scheduling.

| Resource | Initial arithmetic, excluding overhead unless stated |
|---|---|
| Seven-day identity set | 3.5 billion rows. At an illustrative 250 bytes including indexes, 875 GB primary. Measure actual tuple and index sizes. |
| Hot body floor | 3 TB primary, 9 TB replicated. Daily drops may retain nearly another day. |
| Object storage | 90 TB raw equivalent, about 30 TB at an assumed 3x compression. Validate using representative payloads. |
| Six hours without consumers at average load | 125 million events, 250 GB queued. This overlaps hot retention. |
| Catch-up at 20,000 events/s with 5,787/s still arriving | 125 million divided by 14,213/s gives about 2 h 27 min. No catch-up while arrivals exceed drain rate. |
| Fifteen minutes at tenfold peak | About 104 GB incoming unique bytes. Provision for burst plus ongoing recovery. |

Add measured WAL, temporary files, partition overlap, work indexes, effects, backups and vacuum headroom before procurement. Even one 64-byte effect per event for 90 days costs 2.88 TB primary before extra indexes. Partition effects by original acceptance day and bind each immutable receipt to that day for replay. Benchmark WAL bandwidth, replica lag and index churn early. Monthly cost is replicated provisioned storage plus compute hours, object GB-months, requests, cross-zone replication and recovery reads. Measure per million accepted events.

### Incident playbook

| Failure | First action | Recovery proof |
|---|---|---|
| Sender loses response | Retry stable ID | Same receipt, one body |
| Worker dies during update | Reclaim expired lease | One effect and matching aggregate |
| All processors unavailable | Continue ingest and archive, page on oldest age | Drain at measured spare capacity, compare accepted and terminal counts |
| Bucket unavailable | Pause deletion, retry assigned batches | Verify existing objects before manifest commit |
| Disk running out | At 70% warn, 80% throttle noisy tenants, 90% reject new work earlier if reserve is threatened | Resume gradually after verified eviction and safe WAL headroom |
| Zone loss | Fence, promote only a safe replica, restore synchronous quorum | Compare acknowledged receipt set to restored rows |
| Whole region lost | Restore snapshots and continuous WAL backups in isolation, reconcile bucket and outbox before opening traffic | Proposed regional RPO 5 min, RTO 4 h, subject to restore drills. Async copies can lose recent acknowledgements. |

Compute hours to exhaustion per shard from usable free bytes above reserve divided by positive net growth. Page below six hours even when percentage thresholds are green. If regional zero loss is required, include another region in the synchronous commit path and renegotiate latency and availability.

## 6. Operations, validation and alternatives

Use TLS, scoped signing secrets with overlapping rotation, bounded streaming body reads, no compressed requests by default, encrypted volumes and tenant-scoped bucket roles. Derive tenant context server-side. Audit replay approvals, restrict payload access and exclude raw bodies, secrets and event IDs from metric labels. Correlate restricted logs by receipt.

Dashboard the attempted, new, repeated, conflicting and rejected rates, p50/p95/p99 commit time, WAL flush delay, pool wait, oldest ready age by kind, lease expirations, quarantine rate, pinned bytes and archive checksum failures. Page on any integrity mismatch, lost quorum or sustained lag above five minutes. For each acceptance cohort reconcile unique receipts = pending + leased + completed + quarantined. Check archive coverage separately.

### Pre-production gates

1. Generate a deterministic truth set with stable IDs, exact retries, changed-body conflicts and a tenant producing half the traffic. Run 24 hours at 1 TB, then separate 15-minute peak and small-body trials. Use open-loop arrivals and record timeouts independently. Compare emitted IDs, confirmed receipts, archived digests and effect counts after drain.
2. Drop responses after commit, kill workers before and after final commit, terminate a primary during writes and isolate one zone. Require zero missing confirmed IDs and zero duplicate committed actions within contract. Exercise a midnight retry, lease theft, expiry and replay.
3. Disable processing for six hours, deny bucket access separately and crash after upload before manifest publication. Check growth, throttling, catch-up time, object uniqueness and p99 against §1. Restore backups into a clean environment and time reconciliation. Record actual results before claiming capacity.

### Why this queue?

A separate cache reservation followed by publish can strand an ID if the publisher dies. A replicated Kafka log is attractive for large fan-out and long sequential backlogs. Producer retries alone cannot identify two independent HTTP submissions of the same logical event. With the assumed two consumers, one transaction makes the receipt and both jobs easy to audit. The cost is database write amplification and vacuum pressure. If benchmarks miss the latency target or consumer count grows, publish committed inbox changes through CDC to Kafka keyed by receipt, retain sink uniqueness and monitor replication-slot disk growth. Keep a single acceptance boundary.

### Engineering references

[PostgreSQL synchronous replication](https://www.postgresql.org/docs/current/warm-standby.html#SYNCHRONOUS-REPLICATION) · [INSERT and conflict handling](https://www.postgresql.org/docs/current/sql-insert.html) · [Row locking](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)
