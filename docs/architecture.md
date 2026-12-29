# Queue coordination and failure boundaries

QueuePilot is a bounded, synthetic-task lab. Both stores implement
`queueStore`; HTTP and workers do not contain SQL or filesystem details.
Pure state transitions in `queue.go` enforce the same lease/version,
retry, and redrive semantics.

## Local storage

One process owns one atomic JSON snapshot. A one-slot gate serializes
access; waiters can leave on context cancellation or deadline. The local
clock is sampled under the gate for lease, retry and redrive decisions.
Write/sync/rename precede publishing new state; a restart reloads leases.
Cancellation is checked before saving and just before rename. In-flight
filesystem calls are not interruptible; a canceled request can race a
commit, so preserve idempotency when retrying. Directory sync is best
effort. Do not share the file between replicas. Readiness tests access to
the loaded snapshot within its deadline, not future disk-write success.

## Shared storage

The optional PostgreSQL version uses a dedicated schema and a versioned
startup transaction under an advisory lock. The application has no local
queue cache. It uses separate pools per replica (eight connections each)
with explicit context deadlines. Configure a dedicated database role and
verified TLS from runtime secrets; there is no automatic file migration.

Admission transaction: serialize admissions, check unique case-sensitive
key and typed input SHA-256, enforce global capacity, insert and commit.
An identical submission at capacity returns the existing record. IDs
may have gaps, never reused. There is no silent eviction.

Claim transaction: lock expired running rows without waiting for rows
owned by concurrent transactions, apply bounded retry/dead-letter
transitions, select the oldest eligible unlocked row, increment the
fencing version and attempt count, set its lease and commit. If a worker
dies after claiming or the claim response is lost, another worker can
recover it when the lease expires. A temporarily locked earlier row
does not prevent progress on another row; global strict FIFO amid
concurrency is not promised.

Finish/redrive transaction: lock the exact row; read primary time *after*
locking; validate state, unexpired lease and expected version, then update
under a version guard and commit. A stale completion or repeated redrive
cannot change newer work. Expired leases recover via the same state
transitions as explicit failures. If commit acknowledgement is lost, the
result is ambiguous; the application never automatically retries a
mutation as if it had definitely failed. The next worker poll may recover
an expired lease, and repeated submits should retain their original key.

Job tasks are pure word/CSV counts. No arbitrary execution, outbound
side effects or exactly-once guarantees. On database dependency trouble,
readiness and data endpoints return a generic 503 (not a false empty
queue or 404), operations have deadlines and worker polling backs off.

## Verification and limits

The opt-in PostgreSQL integration test exercises two independent
connection pools, real primary time, contended row locks, cancellation,
concurrent lease and redrive fencing, global capacity and replacement
replica reads. It uses a disposable local database, not a production
service. A separate smoke test ran two compiled services over
certificate-verified PostgreSQL: the surviving worker completed two
retries after one process stopped, readiness/data APIs returned 503 while
the primary was down, and the survivor read the original result and
processed a new task after the same primary restarted. Default local
file mode also passed a compiled worker/restart smoke. These are
correctness checks, not database failover, availability or throughput
claims. PostgreSQL clock jumps can still shift lease timing.

An actual HA primary/standby topology, failover and restored backups,
observability and retention policies, durable migration validation and
production load testing require further work. Do not move existing JSON
data, change hosting or expose user inputs merely by enabling shared
mode.
