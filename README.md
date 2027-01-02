# QueuePilot

A mobile-friendly durable job queue lab in Go. Submit a synthetic word-count or CSV record-count task, inspect its state and watch retries. Demonstrates idempotent job submission, durable worker leases, bounded retry and explicit dead-letter redrive. The server only performs the two built-in, pure operations; it cannot run commands, contact external services or fetch URLs.

## Run locally

With Go 1.25 or newer:
  
```sh
go run .
```

Open **http://127.0.0.1:8080**. By default the listener and allowed Host are loopback only. No authentication is necessary in the isolated local configuration. Use synthetic inputs; no personal or production data.

Select **Load sample**, then **Submit job**. The example fails the first attempt, retries after one second and then succeeds. To demonstrate dead-letter behavior, choose three simulated failures (all attempts fail). Redrive a dead-letter job explicitly; its input and idempotency key do not change. A redrive resets only the attempts for that run, not the cumulative attempts or monotonically increasing lease version. It may fail again. Redrive is capped at three per job.

### REST API

GET requests do not mutate the queue.

```sh
curl -i http://127.0.0.1:8080/api/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-word-count' \
  -d '{"kind":"word_count","input":"one two three","fail_attempts":1}'
curl http://127.0.0.1:8080/api/jobs
curl http://127.0.0.1:8080/api/jobs/1
```

- `POST /api/jobs`: returns 201 for new job and 200 for a retry with the identical validated input and key. Conflicting input under the same key returns 409. Keys are not authentication tokens or credentials; use an arbitrary synthetic identifier.
- `GET /api/jobs`: returns all retained jobs and capacity. `GET /api/jobs/{id}`: scoped detail.
- `POST /api/jobs/{id}/redrive`: JSON `{"version":3}` (replace with currently observed version). Only dead letters, fewer than three prior redrives, and matching version are eligible. Repeated/stale calls return 409.
- `GET /healthz`: process health only. `GET /readyz`: storage read readiness and API admission availability; 503 during an outage or saturation.

Input size 4 KiB and request size 32 KiB; ambiguous duplicate JSON fields (including case aliases), invalid UTF-8 and unknown fields are rejected; queue retains at most 200 jobs and rejects new work at capacity. No silent eviction, deletion or unlimited retention. To reset the test lab, stop the process and move the private data file aside; this removes its idempotency history. CSV record count follows Go's standard CSV reader, including a header as a record. Inconsistent field counts fail and retry. Empty records and whitespace splitting follow the respective standard Go parsers. Failure simulation is deterministic for each run and is deliberately exposed in the UI.

## Queue semantics

The default local server saves a complete snapshot to a temporary file, syncs it, then atomically renames it over the prior file before publishing the new in-memory state. Directory sync is best effort. A cancelable gate serializes reads and mutations; **run exactly one process per database file**. This local mode is durable single-instance storage, not a multi-replica store. Protect and back up the volume privately.

Local requests waiting for the snapshot gate honor their context deadlines,
including readiness probes. An admitted mutation checks cancellation before
persisting and before rename. An already-running filesystem call may outlast
cancellation, and cancellation can race the atomic commit. If a client loses
the response, check state or retry with the same idempotency key.

A worker gets work by eligible time (FIFO tie-break by submission order). Claiming increments attempts and the version, records a five-second lease, and persists that transition. After a failure or expired lease, backoff is 1 or 2 seconds before retry; after 3 attempts the job is dead-lettered. A restart reloads the saved lease and recovers expired claims. Local operations sample wall time after acquiring the snapshot gate, so waiting for another operation cannot make an expired lease appear valid. Completion only succeeds if the observed version matches the active, unexpired running lease. Late workers cannot overwrite newer claims. Interrupted work can be executed again; this is **at-least-once** processing subject to the bounded attempt budget, not exactly-once. The tasks are pure so replay has no external side effects. A clock discontinuity can shift wall-clock lease deadlines; shared storage uses the primary database clock rather than inconsistent application clocks.

The input fingerprint is SHA-256 of the validated typed JSON specification. It protects duplicate submission semantics, not confidentiality. Input and counts are stored in the selected database; do not supply secrets or actual customer data. App logs do not include request bodies.

## Optional shared PostgreSQL queue

To operate independent QueuePilot processes against one dedicated shared
PostgreSQL database, inject its connection URL through the runtime secret
`QUEUEPILOT_POSTGRES_URL`. Do not put the URL or credentials in code.
Use `sslmode=verify-full` and a trusted CA; only explicit loopback IPs allow
`sslmode=disable` for disposable local tests. A restricted database owner
must be able to initialize the dedicated `queuepilot` schema. The same
application password and HTTPS origin must be configured on all replicas
behind ingress. The default JSON-file mode remains unchanged; there is no
silent fallback to JSON if PostgreSQL cannot start. No existing JSON file
is read or migrated in shared mode.

The primary serializes admissions using a transaction-scoped advisory lock:
a duplicate key is checked before the capacity count, then at most 200
retained jobs can be admitted across processes. A unique case-sensitive
key preserves idempotency and the immutable typed input. Input is BYTEA to
preserve valid UTF-8 including NUL. Database-generated IDs are monotonic
allocations and may have gaps after aborted transactions; never infer count
from the largest ID.

Claim transactions recover expired leases and use row locks with
`FOR UPDATE SKIP LOCKED`, so a locked job does not block unrelated work.
Available-time order with ID tie-break applies among unlocked eligible jobs.
Claims, completions and redrives share the same state transition rules as
the local mode. Row locks and a version fence protect completion; validity
uses the primary clock sampled after obtaining the lock. All mutations
acknowledge only after commit. Interrupted commits can have an ambiguous
outcome: check job state or reuse the same submission key, rather than
creating a replacement indiscriminately. The pure tasks remain at-least-once
within the bounded retry budget, not exactly-once.

Each process has a bounded eight-connection pool, a three-second connect
timeout, ten-second startup bound, three-second operation contexts and
sixteen admitted API requests. A worker backs off to four seconds during
storage errors; liveness remains independent from readiness.
PostgreSQL readiness checks table read access, not future write success,
disk space or HA.
Independent database replicas, failover, data migration, backup/restore,
retention and production deployment remain outside this implementation.

## Container / private hosting

```sh
docker build -t queuepilot .
docker volume create queuepilot-data
```

Run one container in local-file mode (or independent containers using the shared PostgreSQL adapter) behind an HTTPS reverse proxy, preserve the Host header, set `QUEUEPILOT_ORIGIN` to the exact HTTPS public origin, and inject a unique, strong password (at least 16 bytes) as `QUEUEPILOT_PASSWORD` at runtime. The username is `queuepilot`. Never commit the password. In local-file mode mount a persistent volume at /data, writable by UID 10001; in shared mode protect the separately provisioned database and use verified TLS. Do not expose the container's raw HTTP port to the internet. `QUEUEPILOT_LISTEN` defaults to 127.0.0.1:8080 locally and 0.0.0.0:8080 in the image; `QUEUEPILOT_DATA` defaults to data/queue.json locally. A non-loopback configuration requires HTTPS origin and Basic Auth. Host validation, JSON-only POSTs and Origin/Fetch Metadata checks protect browser mutations. Basic Auth depends on HTTPS. Use a private deployment or ingress access controls; no live deployment is configured. Sleeping or ephemeral free instances are unsuitable if durable background work matters.

## Tests

```sh
go test -race ./...
go vet ./...
go build .
node --test web/*.test.cjs
```

Integration testing is opt-in. Create a fresh, empty, disposable local
PostgreSQL database named `queuepilot_test_...`, set its loopback URL using
`QUEUEPILOT_TEST_POSTGRES_URL` with `sslmode=disable`, and run
`go test -race -run TestPostgresDistributedQueue -count=1`. The integration
suite initializes its schema, writes synthetic data and fills capacity;
never run it against real data. It tests independent pools, competing
idempotent submits and claims, late completion fencing after actual lease
expiry, expired lease recovery, cancellation, skip-locked concurrency,
bounded retries, competing redrives, global capacity and replacement
replica reads. The database is still a single dependency, not proven HA.


## Backlog and lease diagnostics

The existing `GET /api/jobs` response (authenticated when configured) includes an additive
`diagnostics` object, derived from the very same bounded committed job list
as the existing `jobs` array. No extra database query, payload inspection,
storage change or worker action is performed. The dashboard shows:

- queued jobs that have already attempted work in the current run
  (`queued_retries`); a redrive resets the attempt count;
- earliest first-submission time among queued jobs (`oldest_queued_created`);
- earliest recorded claim eligibility among queued jobs (`earliest_available`);
- earliest current running claim (`oldest_running_claim`) and recorded
  lease expiry (`earliest_lease_expiry`).

Each recorded timestamp includes an additive corresponding job ID
(`oldest_queued_job_id`, `earliest_available_job_id`, `oldest_running_job_id`,
`earliest_lease_job_id`). Exact ties select the smallest job ID; the server
compares full timestamp precision. The dashboard can jump to that job without an
extra request, or filter to queued retries in this run. Older responses without
references still display their timestamps. IDs and extrema are both null for
empty or incomplete samples. Queued
creation time is not continuous waiting time: jobs can run, retry and be
redriven. A recorded eligibility or lease deadline can already be in the past.
The server and dashboard deliberately do not label jobs ready/expired or
calculate live ages using a potentially skewed receiver/browser clock.
Diagnostics describe the complete last loaded snapshot independently of filters.
They are not an alert, worker liveness check, latency guarantee, or historical
throughput metric. Failed refreshes continue to show the last loaded snapshot
with an explicit stale-data message.

The additive `diagnostics.attempt_budget` object counts queued jobs with one
attempt left in the current run (`queued_final_attempt`), running jobs on
their final attempt (`running_final_attempt`), and dead letters with or
without remaining redrive budget (`dead_letter_redrivable` and
`dead_letter_exhausted`). The dead-letter counts partition retained dead
letters; succeeded jobs do not contribute. A queued job that has been
redriven starts with the full per-run attempt budget regardless of cumulative
attempts. Click a nonzero count to filter the loaded jobs without making
another request. Counts are from the same committed snapshot: they do not
predict success, indicate whether a lease is still valid, or guarantee a
redrive will succeed (the server still validates its version and current
state). Older servers without this object retain the existing diagnostics.

The additive `diagnostics.lease_recovery` object counts queued jobs whose last
committed retry reason is worker lease expiry (`queued_after_expiry`) and
dead-letter jobs whose last committed failure reason is lease expiry
(`dead_letter_after_expiry`). Both storage modes use the same existing
persisted reason; no schema migration or new history is required. A subsequent
claim or explicit redrive clears the previous reason, so these are current
retained outcomes, not total lease expirations or available history. A running
job whose recorded lease deadline has passed is not counted until a recovery
transaction commits. Ordinary task failures do not contribute. Click a
nonzero count to filter the last loaded snapshot; no new request or state
change occurs. Older servers without these counts retain other diagnostics.
