# QueuePilot

A mobile-friendly durable job queue lab in Go. Submit a synthetic word-count or CSV record-count task, inspect its state and watch retries. Demonstrates idempotent job submission, durable worker leases, bounded retry and explicit dead-letter redrive. The server only performs the two built-in, pure operations; it cannot run commands, contact external services or fetch URLs.

## Run locally

With Go 1.24 or newer:
  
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
- `GET /healthz`: process health only; does not check external sources.

Input size 4 KiB and request size 32 KiB; ambiguous duplicate JSON fields (including case aliases), invalid UTF-8 and unknown fields are rejected; queue retains at most 200 jobs and rejects new work at capacity. No silent eviction, deletion or unlimited retention. To reset the test lab, stop the process and move the private data file aside; this removes its idempotency history. CSV record count follows Go's standard CSV reader, including a header as a record. Inconsistent field counts fail and retry. Empty records and whitespace splitting follow the respective standard Go parsers. Failure simulation is deterministic for each run and is deliberately exposed in the UI.

## Queue semantics

The server saves a complete snapshot to a temporary file, syncs it, then atomically renames it over the prior file before publishing the new in-memory state. Directory sync is best effort. A mutex serializes all mutations; **run exactly one process per database file**. This is durable local storage, not a distributed queue or a multi-replica store. Protect and back up the volume privately.

A worker gets work by eligible time (FIFO tie-break by submission order). Claiming increments attempts and the version, records a five-second lease, and persists that transition. After a failure or expired lease, backoff is 1 or 2 seconds before retry; after 3 attempts the job is dead-lettered. A restart reloads the saved lease and recovers expired claims. Completion only succeeds if the observed version matches the active, unexpired running lease. Late workers cannot overwrite newer claims. Interrupted work can be executed again; this is **at-least-once** processing subject to the bounded attempt budget, not exactly-once. The tasks are pure so replay has no external side effects. A server clock discontinuity can shift wall-clock lease deadlines.

The input fingerprint is SHA-256 of the validated typed JSON specification. It protects duplicate submission semantics, not confidentiality. Input and counts are stored locally; do not supply secrets or actual customer data. App logs do not include request bodies.

## Container / private hosting

```sh
docker build -t queuepilot .
docker volume create queuepilot-data
```

Run one container behind an HTTPS reverse proxy, preserve the Host header, set `QUEUEPILOT_ORIGIN` to the exact HTTPS public origin, and inject a unique, strong password (at least 16 bytes) as `QUEUEPILOT_PASSWORD` at runtime. The username is `queuepilot`. Never commit the password. Mount a persistent volume at /data, writable by UID 10001. Do not expose the container's raw HTTP port to the internet. `QUEUEPILOT_LISTEN` defaults to 127.0.0.1:8080 locally and 0.0.0.0:8080 in the image; `QUEUEPILOT_DATA` defaults to data/queue.json locally. A non-loopback configuration requires HTTPS origin and Basic Auth. Host validation, JSON-only POSTs and Origin/Fetch Metadata checks protect browser mutations. Basic Auth depends on HTTPS. Use a private deployment or ingress access controls; no live deployment is configured. Sleeping or ephemeral free instances are unsuitable if durable background work matters.

## Tests

```sh
go test -race ./...
go vet ./...
go build .
```
