package main

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type postgresQueue struct{ db *sql.DB }

var _ queueStore = (*postgresQueue)(nil)

const (
	schemaVersion = 1
	// Distinct transaction-scoped locks serialize only startup and the small
	// capacity/idempotency admission transaction. Claims lock individual rows.
	migrationLock int64 = 0x515545554550494c
	admissionLock int64 = 0x515545554550494d
	jobColumns          = "id, job_key, fingerprint, kind, input, fail_attempts, state, attempts, total_attempts, redrives, version, created, updated, available, lease_until, result, error"
)

func migratePostgres(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLock); err != nil {
		return err
	}
	for _, query := range []string{
		"CREATE SCHEMA IF NOT EXISTS queuepilot",
		"CREATE TABLE IF NOT EXISTS queuepilot.schema_version (singleton BOOLEAN PRIMARY KEY CHECK (singleton), version INTEGER NOT NULL)",
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	var version int
	err = tx.QueryRowContext(ctx, "SELECT version FROM queuepilot.schema_version WHERE singleton=TRUE").Scan(&version)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// BYTEA retains all validated UTF-8 input, including NUL bytes that
		// PostgreSQL text/jsonb cannot represent.
		schema := `CREATE TABLE queuepilot.jobs (
			id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			job_key TEXT COLLATE "C" NOT NULL UNIQUE CHECK (job_key ~ '^[A-Za-z0-9._-]{1,64}$'),
			fingerprint TEXT NOT NULL CHECK (length(fingerprint)=64),
			kind TEXT NOT NULL CHECK (kind IN ('word_count','csv_count')),
			input BYTEA NOT NULL CHECK (octet_length(input) BETWEEN 1 AND 4096),
			fail_attempts INTEGER NOT NULL CHECK (fail_attempts BETWEEN 0 AND 3),
			state TEXT NOT NULL CHECK (state IN ('queued','running','succeeded','dead_letter')),
			attempts INTEGER NOT NULL CHECK (attempts BETWEEN 0 AND 3),
			total_attempts INTEGER NOT NULL,
			redrives INTEGER NOT NULL CHECK (redrives BETWEEN 0 AND 3),
			version INTEGER NOT NULL,
			created TIMESTAMPTZ NOT NULL, updated TIMESTAMPTZ NOT NULL, available TIMESTAMPTZ NOT NULL,
			lease_until TIMESTAMPTZ, result INTEGER, error TEXT NOT NULL,
			CHECK (total_attempts BETWEEN attempts AND 3*(redrives+1) AND version=total_attempts),
			CHECK ((state='queued' AND lease_until IS NULL AND attempts<3 AND result IS NULL)
				OR (state='running' AND lease_until IS NOT NULL AND attempts>0 AND result IS NULL)
				OR (state='succeeded' AND lease_until IS NULL AND attempts>0 AND result IS NOT NULL AND result>=0)
				OR (state='dead_letter' AND lease_until IS NULL AND attempts=3 AND result IS NULL))
		)`
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		for _, query := range []string{
			"CREATE INDEX queuepilot_available ON queuepilot.jobs (available,id) WHERE state='queued'",
			"CREATE INDEX queuepilot_leases ON queuepilot.jobs (lease_until,id) WHERE state='running'",
		} {
			if _, err := tx.ExecContext(ctx, query); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO queuepilot.schema_version VALUES (TRUE,$1)", schemaVersion); err != nil {
			return err
		}
	case err != nil:
		return err
	case version != schemaVersion:
		return errors.New("unsupported PostgreSQL schema version")
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+jobColumns+" FROM queuepilot.jobs LIMIT 0")
	if err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	return tx.Commit()
}

type scanner interface{ Scan(...any) error }

func scanJob(row scanner) (Job, error) {
	var j Job
	var data []byte
	var lease sql.NullTime
	var result sql.NullInt64
	if err := row.Scan(&j.ID, &j.Key, &j.Fingerprint, &j.Spec.Kind, &data, &j.Spec.FailAttempts, &j.State, &j.Attempts, &j.TotalAttempts, &j.Redrives, &j.Version, &j.Created, &j.Updated, &j.Available, &lease, &result, &j.Error); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Job{}, errNotFound
		}
		return Job{}, err
	}
	j.Spec.Input = string(data)
	j.Created, j.Updated, j.Available = j.Created.UTC(), j.Updated.UTC(), j.Available.UTC()
	if lease.Valid {
		j.LeaseUntil = lease.Time.UTC()
	}
	if result.Valid {
		n := int(result.Int64)
		j.Result = &n
	}
	if j.Spec.validate() != nil || j.Fingerprint != fingerprint(j.Spec) || !validJobState(j) {
		return Job{}, errors.New("invalid stored job")
	}
	return j, nil
}

func collectJobs(rows *sql.Rows, err error) ([]Job, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]Job, 0)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func databaseNow(ctx context.Context, tx *sql.Tx) (time.Time, error) {
	var now time.Time
	err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now)
	return now.UTC(), err
}

func (p *postgresQueue) listJobs(ctx context.Context) ([]Job, error) {
	jobs, err := collectJobs(p.db.QueryContext(ctx, "SELECT "+jobColumns+" FROM queuepilot.jobs ORDER BY id LIMIT $1", maxJobs+1))
	if err != nil {
		return nil, err
	}
	if len(jobs) > maxJobs {
		return nil, errCapacity
	}
	return jobs, nil
}

func (p *postgresQueue) getJob(ctx context.Context, id int) (Job, error) {
	return scanJob(p.db.QueryRowContext(ctx, "SELECT "+jobColumns+" FROM queuepilot.jobs WHERE id=$1", id))
}

func (p *postgresQueue) ready(ctx context.Context) error {
	var value int
	err := p.db.QueryRowContext(ctx, "SELECT 1 FROM queuepilot.jobs LIMIT 1").Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

func (p *postgresQueue) submitJob(ctx context.Context, key string, spec Spec) (Job, bool, error) {
	if !keyPattern.MatchString(key) {
		return Job{}, false, errors.New("invalid idempotency key")
	}
	if err := spec.validate(); err != nil {
		return Job{}, false, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Job{}, false, err
	}
	defer tx.Rollback()
	// No process-local count or read-then-insert race. All admissions use
	// this lock; other workers can claim/finish existing rows independently.
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", admissionLock); err != nil {
		return Job{}, false, err
	}
	fp := fingerprint(spec)
	old, err := scanJob(tx.QueryRowContext(ctx, "SELECT "+jobColumns+" FROM queuepilot.jobs WHERE job_key=$1", key))
	if err == nil {
		if old.Fingerprint != fp {
			return Job{}, false, errConflict
		}
		if err := tx.Commit(); err != nil {
			return Job{}, false, err
		}
		return old, true, nil
	}
	if !errors.Is(err, errNotFound) {
		return Job{}, false, err
	}
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM queuepilot.jobs").Scan(&count); err != nil {
		return Job{}, false, err
	}
	if count >= maxJobs {
		return Job{}, false, errCapacity
	}
	now, err := databaseNow(ctx, tx)
	if err != nil {
		return Job{}, false, err
	}
	j, err := scanJob(tx.QueryRowContext(ctx, `INSERT INTO queuepilot.jobs
	 (job_key,fingerprint,kind,input,fail_attempts,state,attempts,total_attempts,redrives,version,created,updated,available,error)
	 VALUES ($1,$2,$3,$4,$5,'queued',0,0,0,0,$6,$6,$6,'') RETURNING `+jobColumns, key, fp, spec.Kind, []byte(spec.Input), spec.FailAttempts, now))
	if err != nil {
		return Job{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Job{}, false, err
	}
	return j, false, nil
}

// The row must already be locked in this transaction. The prior version
// check is an additional fence against accidental unguarded callers.
func updateLockedJob(ctx context.Context, tx *sql.Tx, j Job, priorVersion int) error {
	var lease any
	if !j.LeaseUntil.IsZero() {
		lease = j.LeaseUntil
	}
	result, err := tx.ExecContext(ctx, `UPDATE queuepilot.jobs SET state=$2, attempts=$3,total_attempts=$4,redrives=$5,version=$6,
	 updated=$7,available=$8,lease_until=$9,result=$10,error=$11 WHERE id=$1 AND version=$12`,
		j.ID, j.State, j.Attempts, j.TotalAttempts, j.Redrives, j.Version, j.Updated, j.Available, lease, j.Result, j.Error, priorVersion)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errState
	}
	return nil
}

func (p *postgresQueue) claimJob(ctx context.Context) (Job, bool, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Job{}, false, err
	}
	defer tx.Rollback()
	// Skip rows owned by a concurrent transaction. Lock ordering by ID for
	// recovery; queued claims use availability and ID FIFO tie-break.
	expired, err := collectJobs(tx.QueryContext(ctx, "SELECT "+jobColumns+" FROM queuepilot.jobs WHERE state='running' AND lease_until<=clock_timestamp() ORDER BY id FOR UPDATE SKIP LOCKED"))
	if err != nil {
		return Job{}, false, err
	}
	if len(expired) > 0 {
		now, err := databaseNow(ctx, tx)
		if err != nil {
			return Job{}, false, err
		}
		for _, j := range expired {
			retry(&j, now, "worker lease expired")
			if err := updateLockedJob(ctx, tx, j, j.Version); err != nil {
				return Job{}, false, err
			}
		}
	}
	j, err := scanJob(tx.QueryRowContext(ctx, "SELECT "+jobColumns+" FROM queuepilot.jobs WHERE state='queued' AND available<=clock_timestamp() ORDER BY available,id LIMIT 1 FOR UPDATE SKIP LOCKED"))
	if errors.Is(err, errNotFound) {
		return Job{}, false, tx.Commit()
	}
	if err != nil {
		return Job{}, false, err
	}
	now, err := databaseNow(ctx, tx)
	if err != nil {
		return Job{}, false, err
	}
	prior := j.Version
	markClaimed(&j, now)
	if err := updateLockedJob(ctx, tx, j, prior); err != nil {
		return Job{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

func (p *postgresQueue) withLockedJob(ctx context.Context, id int, transition func(*Job, time.Time) error) (Job, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Job{}, err
	}
	defer tx.Rollback()
	j, err := scanJob(tx.QueryRowContext(ctx, "SELECT "+jobColumns+" FROM queuepilot.jobs WHERE id=$1 FOR UPDATE", id))
	if err != nil {
		return Job{}, err
	}
	// Take the primary's wall clock only after acquiring the lock, so a
	// delayed finisher cannot validate against an expired historical time.
	now, err := databaseNow(ctx, tx)
	if err != nil {
		return Job{}, err
	}
	prior := j.Version
	if err := transition(&j, now); err != nil {
		return Job{}, err
	}
	if err := updateLockedJob(ctx, tx, j, prior); err != nil {
		return Job{}, err
	}
	if err := tx.Commit(); err != nil {
		return Job{}, err
	}
	return j, nil
}

func (p *postgresQueue) finishJob(ctx context.Context, id, version, result int, why string) error {
	_, err := p.withLockedJob(ctx, id, func(j *Job, now time.Time) error { return applyFinish(j, version, result, why, now) })
	return err
}
func (p *postgresQueue) redriveJob(ctx context.Context, id, version int) (Job, error) {
	return p.withLockedJob(ctx, id, func(j *Job, now time.Time) error { return applyRedrive(j, version, now) })
}
