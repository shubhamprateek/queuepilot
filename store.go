package main

import (
	"context"
	"time"
)

// queueStore separates durable coordination from the HTTP and worker loops.
// Shared adapters must commit mutations before acknowledging success and
// use their authoritative clock for lease decisions.
type queueStore interface {
	submitJob(context.Context, string, Spec) (Job, bool, error)
	listJobs(context.Context) ([]Job, error)
	getJob(context.Context, int) (Job, error)
	claimJob(context.Context) (Job, bool, error)
	finishJob(context.Context, int, int, int, string) error
	redriveJob(context.Context, int, int) (Job, error)
	ready(context.Context) error
}

var _ queueStore = (*Queue)(nil)

// Sample wall time inside the local adapter, only after acquiring ownership.
// A waiting operation can time out without acquiring the gate or mutating
// the snapshot. The PostgreSQL adapter uses its primary clock instead.
func (q *Queue) submitJob(ctx context.Context, key string, spec Spec) (Job, bool, error) {
	return q.submitWithClock(ctx, key, spec, time.Now)
}
func (q *Queue) claimJob(ctx context.Context) (Job, bool, error) {
	return q.claimWithClock(ctx, time.Now)
}
func (q *Queue) finishJob(ctx context.Context, id, version, result int, why string) error {
	return q.finishWithClock(ctx, id, version, result, why, time.Now)
}
func (q *Queue) redriveJob(ctx context.Context, id, version int) (Job, error) {
	return q.redriveWithClock(ctx, id, version, time.Now)
}
func (q *Queue) ready(ctx context.Context) error {
	// Confirm the loaded snapshot is accessible within the probe deadline.
	// This does not test future disk writes.
	if err := q.lock(ctx); err != nil {
		return err
	}
	q.unlock()
	return nil
}

func configureStore(ctx context.Context, path, dsn string) (queueStore, func() error, error) {
	if dsn != "" {
		startup, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		q, err := openPostgresQueue(startup, dsn)
		if err != nil {
			return nil, nil, err
		}
		return q, q.db.Close, nil
	}
	q, err := openQueue(path)
	if err != nil {
		return nil, nil, err
	}
	return q, func() error { return nil }, nil
}
