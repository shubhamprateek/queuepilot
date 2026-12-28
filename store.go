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

// These methods preserve the local adapter's deterministic time-based API
// for unit tests. Local file commits are synchronous and cannot be forcibly
// interrupted once a filesystem operation starts.
func (q *Queue) submitJob(ctx context.Context, key string, spec Spec) (Job, bool, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, false, err
	}
	return q.submit(key, spec, time.Now())
}
func (q *Queue) listJobs(ctx context.Context) ([]Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return q.list(), nil
}
func (q *Queue) getJob(ctx context.Context, id int) (Job, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	return q.get(id)
}
func (q *Queue) claimJob(ctx context.Context) (Job, bool, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, false, err
	}
	return q.claim(time.Now())
}
func (q *Queue) finishJob(ctx context.Context, id, version, result int, why string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return q.finish(id, version, result, why, time.Now())
}
func (q *Queue) redriveJob(ctx context.Context, id, version int) (Job, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	return q.redrive(id, version, time.Now())
}
func (q *Queue) ready(ctx context.Context) error {
	// Loaded local state is available; this does not test future disk writes.
	return ctx.Err()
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
