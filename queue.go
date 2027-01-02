package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"time"
	"unicode/utf8"
)

const (
	maxJobs            = 200
	maxAttempts        = 3
	maxRedrives        = 3
	maxInput           = 4096
	leaseDuration      = 5 * time.Second
	leaseExpiredReason = "worker lease expired"
)

var keyPattern = regexp.MustCompile("^[A-Za-z0-9._-]{1,64}$")
var (
	errConflict = errors.New("idempotency key already used for different job input")
	errCapacity = errors.New("queue capacity reached")
	errNotFound = errors.New("job not found")
	errState    = errors.New("job state no longer permits this action")
)

type Spec struct {
	Kind         string `json:"kind"`
	Input        string `json:"input"`
	FailAttempts int    `json:"fail_attempts"`
}

func (s Spec) validate() error {
	if s.Kind != "word_count" && s.Kind != "csv_count" {
		return errors.New("choose word_count or csv_count")
	}
	if len(s.Input) == 0 || len(s.Input) > maxInput || !utf8.ValidString(s.Input) {
		return errors.New("input must be valid UTF-8, 1 to 4096 bytes")
	}
	if s.FailAttempts < 0 || s.FailAttempts > maxAttempts {
		return errors.New("fail_attempts must be between 0 and 3")
	}
	return nil
}
func fingerprint(spec Spec) string {
	b, _ := json.Marshal(spec)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type Job struct {
	ID            int       `json:"id"`
	Key           string    `json:"idempotency_key"`
	Fingerprint   string    `json:"fingerprint"`
	Spec          Spec      `json:"spec"`
	State         string    `json:"state"`
	Attempts      int       `json:"attempts"`
	TotalAttempts int       `json:"total_attempts"`
	Redrives      int       `json:"redrives"`
	Version       int       `json:"version"`
	Created       time.Time `json:"created"`
	Updated       time.Time `json:"updated"`
	Available     time.Time `json:"available"`
	LeaseUntil    time.Time `json:"lease_until"`
	Result        *int      `json:"result,omitempty"`
	Error         string    `json:"error,omitempty"`
}

type Queue struct {
	gate chan struct{}
	path string
	jobs []Job
}

func openQueue(path string) (*Queue, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	q := &Queue{gate: make(chan struct{}, 1), path: path, jobs: []Job{}}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return q, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	const maxStoreBytes = 8 << 20
	data, err := io.ReadAll(io.LimitReader(f, maxStoreBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxStoreBytes {
		return nil, errors.New("queue file exceeds 8 MiB")
	}
	if err := json.Unmarshal(data, &q.jobs); err != nil {
		return nil, fmt.Errorf("read queue: %w", err)
	}
	if q.jobs == nil {
		q.jobs = []Job{}
	}
	if len(q.jobs) > maxJobs {
		return nil, errCapacity
	}
	keys := map[string]bool{}
	for i, j := range q.jobs {
		if j.ID != i+1 || !keyPattern.MatchString(j.Key) || keys[j.Key] || j.Spec.validate() != nil || j.Fingerprint != fingerprint(j.Spec) || j.Attempts < 0 || j.Attempts > maxAttempts || j.Redrives < 0 || j.Redrives > maxRedrives || j.TotalAttempts < j.Attempts || j.TotalAttempts > maxAttempts*(j.Redrives+1) || j.Version != j.TotalAttempts || j.Created.IsZero() || j.Updated.IsZero() || j.Available.IsZero() {
			return nil, fmt.Errorf("invalid persisted job %d", i+1)
		}
		if !validJobState(j) {
			return nil, fmt.Errorf("invalid persisted state at job %d", i+1)
		}
		keys[j.Key] = true
	}
	return q, nil
}
func validJobState(j Job) bool {
	switch j.State {
	case "queued":
		return j.LeaseUntil.IsZero() && j.Attempts < maxAttempts && j.Result == nil
	case "running":
		return !j.LeaseUntil.IsZero() && j.Attempts > 0 && j.Result == nil
	case "succeeded":
		return j.LeaseUntil.IsZero() && j.Attempts > 0 && j.Result != nil && *j.Result >= 0
	case "dead_letter":
		return j.LeaseUntil.IsZero() && j.Attempts == maxAttempts && j.Result == nil
	default:
		return false
	}
}

// A single owner serializes both reads and writes, but waiting for that
// ownership is cancelable. Check again after acquisition: select may choose
// the free gate even when cancellation is also ready.
func (q *Queue) lock(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case q.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			q.unlock()
			return err
		}
		return nil
	}
}

func (q *Queue) unlock() { <-q.gate }

// All mutations save a complete next snapshot before swapping the in-memory
// state, keeping the file and API consistent. Run one process per data file.
// Filesystem calls cannot be interrupted; honor cancellation before writing
// and again before the atomic rename. After rename, acknowledge the commit.
func (q *Queue) save(ctx context.Context, next []Job) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(q.path), ".queuepilot-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(next); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), q.path); err != nil {
		return err
	}
	q.jobs = next // rename is the commit point
	if dir, e := os.Open(filepath.Dir(q.path)); e == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

func cloneJobs(jobs []Job) []Job {
	next := append([]Job{}, jobs...)
	// Result pointers are immutable, but clone for defensive API snapshots.
	for i := range next {
		if next[i].Result != nil {
			v := *next[i].Result
			next[i].Result = &v
		}
	}
	return next
}
func (q *Queue) submitWithClock(ctx context.Context, key string, spec Spec, clock func() time.Time) (Job, bool, error) {
	if !keyPattern.MatchString(key) {
		return Job{}, false, errors.New("idempotency key must be 1–64 ASCII letters, digits, dots, underscores or hyphens")
	}
	if err := spec.validate(); err != nil {
		return Job{}, false, err
	}
	if err := q.lock(ctx); err != nil {
		return Job{}, false, err
	}
	defer q.unlock()
	fp := fingerprint(spec)
	for _, j := range q.jobs {
		if j.Key == key {
			if fp != j.Fingerprint {
				return Job{}, false, errConflict
			}
			return cloneJobs([]Job{j})[0], true, nil
		}
	}
	if len(q.jobs) >= maxJobs {
		return Job{}, false, errCapacity
	}
	now := clock().UTC()
	j := Job{ID: len(q.jobs) + 1, Key: key, Fingerprint: fp, Spec: spec, State: "queued", Created: now, Updated: now, Available: now}
	if err := q.save(ctx, append(cloneJobs(q.jobs), j)); err != nil {
		return Job{}, false, err
	}
	return j, false, nil
}
func (q *Queue) listJobs(ctx context.Context) ([]Job, error) {
	if err := q.lock(ctx); err != nil {
		return nil, err
	}
	defer q.unlock()
	return cloneJobs(q.jobs), nil
}

func (q *Queue) getJob(ctx context.Context, id int) (Job, error) {
	if err := q.lock(ctx); err != nil {
		return Job{}, err
	}
	defer q.unlock()
	if id < 1 || id > len(q.jobs) {
		return Job{}, errNotFound
	}
	return cloneJobs(q.jobs[id-1 : id])[0], nil
}
func delay(attempt int) time.Duration { return time.Duration(1<<(attempt-1)) * time.Second }
func retry(j *Job, now time.Time, why string) {
	j.Updated = now.UTC()
	j.LeaseUntil = time.Time{}
	j.Error = why
	j.Result = nil
	if j.Attempts >= maxAttempts {
		j.State = "dead_letter"
		return
	}
	j.State = "queued"
	j.Available = now.Add(delay(j.Attempts)).UTC()
}

// Expired leases are retried (or dead-lettered) before claiming work. Both
// the recovery and new claim are committed in one durable snapshot.
func (q *Queue) claimWithClock(ctx context.Context, clock func() time.Time) (Job, bool, error) {
	if err := q.lock(ctx); err != nil {
		return Job{}, false, err
	}
	defer q.unlock()
	now := clock().UTC()
	next := cloneJobs(q.jobs)
	changed := false
	for i := range next {
		if next[i].State == "running" && !now.Before(next[i].LeaseUntil) {
			retry(&next[i], now, leaseExpiredReason)
			changed = true
		}
	}
	selected := -1
	for i, j := range next {
		if j.State == "queued" && !now.Before(j.Available) {
			if selected < 0 || j.Available.Before(next[selected].Available) {
				selected = i
			}
		}
	}
	if selected >= 0 {
		j := &next[selected]
		markClaimed(j, now)
		changed = true
	}
	if changed {
		if err := q.save(ctx, next); err != nil {
			return Job{}, false, err
		}
	}
	if selected < 0 {
		return Job{}, false, nil
	}
	return next[selected], true, nil
}

// These transitions are shared by the file and transactional adapters.
func markClaimed(j *Job, now time.Time) {
	j.State = "running"
	j.Attempts++
	j.TotalAttempts++
	j.Version++
	j.Updated = now.UTC()
	j.LeaseUntil = now.Add(leaseDuration).UTC()
	j.Error = ""
}
func applyFinish(j *Job, version, result int, why string, now time.Time) error {
	if j.State != "running" || j.Version != version || !now.Before(j.LeaseUntil) {
		return errState
	}
	if why != "" {
		retry(j, now, why)
	} else {
		if result < 0 {
			return errors.New("negative job result")
		}
		j.State = "succeeded"
		j.Updated = now.UTC()
		j.LeaseUntil = time.Time{}
		j.Result = &result
		j.Error = ""
	}
	return nil
}
func applyRedrive(j *Job, version int, now time.Time) error {
	if j.State != "dead_letter" || j.Version != version || j.Redrives >= maxRedrives {
		return errState
	}
	j.State = "queued"
	j.Attempts = 0
	j.Redrives++
	j.Updated = now.UTC()
	j.Available = now.UTC()
	j.Error = ""
	j.Result = nil
	j.LeaseUntil = time.Time{}
	return nil
}

// A stale worker cannot overwrite a re-claimed, completed, or expired job.
func (q *Queue) finishWithClock(ctx context.Context, id, version, result int, why string, clock func() time.Time) error {
	if err := q.lock(ctx); err != nil {
		return err
	}
	defer q.unlock()
	if id < 1 || id > len(q.jobs) {
		return errNotFound
	}
	next := cloneJobs(q.jobs)
	if err := applyFinish(&next[id-1], version, result, why, clock()); err != nil {
		return err
	}
	return q.save(ctx, next)
}
func (q *Queue) redriveWithClock(ctx context.Context, id, expectedVersion int, clock func() time.Time) (Job, error) {
	if err := q.lock(ctx); err != nil {
		return Job{}, err
	}
	defer q.unlock()
	if id < 1 || id > len(q.jobs) {
		return Job{}, errNotFound
	}
	next := cloneJobs(q.jobs)
	j := &next[id-1]
	if err := applyRedrive(j, expectedVersion, clock()); err != nil {
		return Job{}, err
	}
	if err := q.save(ctx, next); err != nil {
		return Job{}, err
	}
	return *j, nil
}
