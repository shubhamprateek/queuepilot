package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Observe entry into the select to coordinate a waiter without sleeps.
type observedContext struct {
	context.Context
	enter chan struct{}
	once  sync.Once
}

func (c *observedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.enter) })
	return c.Context.Done()
}

func TestLocalLeaseClockIsSampledAfterGateAcquisition(t *testing.T) {
	q := newQueue(t)
	if _, _, err := q.submit("late-worker", sample, start); err != nil {
		t.Fatal(err)
	}
	job, ok, err := q.claim(start)
	if err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	waiter := &observedContext{Context: ctx, enter: make(chan struct{})}
	if err := q.lock(ctx); err != nil {
		t.Fatal(err)
	}
	held := true
	defer func() {
		if held {
			q.unlock()
		}
	}()
	var expired atomic.Bool
	sampleTime := make(chan time.Time, 1)
	result := make(chan error, 1)
	go func() {
		result <- q.finishWithClock(waiter, job.ID, job.Version, 2, "", func() time.Time {
			now := job.LeaseUntil.Add(-time.Nanosecond)
			if expired.Load() {
				now = job.LeaseUntil
			}
			sampleTime <- now
			return now
		})
	}()
	select {
	case <-waiter.enter:
	case <-ctx.Done():
		t.Fatal("worker did not begin waiting")
	}
	select {
	case <-sampleTime:
		t.Fatal("clock sampled while waiting for gate")
	default:
	}
	expired.Store(true)
	q.unlock()
	held = false
	select {
	case err := <-result:
		if !errors.Is(err, errState) {
			t.Fatalf("expired completion accepted: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("worker did not finish")
	}
	select {
	case got := <-sampleTime:
		if !got.Equal(job.LeaseUntil) {
			t.Fatalf("clock = %v", got)
		}
	default:
		t.Fatal("clock not sampled")
	}
	stored, err := q.get(job.ID)
	if err != nil || stored.State != "running" || stored.Result != nil || stored.Version != job.Version {
		t.Fatalf("expired finisher mutated job: %+v %v", stored, err)
	}
	if _, ok, err := q.claim(job.LeaseUntil); ok || err != nil {
		t.Fatalf("recovery should enter backoff: %v %v", ok, err)
	}
	replacement, ok, err := q.claim(job.LeaseUntil.Add(time.Second))
	if err != nil || !ok || replacement.Version != job.Version+1 {
		t.Fatalf("replacement claim: %+v %v", replacement, err)
	}
}

func TestLocalGateWaitersCancelWithoutMutating(t *testing.T) {
	q := newQueue(t)
	job, _, err := q.submit("original", sample, start)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(q.path)
	if err != nil {
		t.Fatal(err)
	}

	ops := map[string]func(context.Context) error{
		"submit":  func(ctx context.Context) error { _, _, e := q.submitJob(ctx, "canceled", sample); return e },
		"list":    func(ctx context.Context) error { _, e := q.listJobs(ctx); return e },
		"get":     func(ctx context.Context) error { _, e := q.getJob(ctx, job.ID); return e },
		"claim":   func(ctx context.Context) error { _, _, e := q.claimJob(ctx); return e },
		"finish":  func(ctx context.Context) error { return q.finishJob(ctx, job.ID, 1, 2, "") },
		"redrive": func(ctx context.Context) error { _, e := q.redriveJob(ctx, job.ID, 1); return e },
		"ready":   q.ready,
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			if err := q.lock(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer q.unlock()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waiter := &observedContext{Context: ctx, enter: make(chan struct{})}
			done := make(chan error, 1)
			go func() { done <- op(waiter) }()
			select {
			case <-waiter.enter:
			case <-time.After(3 * time.Second):
				t.Fatal("operation never reached gate")
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("want cancellation, got %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("canceled operation blocked on gate")
			}
		})
	}
	// A free gate and cancellation can be ready simultaneously.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for range 100 {
		if _, _, err := q.submitJob(canceled, "canceled", sample); !errors.Is(err, context.Canceled) {
			t.Fatalf("accepted pre-canceled submit: %v", err)
		}
	}
	after, err := os.ReadFile(q.path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("snapshot changed after cancellations: %v", err)
	}
	reopened, err := openQueue(q.path)
	if err != nil {
		t.Fatal(err)
	}
	if len(reopened.list()) != 1 {
		t.Fatal("reopened snapshot has unexpected count")
	}
	fresh, reused, err := q.submitJob(context.Background(), "canceled", sample)
	if err != nil || reused || fresh.ID != 2 {
		t.Fatalf("fresh submit: %+v %v %v", fresh, reused, err)
	}
}

func TestLocalCancellationBeforeSnapshotCommit(t *testing.T) {
	q := newQueue(t)
	job, _, err := q.submit("original", sample, start)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(q.path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, _, err = q.submitWithClock(ctx, "cancel-before-save", sample, func() time.Time { cancel(); return start })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("save after cancel: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	_, ok, err := q.claimWithClock(ctx2, func() time.Time { cancel2(); return start })
	if ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("claim after cancel: %v %v", ok, err)
	}
	after, err := os.ReadFile(q.path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("snapshot changed: %v", err)
	}
	if j, err := q.get(job.ID); err != nil || j.State != "queued" || j.Attempts != 0 {
		t.Fatalf("job changed: %+v %v", j, err)
	}
}

func TestLocalReadinessFailsWhileSnapshotIsContended(t *testing.T) {
	q := newQueue(t)
	a := app{q: q, origin: "http://127.0.0.1", host: "127.0.0.1"}
	if err := q.lock(context.Background()); err != nil {
		t.Fatal(err)
	}
	held := true
	defer func() {
		if held {
			q.unlock()
		}
	}()
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, a.origin+path, nil))
		return w
	}
	if w := get("/healthz"); w.Code != 200 {
		t.Fatalf("liveness status %d", w.Code)
	}
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- get("/readyz") }()
	select {
	case w := <-done:
		if w.Code != 503 {
			t.Fatalf("contended readiness status %d", w.Code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("readiness did not respect deadline")
	}
	q.unlock()
	held = false
	if w := get("/readyz"); w.Code != 200 {
		t.Fatalf("recovered readiness status %d", w.Code)
	}
}
