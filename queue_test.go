package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func newQueue(t *testing.T) *Queue {
	t.Helper()
	q, err := openQueue(filepath.Join(t.TempDir(), "queue.json"))
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// These helpers make the original state-transition tests deterministic while
// exercising the same gated paths as the HTTP service and worker.
func fixedClock(now time.Time) func() time.Time { return func() time.Time { return now } }

func (q *Queue) submit(key string, spec Spec, now time.Time) (Job, bool, error) {
	return q.submitWithClock(context.Background(), key, spec, fixedClock(now))
}
func (q *Queue) claim(now time.Time) (Job, bool, error) {
	return q.claimWithClock(context.Background(), fixedClock(now))
}
func (q *Queue) finish(id, version, result int, why string, now time.Time) error {
	return q.finishWithClock(context.Background(), id, version, result, why, fixedClock(now))
}
func (q *Queue) redrive(id, version int, now time.Time) (Job, error) {
	return q.redriveWithClock(context.Background(), id, version, fixedClock(now))
}
func (q *Queue) list() []Job {
	jobs, _ := q.listJobs(context.Background())
	return jobs
}
func (q *Queue) get(id int) (Job, error) {
	return q.getJob(context.Background(), id)
}

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
var sample = Spec{Kind: "word_count", Input: "one two"}

func TestConcurrentIdempotentSubmissionAndClaim(t *testing.T) {
	q := newQueue(t)
	const n = 12
	var wg sync.WaitGroup
	out := make(chan bool, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			j, reused, err := q.submit("same", sample, start)
			if err != nil || j.ID != 1 {
				t.Errorf("submit got %+v %v", j, err)
			}
			out <- reused
		}()
	}
	wg.Wait()
	close(out)
	fresh := 0
	for reused := range out {
		if !reused {
			fresh++
		}
	}
	if fresh != 1 || len(q.list()) != 1 {
		t.Fatalf("fresh=%d count=%d", fresh, len(q.list()))
	}
	if _, _, err := q.submit("same", Spec{Kind: "word_count", Input: "other"}, start); !errors.Is(err, errConflict) {
		t.Fatalf("conflict: %v", err)
	}
	claimed := make(chan bool, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ok, err := q.claim(start)
			if err != nil {
				t.Error(err)
			}
			claimed <- ok
		}()
	}
	wg.Wait()
	close(claimed)
	count := 0
	for ok := range claimed {
		if ok {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("claims=%d", count)
	}
	j, _ := q.get(1)
	if j.State != "running" || j.Attempts != 1 || j.TotalAttempts != 1 || j.Version != 1 || !j.LeaseUntil.Equal(start.Add(leaseDuration)) {
		t.Fatalf("bad claim: %+v", j)
	}
}
func TestExpiredLeaseRecoveredAfterRestartAndStaleCompletion(t *testing.T) {
	q := newQueue(t)
	if _, _, err := q.submit("restart", sample, start); err != nil {
		t.Fatal(err)
	}
	j, ok, err := q.claim(start)
	if err != nil || !ok {
		t.Fatal(err)
	}
	reopened, err := openQueue(q.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := reopened.claim(start.Add(time.Second)); ok || err != nil {
		t.Fatal("unexpired lease claimed", err)
	}
	if err := reopened.finish(j.ID, j.Version, 2, "", start.Add(leaseDuration)); !errors.Is(err, errState) {
		t.Fatalf("expiry not enforced: %v", err)
	}
	if _, ok, err := reopened.claim(start.Add(leaseDuration)); ok || err != nil {
		t.Fatal("expired lease skipped backoff", err)
	}
	second, ok, err := reopened.claim(start.Add(leaseDuration + time.Second))
	if err != nil || !ok || second.Version != 2 || second.Attempts != 2 {
		t.Fatalf("recovery %+v %v", second, err)
	}
	if err := reopened.finish(j.ID, j.Version, 999, "", start.Add(leaseDuration+time.Second)); !errors.Is(err, errState) {
		t.Fatal("stale worker overwrote claim", err)
	}
	if err := reopened.finish(second.ID, second.Version, 2, "", start.Add(leaseDuration+time.Second)); err != nil {
		t.Fatal(err)
	}
	reopened, err = openQueue(q.path)
	if err != nil {
		t.Fatal(err)
	}
	final, err := reopened.get(1)
	if err != nil || final.State != "succeeded" || final.Result == nil || *final.Result != 2 || final.TotalAttempts != 2 {
		t.Fatalf("not durable %+v %v", final, err)
	}
	*final.Result = 99
	again, _ := reopened.get(1)
	if *again.Result != 2 {
		t.Fatal("snapshot result not isolated")
	}
}
func TestRetriesDeadLetterAndVersionGuardedRedrive(t *testing.T) {
	q := newQueue(t)
	spec := Spec{Kind: "word_count", Input: "one", FailAttempts: 3}
	if _, _, err := q.submit("fail", spec, start); err != nil {
		t.Fatal(err)
	}
	now := start
	for run := 0; run <= maxRedrives; run++ {
		for i := 1; i <= maxAttempts; i++ {
			j, ok, err := q.claim(now)
			if err != nil || !ok || j.Attempts != i || j.Version != run*maxAttempts+i {
				t.Fatalf("claim %+v %v", j, err)
			}
			_, why := execute(j)
			if why == "" {
				t.Fatal("failure simulation failed")
			}
			if err := q.finish(j.ID, j.Version, 0, why, now); err != nil {
				t.Fatal(err)
			}
			if i < maxAttempts {
				if _, ok, err := q.claim(now.Add(delay(i) - time.Nanosecond)); ok || err != nil {
					t.Fatal("backoff not enforced")
				}
				now = now.Add(delay(i))
			}
		}
		dead, _ := q.get(1)
		if dead.State != "dead_letter" || dead.Attempts != 3 || dead.TotalAttempts != (run+1)*3 {
			t.Fatalf("bad dead letter %+v", dead)
		}
		if _, err := q.redrive(1, dead.Version-1, now); !errors.Is(err, errState) {
			t.Fatal("stale redrive permitted")
		}
		if run == maxRedrives {
			if _, err := q.redrive(1, dead.Version, now); !errors.Is(err, errState) {
				t.Fatal("redrive beyond cap permitted")
			}
			break
		}
		reset, err := q.redrive(1, dead.Version, now)
		if err != nil || reset.Attempts != 0 || reset.TotalAttempts != dead.TotalAttempts || reset.Version != dead.Version || reset.State != "queued" {
			t.Fatalf("bad redrive %+v %v", reset, err)
		}
		if _, err := q.redrive(1, dead.Version, now); !errors.Is(err, errState) {
			t.Fatal("replayed redrive permitted")
		}
	}
}
func TestQueuePersistenceValidationAndCapacity(t *testing.T) {
	q := newQueue(t)
	for i := 0; i < maxJobs; i++ {
		j := Job{ID: i + 1, Key: time.Unix(int64(i), 0).Format("150405"), Fingerprint: fingerprint(sample), Spec: sample, State: "queued", Created: start, Updated: start, Available: start}
		q.jobs = append(q.jobs, j)
	}
	if _, _, err := q.submit("overflow", sample, start); !errors.Is(err, errCapacity) {
		t.Fatal(err)
	}
	if _, reused, err := q.submit(q.jobs[0].Key, sample, start); err != nil || !reused {
		t.Fatal("idempotency at capacity", err)
	}
	q.jobs[0].Fingerprint = "invalid"
	data, _ := json.Marshal(q.jobs)
	if err := os.WriteFile(q.path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openQueue(q.path); err == nil {
		t.Fatal("corrupt fingerprint accepted")
	}
}
func TestExecuteBuiltIns(t *testing.T) {
	for _, tc := range []struct {
		spec Spec
		want int
		fail bool
	}{
		{Spec{Kind: "word_count", Input: "one\n two  three"}, 3, false},
		{Spec{Kind: "csv_count", Input: "a,b\n1,2\n3,4"}, 3, false},
		{Spec{Kind: "csv_count", Input: "a,b\n1"}, 0, true},
		{Spec{Kind: "word_count", Input: "one", FailAttempts: 2}, 0, true},
	} {
		n, why := execute(Job{Spec: tc.spec, Attempts: 1})
		if n != tc.want || (why != "") != tc.fail {
			t.Fatalf("%+v got %d %q", tc, n, why)
		}
	}
}
