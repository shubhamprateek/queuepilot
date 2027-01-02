package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestQueueDiagnosticsSnapshot(t *testing.T) {
	now := time.Date(2026, 12, 30, 0, 0, 0, 123456789, time.UTC)
	jobs := []Job{
		{ID: 1, State: "queued", Created: now.Add(-time.Hour), Available: now.Add(5 * time.Second), Attempts: 2},
		{ID: 2, State: "queued", Created: now.Add(-time.Minute), Available: now.Add(-time.Second), Redrives: 1},
		{ID: 3, State: "running", Updated: now.Add(-time.Second), LeaseUntil: now.Add(4 * time.Second)},
		{ID: 4, State: "running", Updated: now.Add(-2 * time.Second), LeaseUntil: now.Add(3 * time.Second)},
		{State: "succeeded", Created: now.Add(-24 * time.Hour), Available: now.Add(-24 * time.Hour)},
		{State: "dead_letter", Updated: now.Add(-24 * time.Hour)},
	}
	out := summarizeQueue(jobs)
	if out.Queued != 2 || out.QueuedRetries != 1 || out.Running != 2 {
		t.Fatalf("invalid counts: %+v", out)
	}
	for _, tc := range []struct {
		label  string
		actual *time.Time
		want   time.Time
	}{
		{"created", out.OldestQueuedCreated, now.Add(-time.Hour)},
		{"available", out.EarliestAvailable, now.Add(-time.Second)},
		{"claim", out.OldestRunningClaim, now.Add(-2 * time.Second)},
		{"lease", out.EarliestLeaseExpiry, now.Add(3 * time.Second)},
	} {
		if tc.actual == nil || !tc.actual.Equal(tc.want) || tc.actual.Location() != time.UTC {
			t.Fatalf("%s: got %v want %v", tc.label, tc.actual, tc.want)
		}
	}
	// Out-of-order input and missing timestamps cannot manufacture extrema.
	jobs = append(jobs, Job{ID: 7, State: "queued", Available: now})
	missing := summarizeQueue(jobs)
	if missing.OldestQueuedCreated != nil || missing.OldestQueuedJobID != nil || missing.EarliestAvailable == nil || missing.EarliestAvailableJobID == nil {
		t.Fatal("missing creation time did not suppress only that extremum")
	}
	empty := summarizeQueue(nil)
	if empty.Queued != 0 || empty.Running != 0 || empty.OldestQueuedCreated != nil || empty.EarliestAvailable != nil || empty.OldestRunningClaim != nil || empty.EarliestLeaseExpiry != nil {
		t.Fatal("empty sample claims observations")
	}
}

func TestDiagnosticsAPIConsistentAndReadOnly(t *testing.T) {
	q := newQueue(t)
	now := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	if _, _, err := q.submitWithClock(t.Context(), "demo-stable", Spec{Kind: "word_count", Input: "synthetic test only"}, func() time.Time { return now }); err != nil {
		t.Fatal(err)
	}
	a := app{q: q, host: "127.0.0.1", origin: "http://127.0.0.1", password: "test-only-password"}
	req := httptest.NewRequest(http.MethodGet, a.origin+"/api/jobs", nil)
	req.SetBasicAuth("queuepilot", "test-only-password")
	w := httptest.NewRecorder()
	a.ServeHTTP(w, req)
	var response struct {
		Jobs        []Job            `json:"jobs"`
		Diagnostics queueDiagnostics `json:"diagnostics"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &response) != nil || len(response.Jobs) != 1 {
		t.Fatalf("list response: %d", w.Code)
	}
	if response.Diagnostics.AttemptBudget != (attemptBudget{}) {
		t.Fatal("fresh job unexpectedly consumed attempt budget")
	}
	if response.Diagnostics.OldestQueuedJobID == nil || *response.Diagnostics.OldestQueuedJobID != response.Jobs[0].ID || response.Diagnostics.EarliestAvailableJobID == nil || *response.Diagnostics.EarliestAvailableJobID != response.Jobs[0].ID || response.Diagnostics.Queued != 1 || response.Diagnostics.Running != 0 || response.Diagnostics.OldestQueuedCreated == nil || !response.Diagnostics.OldestQueuedCreated.Equal(response.Jobs[0].Created) || response.Diagnostics.EarliestAvailable == nil || !response.Diagnostics.EarliestAvailable.Equal(response.Jobs[0].Available) {
		t.Fatalf("mismatched diagnostics: %+v", response.Diagnostics)
	}
	encoded, err := json.Marshal(response.Diagnostics)
	if err != nil || strings.Contains(string(encoded), "demo-stable") || strings.Contains(string(encoded), "synthetic test only") {
		t.Fatal("diagnostics disclosed payload or key")
	}
	if jobs := q.list(); len(jobs) != 1 || jobs[0].State != "queued" || jobs[0].Attempts != 0 {
		t.Fatal("read-only diagnostics modified queue")
	}
}

func TestDiagnosticJobReferencesUseExactTimeAndStableTies(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 0, 0, 0, 123456789, time.UTC)
	jobs := []Job{
		{ID: 8, State: "queued", Created: t0, Available: t0},
		{ID: 1, State: "queued", Created: t0.Add(time.Nanosecond), Available: t0.Add(-time.Nanosecond)},
		{ID: 2, State: "queued", Created: t0.In(time.FixedZone("other", 19800)), Available: t0},
		{ID: 9, State: "running", Updated: t0, LeaseUntil: t0.Add(time.Second)},
		{ID: 3, State: "running", Updated: t0, LeaseUntil: t0.Add(time.Second + time.Nanosecond)},
		{ID: 4, State: "succeeded", Created: t0.Add(-time.Hour), Available: t0.Add(-time.Hour)},
	}
	for _, list := range [][]Job{jobs, {jobs[5], jobs[4], jobs[3], jobs[2], jobs[1], jobs[0]}} {
		got := summarizeQueue(list)
		for _, check := range []struct {
			id   *int
			want int
		}{
			{got.OldestQueuedJobID, 2}, {got.EarliestAvailableJobID, 1}, {got.OldestRunningJobID, 3}, {got.EarliestLeaseJobID, 9},
		} {
			if check.id == nil || *check.id != check.want {
				t.Fatalf("unexpected diagnostic reference %+v, expected %d", got, check.want)
			}
		}
	}
	got := summarizeQueue(append(jobs, Job{ID: 10, State: "running", Updated: t0}))
	if got.EarliestLeaseExpiry != nil || got.EarliestLeaseJobID != nil || got.OldestRunningJobID == nil {
		t.Fatal("incomplete lease evidence must suppress only lease reference")
	}
}

func TestAttemptBudgetThroughRedriveLifecycle(t *testing.T) {
	q := newQueue(t)
	if _, _, err := q.submit("demo-failure", Spec{Kind: "word_count", Input: "synthetic", FailAttempts: maxAttempts}, start); err != nil {
		t.Fatal(err)
	}
	check := func(want attemptBudget) {
		t.Helper()
		if got := summarizeQueue(q.list()).AttemptBudget; got != want {
			t.Fatalf("budget got %+v want %+v", got, want)
		}
	}
	now := start
	for run := 0; run <= maxRedrives; run++ {
		check(attemptBudget{})
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			job, ok, err := q.claim(now)
			if err != nil || !ok {
				t.Fatalf("claim: %v, %v", ok, err)
			}
			if attempt == maxAttempts {
				check(attemptBudget{RunningFinalAttempt: 1})
			} else {
				check(attemptBudget{})
			}
			_, why := execute(job)
			if err := q.finish(job.ID, job.Version, 0, why, now); err != nil {
				t.Fatal(err)
			}
			if attempt < maxAttempts {
				if attempt == maxAttempts-1 {
					check(attemptBudget{QueuedFinalAttempt: 1})
				} else {
					check(attemptBudget{})
				}
				now = now.Add(delay(attempt))
			}
		}
		dead, err := q.get(1)
		if err != nil {
			t.Fatal(err)
		}
		if run == maxRedrives {
			check(attemptBudget{DeadLetterExhausted: 1})
			break
		}
		check(attemptBudget{DeadLetterRedrivable: 1})
		if _, err = q.redrive(dead.ID, dead.Version, now); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAttemptBudgetMixedSnapshot(t *testing.T) {
	jobs := []Job{
		{State: "queued", Attempts: maxAttempts - 1, Redrives: 2},
		{State: "queued", Attempts: 0, TotalAttempts: 3, Redrives: 1},
		{State: "running", Attempts: maxAttempts},
		{State: "running", Attempts: 1},
		{State: "dead_letter", Redrives: maxRedrives - 1},
		{State: "dead_letter", Redrives: maxRedrives},
		{State: "succeeded", Attempts: maxAttempts, Redrives: maxRedrives},
	}
	if got := summarizeQueue(jobs).AttemptBudget; got != (attemptBudget{QueuedFinalAttempt: 1, RunningFinalAttempt: 1, DeadLetterRedrivable: 1, DeadLetterExhausted: 1}) {
		t.Fatalf("mixed budget: %+v", got)
	}
	if got := summarizeQueue(nil).AttemptBudget; got != (attemptBudget{}) {
		t.Fatalf("empty budget: %+v", got)
	}
}

func TestLeaseRecoveryCommittedLifecycleAndRestart(t *testing.T) {
	q := newQueue(t)
	if _, _, err := q.submit("demo-lease", Spec{Kind: "word_count", Input: "synthetic fixture"}, start); err != nil {
		t.Fatal(err)
	}
	check := func(want leaseRecovery) {
		t.Helper()
		if got := summarizeQueue(q.list()).LeaseRecovery; got != want {
			t.Fatalf("lease recovery got %+v want %+v", got, want)
		}
	}
	now := start
	check(leaseRecovery{})
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		job, ok, err := q.claim(now)
		if err != nil || !ok {
			t.Fatal("claim", ok, err)
		}
		// Even after the deadline, read-only diagnostics use committed
		// state instead of predicting recovery using a wall clock.
		now = job.LeaseUntil
		check(leaseRecovery{})
		if _, ok, err = q.claim(now); err != nil || ok {
			t.Fatal("unexpected immediate reclaim", ok, err)
		}
		if attempt < maxAttempts {
			check(leaseRecovery{QueuedAfterExpiry: 1})
			now = now.Add(delay(attempt))
		} else {
			check(leaseRecovery{DeadLetterAfterExpiry: 1})
		}
		q, err = openQueue(q.path)
		if err != nil {
			t.Fatal(err)
		}
		if attempt < maxAttempts {
			check(leaseRecovery{QueuedAfterExpiry: 1})
		} else {
			check(leaseRecovery{DeadLetterAfterExpiry: 1})
		}
		if err = q.finish(job.ID, job.Version, 3, "", job.LeaseUntil); err != errState {
			t.Fatalf("stale completion accepted: %v", err)
		}
	}
	dead, err := q.get(1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = q.redrive(dead.ID, dead.Version, now); err != nil {
		t.Fatal(err)
	}
	check(leaseRecovery{})
	job, ok, err := q.claim(now)
	if err != nil || !ok {
		t.Fatal("redrive claim", err)
	}
	if err = q.finish(job.ID, job.Version, 3, "simulated transient failure", now); err != nil {
		t.Fatal(err)
	}
	check(leaseRecovery{})
}

func TestLeaseRecoverySnapshotClassificationAndAPI(t *testing.T) {
	jobs := []Job{
		{State: "queued", Error: leaseExpiredReason}, {State: "dead_letter", Error: leaseExpiredReason},
		{State: "running", Error: leaseExpiredReason}, {State: "succeeded", Error: leaseExpiredReason},
		{State: "queued", Error: "simulated transient failure"}, {State: "dead_letter", Error: "invalid CSV (records must have consistent fields)"},
	}
	if got := summarizeQueue(jobs).LeaseRecovery; got != (leaseRecovery{QueuedAfterExpiry: 1, DeadLetterAfterExpiry: 1}) {
		t.Fatal(got)
	}
	q := newQueue(t)
	if _, _, err := q.submit("demo-recovery", Spec{Kind: "word_count", Input: "synthetic payload"}, start); err != nil {
		t.Fatal(err)
	}
	j, ok, err := q.claim(start)
	if err != nil || !ok {
		t.Fatal(err)
	}
	if _, ok, err = q.claim(j.LeaseUntil); err != nil || ok {
		t.Fatal(err)
	}
	a := app{q: q, host: "127.0.0.1", origin: "http://127.0.0.1"}
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, a.origin+"/api/jobs", nil))
	var response struct {
		Jobs        []Job            `json:"jobs"`
		Diagnostics queueDiagnostics `json:"diagnostics"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &response) != nil || len(response.Jobs) != 1 || response.Jobs[0].Error != leaseExpiredReason || response.Diagnostics.LeaseRecovery != (leaseRecovery{QueuedAfterExpiry: 1}) {
		t.Fatalf("bad API response %d", w.Code)
	}
	if got := q.list(); len(got) != 1 || got[0].State != "queued" || got[0].Version != j.Version {
		t.Fatal("diagnostic mutated committed state")
	}
}
