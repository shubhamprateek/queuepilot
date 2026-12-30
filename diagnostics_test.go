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
		{State: "queued", Created: now.Add(-time.Hour), Available: now.Add(5 * time.Second), Attempts: 2},
		{State: "queued", Created: now.Add(-time.Minute), Available: now.Add(-time.Second), Redrives: 1},
		{State: "running", Updated: now.Add(-time.Second), LeaseUntil: now.Add(4 * time.Second)},
		{State: "running", Updated: now.Add(-2 * time.Second), LeaseUntil: now.Add(3 * time.Second)},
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
	jobs = append(jobs, Job{State: "queued", Available: now})
	missing := summarizeQueue(jobs)
	if missing.OldestQueuedCreated != nil || missing.EarliestAvailable == nil {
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
	if response.Diagnostics.Queued != 1 || response.Diagnostics.Running != 0 || response.Diagnostics.OldestQueuedCreated == nil || !response.Diagnostics.OldestQueuedCreated.Equal(response.Jobs[0].Created) || response.Diagnostics.EarliestAvailable == nil || !response.Diagnostics.EarliestAvailable.Equal(response.Jobs[0].Available) {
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
