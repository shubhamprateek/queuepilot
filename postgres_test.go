package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPostgresConfiguration(t *testing.T) {
	for _, raw := range []string{
		"invalid",
		"postgres://test@db.example/demo",
		"postgres://test@db.example/demo?sslmode=disable",
		"postgres://test@db.example/demo?sslmode=require",
		"postgres://test@db.example/demo?sslmode=verify-full&sslmode=disable",
		"postgres://test@127.0.0.1/demo?sslmode=disable&host=db.example",
		"postgres://test@db.example,other.example/demo?sslmode=verify-full",
	} {
		if _, err := postgresConfig(raw); err == nil {
			t.Error("accepted unsafe PostgreSQL config")
		}
	}
	for _, raw := range []string{
		"postgres://test@db.example/demo?sslmode=verify-full",
		"postgres://test@127.0.0.1/demo?sslmode=disable",
	} {
		if _, err := postgresConfig(raw); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "queue.json")
	if _, _, err := configureStore(context.Background(), path, "invalid"); err == nil {
		t.Fatal("unexpected fallback")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("local queue created")
	}
}

func openIntegrationReplicas(t *testing.T, ctx context.Context) (*postgresQueue, *postgresQueue) {
	t.Helper()
	dsn := os.Getenv("QUEUEPILOT_TEST_POSTGRES_URL")
	if dsn == "" {
		t.Skip("provide a fresh disposable loopback PostgreSQL database")
	}
	u, err := url.Parse(dsn)
	if err != nil || net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() ||
		!strings.HasPrefix(u.Path, "/queuepilot_test_") || u.Query().Get("sslmode") != "disable" {
		t.Fatal("integration requires a disposable loopback queuepilot_test_ database")
	}
	type opened struct {
		q   *postgresQueue
		err error
	}
	ch := make(chan opened, 2)
	for range 2 {
		go func() { q, err := openPostgresQueue(ctx, dsn); ch <- opened{q, err} }()
	}
	a, b := <-ch, <-ch
	for _, o := range []opened{a, b} {
		if o.q != nil {
			t.Cleanup(func() { _ = o.q.db.Close() })
		}
		if o.err != nil {
			t.Fatal(o.err)
		}
	}
	jobs, err := a.q.listJobs(ctx)
	if err != nil || len(jobs) != 0 {
		t.Fatal("integration database must be empty")
	}
	return a.q, b.q
}

func TestPostgresDistributedQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	a, b := openIntegrationReplicas(t, ctx)
	spec := Spec{Kind: "word_count", Input: "one\x00two 三"}
	const n = 16
	type submitted struct {
		j      Job
		reused bool
		err    error
	}
	submissions := make(chan submitted, n)
	for i := range n {
		q := a
		if i%2 == 0 {
			q = b
		}
		go func() { j, reused, err := q.submitJob(ctx, "shared", spec); submissions <- submitted{j, reused, err} }()
	}
	fresh, id := 0, 0
	for range n {
		got := <-submissions
		if got.err != nil {
			t.Fatal(got.err)
		}
		if !got.reused {
			fresh++
		}
		if id != 0 && id != got.j.ID {
			t.Fatal("different IDs for same key")
		}
		id = got.j.ID
		if got.j.Spec != spec {
			t.Fatal("input changed")
		}
	}
	if fresh != 1 {
		t.Fatalf("fresh=%d", fresh)
	}
	if _, _, err := b.submitJob(ctx, "shared", sample); !errors.Is(err, errConflict) {
		t.Fatal("conflict not enforced", err)
	}

	// Independent pools compete for the same eligible row. Exactly one
	// committed lease is returned; the others do not observe a second claim.
	type claimed struct {
		j   Job
		ok  bool
		err error
	}
	claims := make(chan claimed, n)
	for i := range n {
		q := a
		if i%2 == 0 {
			q = b
		}
		go func() { j, ok, err := q.claimJob(ctx); claims <- claimed{j, ok, err} }()
	}
	var first Job
	winners := 0
	for range n {
		got := <-claims
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.ok {
			winners++
			first = got.j
		}
	}
	if winners != 1 || first.ID != id || first.Version != 1 || first.Attempts != 1 {
		t.Fatalf("bad claim count %d %+v", winners, first)
	}
	if first.LeaseUntil.Sub(first.Updated) != leaseDuration {
		t.Fatal("incorrect lease")
	}
	if _, ok, err := b.claimJob(ctx); ok || err != nil {
		t.Fatal("unexpired lease reclaimed", err)
	}

	// A completion waiting on a row lock must check primary time after it
	// gets the lock, not the time when the request began.
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT id FROM queuepilot.jobs WHERE id=$1 FOR UPDATE", id); err != nil {
		t.Fatal(err)
	}
	finishResult := make(chan error, 1)
	go func() { finishResult <- b.finishJob(ctx, id, first.Version, 999, "") }()
	// No artificial client-clock advancement: let the real primary lease expire.
	for time.Now().Before(first.LeaseUntil.Add(100 * time.Millisecond)) {
		time.Sleep(50 * time.Millisecond)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := <-finishResult; !errors.Is(err, errState) {
		t.Fatal("expired completion accepted", err)
	}
	if _, ok, err := b.claimJob(ctx); ok || err != nil {
		t.Fatal("expired lease did not back off", err)
	}
	recovered, err := a.getJob(ctx, id)
	if err != nil || recovered.State != "queued" || recovered.Error != "worker lease expired" {
		t.Fatal("missing recovery", err)
	}
	time.Sleep(time.Until(recovered.Available) + 100*time.Millisecond)
	second, ok, err := b.claimJob(ctx)
	if err != nil || !ok || second.Version != 2 || second.TotalAttempts != 2 {
		t.Fatal("bad recovered claim", err)
	}
	if err := a.finishJob(ctx, id, first.Version, 999, ""); !errors.Is(err, errState) {
		t.Fatal("stale worker accepted", err)
	}
	if err := b.finishJob(ctx, id, second.Version, 2, ""); err != nil {
		t.Fatal(err)
	}
	got, err := a.getJob(ctx, id)
	if err != nil || got.State != "succeeded" || got.Result == nil || *got.Result != 2 || got.Spec != spec {
		t.Fatal("bad final result", err)
	}

	// Hold an admission lock, cancel the competing transaction, then
	// release the lock. A late statement must not insert a new job.
	tx2, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx2.Rollback()
	if _, err := tx2.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", admissionLock); err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 150*time.Millisecond)
	_, _, err = b.submitJob(short, "must-not-exist", sample)
	stop()
	if err == nil {
		t.Fatal("blocked admission succeeded")
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatal(err)
	}
	jobs, err := b.listJobs(ctx)
	if err != nil || len(jobs) != 1 {
		t.Fatal("cancelled admission mutated queue", err)
	}

	// Locked first queued row should not block another independent job.
	x, _, err := a.submitJob(ctx, "first", sample)
	if err != nil {
		t.Fatal(err)
	}
	y, _, err := b.submitJob(ctx, "second", sample)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.ExecContext(ctx, "SELECT id FROM queuepilot.jobs WHERE id=$1 FOR UPDATE", x.ID); err != nil {
		t.Fatal(err)
	}
	z, ok, err := b.claimJob(ctx)
	if err != nil || !ok || z.ID != y.ID {
		t.Fatal("SKIP LOCKED did not allow other work", err)
	}
	if err := b.finishJob(ctx, z.ID, z.Version, 2, ""); err != nil {
		t.Fatal(err)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	z, ok, err = a.claimJob(ctx)
	if err != nil || !ok || z.ID != x.ID {
		t.Fatal("expected first queued job", err)
	}
	if err := a.finishJob(ctx, z.ID, z.Version, 2, ""); err != nil {
		t.Fatal(err)
	}

	// Retry, dead letter, then two simultaneous version-guarded redrives.
	failing := Spec{Kind: "word_count", Input: "demo", FailAttempts: 3}
	failed, _, err := a.submitJob(ctx, "failure", failing)
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		j, ok, err := b.claimJob(ctx)
		if err != nil || !ok || j.ID != failed.ID || j.Attempts != attempt {
			t.Fatal("failed job claim", err)
		}
		if err := a.finishJob(ctx, j.ID, j.Version, 0, "simulated transient failure"); err != nil {
			t.Fatal(err)
		}
		if attempt < maxAttempts {
			if _, ok, err := b.claimJob(ctx); ok || err != nil {
				t.Fatal("retry ignored backoff", err)
			}
			time.Sleep(delay(attempt) + 100*time.Millisecond)
		}
	}
	dead, err := b.getJob(ctx, failed.ID)
	if err != nil || dead.State != "dead_letter" {
		t.Fatal("not dead-lettered", err)
	}
	races := make(chan error, 2)
	go func() { _, err := a.redriveJob(ctx, dead.ID, dead.Version); races <- err }()
	go func() { _, err := b.redriveJob(ctx, dead.ID, dead.Version); races <- err }()
	success := 0
	for range 2 {
		err := <-races
		if err == nil {
			success++
		} else if !errors.Is(err, errState) {
			t.Fatal(err)
		}
	}
	reset, err := a.getJob(ctx, dead.ID)
	if success != 1 || err != nil || reset.Redrives != 1 || reset.Attempts != 0 || reset.Version != dead.Version {
		t.Fatal("redrive not fenced", err)
	}

	// Race the final capacity slots across two pools. Existing keys remain
	// reusable at capacity; completed jobs are never silently evicted.
	jobs, err = a.listJobs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := len(jobs); i < maxJobs-2; i++ {
		if _, _, err := a.submitJob(ctx, fmt.Sprintf("fill-%03d", i), sample); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	results := make(chan error, 8)
	for i := range 8 {
		q := a
		if i%2 == 0 {
			q = b
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := q.submitJob(ctx, fmt.Sprintf("race-%d", i), sample)
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	success = 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, errCapacity) {
			t.Fatal(err)
		}
	}
	jobs, err = b.listJobs(ctx)
	if success != 2 || err != nil || len(jobs) != maxJobs {
		t.Fatal("capacity race failed", err)
	}
	if _, reused, err := b.submitJob(ctx, "shared", spec); !reused || err != nil {
		t.Fatal("duplicate at capacity", err)
	}
	if err := a.db.Close(); err != nil {
		t.Fatal(err)
	}
	replacement, err := openPostgresQueue(ctx, os.Getenv("QUEUEPILOT_TEST_POSTGRES_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.db.Close()
	got, err = replacement.getJob(ctx, id)
	if err != nil || got.State != "succeeded" || got.Version != 2 || got.Spec != spec {
		t.Fatal("replacement failed", err)
	}
}
