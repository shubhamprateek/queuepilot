package main

import "time"

// Queue diagnostics describe the same committed, bounded snapshot returned
// by the existing list endpoint. They never inspect job input or keys and
// never compare stored timestamps to a receiver/browser clock (which may
// differ from the shared primary). Empty or incomplete extrema are null.
type queueDiagnostics struct {
	Queued                 int           `json:"queued"`
	QueuedRetries          int           `json:"queued_retries"`
	Running                int           `json:"running"`
	OldestQueuedCreated    *time.Time    `json:"oldest_queued_created"`
	EarliestAvailable      *time.Time    `json:"earliest_available"`
	OldestRunningClaim     *time.Time    `json:"oldest_running_claim"`
	EarliestLeaseExpiry    *time.Time    `json:"earliest_lease_expiry"`
	OldestQueuedJobID      *int          `json:"oldest_queued_job_id"`
	EarliestAvailableJobID *int          `json:"earliest_available_job_id"`
	OldestRunningJobID     *int          `json:"oldest_running_job_id"`
	EarliestLeaseJobID     *int          `json:"earliest_lease_job_id"`
	AttemptBudget          attemptBudget `json:"attempt_budget"`
	LeaseRecovery          leaseRecovery `json:"lease_recovery"`
}

// attemptBudget describes recorded attempt counts, not future outcomes.
// A redrive starts a fresh attempt budget for that run.
type attemptBudget struct {
	QueuedFinalAttempt   int `json:"queued_final_attempt"`
	RunningFinalAttempt  int `json:"running_final_attempt"`
	DeadLetterRedrivable int `json:"dead_letter_redrivable"`
	DeadLetterExhausted  int `json:"dead_letter_exhausted"`
}

// Recovery is the last committed reason on retained jobs in these states.
// A later claim or redrive clears it; there is no historical counter.
type leaseRecovery struct {
	QueuedAfterExpiry     int `json:"queued_after_expiry"`
	DeadLetterAfterExpiry int `json:"dead_letter_after_expiry"`
}

type earliestTime struct {
	value   time.Time
	jobID   int
	missing bool
}

func (e *earliestTime) observe(t time.Time, jobID int) {
	if t.IsZero() || jobID <= 0 {
		e.missing = true
		return
	}
	// Compare full timestamps on the server, before JavaScript can round
	// submillisecond precision. Break exact ties with the smallest ID.
	if e.value.IsZero() || t.Before(e.value) || (t.Equal(e.value) && jobID < e.jobID) {
		e.value, e.jobID = t, jobID
	}
}

func (e earliestTime) result() (*time.Time, *int) {
	if e.missing || e.value.IsZero() {
		return nil, nil
	}
	t, id := e.value.UTC(), e.jobID
	return &t, &id
}

func summarizeQueue(jobs []Job) queueDiagnostics {
	var out queueDiagnostics
	var created, available, claimed, expiry earliestTime
	for _, j := range jobs {
		switch j.State {
		case "queued":
			out.Queued++
			if j.Error == leaseExpiredReason {
				out.LeaseRecovery.QueuedAfterExpiry++
			}
			if j.Attempts == maxAttempts-1 {
				out.AttemptBudget.QueuedFinalAttempt++
			}
			if j.Attempts > 0 {
				out.QueuedRetries++
			}
			created.observe(j.Created, j.ID)
			available.observe(j.Available, j.ID)
		case "running":
			out.Running++
			if j.Attempts == maxAttempts {
				out.AttemptBudget.RunningFinalAttempt++
			}
			claimed.observe(j.Updated, j.ID) // markClaimed stamps the current lease acquisition
			expiry.observe(j.LeaseUntil, j.ID)
		case "dead_letter":
			if j.Error == leaseExpiredReason {
				out.LeaseRecovery.DeadLetterAfterExpiry++
			}
			if j.Redrives < maxRedrives {
				out.AttemptBudget.DeadLetterRedrivable++
			} else {
				out.AttemptBudget.DeadLetterExhausted++
			}
		}
	}
	out.OldestQueuedCreated, out.OldestQueuedJobID = created.result()
	out.EarliestAvailable, out.EarliestAvailableJobID = available.result()
	out.OldestRunningClaim, out.OldestRunningJobID = claimed.result()
	out.EarliestLeaseExpiry, out.EarliestLeaseJobID = expiry.result()
	return out
}
