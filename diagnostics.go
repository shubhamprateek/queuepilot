package main

import "time"

// Queue diagnostics describe the same committed, bounded snapshot returned
// by the existing list endpoint. They never inspect job input or keys and
// never compare stored timestamps to a receiver/browser clock (which may
// differ from the shared primary). Empty or incomplete extrema are null.
type queueDiagnostics struct {
	Queued              int        `json:"queued"`
	QueuedRetries       int        `json:"queued_retries"`
	Running             int        `json:"running"`
	OldestQueuedCreated *time.Time `json:"oldest_queued_created"`
	EarliestAvailable   *time.Time `json:"earliest_available"`
	OldestRunningClaim  *time.Time `json:"oldest_running_claim"`
	EarliestLeaseExpiry *time.Time `json:"earliest_lease_expiry"`
}

type earliestTime struct {
	value   time.Time
	missing bool
}

func (e *earliestTime) observe(t time.Time) {
	if t.IsZero() {
		e.missing = true
		return
	}
	if e.value.IsZero() || t.Before(e.value) {
		e.value = t
	}
}

func (e earliestTime) result() *time.Time {
	if e.missing || e.value.IsZero() {
		return nil
	}
	t := e.value.UTC()
	return &t
}

func summarizeQueue(jobs []Job) queueDiagnostics {
	var out queueDiagnostics
	var created, available, claimed, expiry earliestTime
	for _, j := range jobs {
		switch j.State {
		case "queued":
			out.Queued++
			if j.Attempts > 0 {
				out.QueuedRetries++
			}
			created.observe(j.Created)
			available.observe(j.Available)
		case "running":
			out.Running++
			claimed.observe(j.Updated) // markClaimed stamps the current lease acquisition
			expiry.observe(j.LeaseUntil)
		}
	}
	out.OldestQueuedCreated = created.result()
	out.EarliestAvailable = available.result()
	out.OldestRunningClaim = claimed.result()
	out.EarliestLeaseExpiry = expiry.result()
	return out
}
