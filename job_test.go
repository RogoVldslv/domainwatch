package main

import "testing"

func TestCanTransition(t *testing.T) {
	statuses := []JobStatus{Uploading, Queued, Running, Completed, Failed, Canceled, "unknown"}
	allowed := map[JobStatus]map[JobStatus]bool{
		Uploading: {Queued: true, Failed: true, Canceled: true},
		Queued:    {Running: true, Failed: true, Canceled: true},
		Running:   {Completed: true, Failed: true, Canceled: true},
	}

	for _, from := range statuses {
		for _, to := range statuses {
			t.Run(string(from)+"_to_"+string(to), func(t *testing.T) {
				want := allowed[from][to]
				if got := canTransition(from, to); got != want {
					t.Errorf("canTransition(%q, %q) = %t, want %t", from, to, got, want)
				}
			})
		}
	}
}
