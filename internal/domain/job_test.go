package domain

import "testing"

func TestCanTransition(t *testing.T) {
	statuses := []JobStatus{JobUploading, JobQueued, JobRunning, JobCompleted, JobFailed, JobCanceled, "unknown"}
	allowed := map[JobStatus]map[JobStatus]bool{
		JobUploading: {JobQueued: true, JobFailed: true, JobCanceled: true},
		JobQueued:    {JobRunning: true, JobFailed: true, JobCanceled: true},
		JobRunning:   {JobCompleted: true, JobFailed: true, JobCanceled: true},
	}

	for _, from := range statuses {
		for _, to := range statuses {
			t.Run(string(from)+"_to_"+string(to), func(t *testing.T) {
				want := allowed[from][to]
				if got := CanTransition(from, to); got != want {
					t.Errorf("canTransition(%q, %q) = %t, want %t", from, to, got, want)
				}
			})
		}
	}
}
