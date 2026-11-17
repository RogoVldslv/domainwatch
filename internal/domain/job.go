package domain

import (
	"time"
)

type JobStatus string

const (
	JobUploading JobStatus = "uploading"
	JobQueued    JobStatus = "queued"
	JobRunning   JobStatus = "running"
	JobCompleted JobStatus = "completed"
	JobFailed    JobStatus = "failed"
	JobCanceled  JobStatus = "canceled"
)

func CanTransition(from JobStatus, to JobStatus) bool {
	switch from {
	case JobUploading:
		return to == JobQueued || to == JobFailed || to == JobCanceled
	case JobQueued:
		return to == JobRunning || to == JobFailed || to == JobCanceled
	case JobRunning:
		return to == JobCompleted || to == JobFailed || to == JobCanceled
	default:
		return false
	}
}

type Job struct {
	ID          int64
	Status      JobStatus
	Total       int64
	Processed   int64
	CreatedAt   *time.Time
	FinishedAt  *time.Time
	ErrorReason string
}
