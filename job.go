package main

type JobStatus string

const (
	Uploading JobStatus = "uploading"
	Queued    JobStatus = "queued"
	Running   JobStatus = "running"
	Completed JobStatus = "completed"
	Failed    JobStatus = "failed"
	Canceled  JobStatus = "canceled"
)

func canTransition(from JobStatus, to JobStatus) bool {
	switch from {
	case Uploading:
		return to == Queued || to == Failed || to == Canceled
	case Queued:
		return to == Running || to == Failed || to == Canceled
	case Running:
		return to == Completed || to == Failed || to == Canceled
	default:
		return false
	}
}
