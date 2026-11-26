package service

import (
	"context"
	"domainwatch/internal/domain"
)

type Storage interface {
	SaveMeasurements(ctx context.Context, measurements []domain.Measurement) error
	SaveBatchTargets(ctx context.Context, batch []domain.Target) error
	GetTargets(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Target, error)
	FinishImport(ctx context.Context, jobID int64) error
	GetMeasurement(ctx context.Context, seq int64, JobID int64) (domain.Measurement, error)
	GetMeasurements(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Measurement, error)
	CreateJob(ctx context.Context) (domain.Job, error)
	GetJob(ctx context.Context, jobID int64) (domain.Job, error)
	UpdateStatus(ctx context.Context, jobID int64, from, to domain.JobStatus) error
	CompleteJob(ctx context.Context, jobID int64) error
	FinishJob(ctx context.Context, jobID int64, from, to domain.JobStatus, reason string) error
	Ping(ctx context.Context) error
}
