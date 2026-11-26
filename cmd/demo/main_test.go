package main

import (
	"context"
	"errors"
	"testing"

	"domainwatch/internal/domain"
)

func TestStorageCreateAndGetJobs(t *testing.T) {
	storage := NewStorage()
	first, err := storage.CreateJob(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	second, err := storage.CreateJob(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == 0 || first.ID == second.ID {
		t.Fatalf("job IDs = %d and %d", first.ID, second.ID)
	}
	for _, want := range []domain.Job{first, second} {
		got, err := storage.GetJob(context.Background(), want.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != want.ID || got.Status != domain.JobUploading || got.Total != 0 || got.Processed != 0 || got.CreatedAt == nil || got.FinishedAt != nil {
			t.Fatalf("unexpected job: %+v", got)
		}
	}
	if _, err := storage.GetJob(context.Background(), second.ID+1); !errors.Is(err, domain.ErrJobNotFound) {
		t.Fatalf("missing job error = %v", err)
	}
}

func TestStorageUpdateStatus(t *testing.T) {
	storage := NewStorage()
	ctx := context.Background()
	job, err := storage.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.FinishImport(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	got, err := storage.GetJob(ctx, job.ID)
	if err != nil || got.Status != domain.JobQueued {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
	if err := storage.UpdateStatus(ctx, job.ID, domain.JobUploading, domain.JobCanceled); !errors.Is(err, ErrJobStatusConflict) {
		t.Fatalf("conflict error = %v", err)
	}
	if err := storage.UpdateStatus(ctx, job.ID, domain.JobQueued, domain.JobCompleted); !errors.Is(err, ErrInvalidJobTransition) {
		t.Fatalf("invalid transition error = %v", err)
	}
	if err := storage.UpdateStatus(ctx, job.ID+1, domain.JobUploading, domain.JobQueued); !errors.Is(err, domain.ErrJobNotFound) {
		t.Fatalf("missing job error = %v", err)
	}
	got, err = storage.GetJob(ctx, job.ID)
	if err != nil || got.Status != domain.JobQueued {
		t.Fatalf("job changed after failure: %+v, error = %v", got, err)
	}
}

func TestStorageConcurrentTransitions(t *testing.T) {
	storage := NewStorage()
	ctx := context.Background()
	job, err := storage.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, status := range []domain.JobStatus{domain.JobQueued, domain.JobCanceled} {
		go func(to domain.JobStatus) {
			<-start
			if to == domain.JobCanceled {
				results <- storage.FinishJob(ctx, job.ID, domain.JobUploading, to, "canceled")
			} else {
				results <- storage.FinishImport(ctx, job.ID)
			}
		}(status)
	}
	close(start)
	first, second := <-results, <-results
	if !((first == nil && errors.Is(second, ErrJobStatusConflict)) || (second == nil && errors.Is(first, ErrJobStatusConflict))) {
		t.Fatalf("errors = %v, %v", first, second)
	}
	got, err := storage.GetJob(ctx, job.ID)
	if err != nil || (got.Status != domain.JobQueued && got.Status != domain.JobCanceled) {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
}

func TestCompleteJob(t *testing.T) {
	ctx := context.Background()
	storage := NewStorage()
	job, err := storage.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.CompleteJob(ctx, job.ID); !errors.Is(err, ErrJobStatusConflict) {
		t.Fatalf("wrong status error: %v", err)
	}
	if err := storage.CompleteJob(ctx, job.ID+1); !errors.Is(err, domain.ErrJobNotFound) {
		t.Fatalf("missing job error: %v", err)
	}
	job.Status = domain.JobRunning
	job.Total = 3
	job.Processed = 2
	storage.Jobs[job.ID] = job
	if err := storage.CompleteJob(ctx, job.ID); !errors.Is(err, ErrJobIncomplete) {
		t.Fatalf("incomplete job error: %v", err)
	}
	got, _ := storage.GetJob(ctx, job.ID)
	if got.Status != domain.JobRunning || got.FinishedAt != nil {
		t.Fatalf("job changed: %+v", got)
	}
	if err := storage.UpdateStatus(ctx, job.ID, domain.JobRunning, domain.JobCompleted); !errors.Is(err, ErrInvalidJobTransition) {
		t.Fatalf("direct completion error: %v", err)
	}
	job.Processed = 3
	storage.Jobs[job.ID] = job
	if err := storage.CompleteJob(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	got, _ = storage.GetJob(ctx, job.ID)
	if got.Status != domain.JobCompleted || got.FinishedAt == nil {
		t.Fatalf("job = %+v", got)
	}
}

func TestCompleteJobRacesCancellation(t *testing.T) {
	ctx := context.Background()
	storage := NewStorage()
	job, err := storage.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	job.Status = domain.JobRunning
	storage.Jobs[job.ID] = job
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() { <-start; results <- storage.CompleteJob(ctx, job.ID) }()
	go func() {
		<-start
		results <- storage.FinishJob(ctx, job.ID, domain.JobRunning, domain.JobCanceled, "canceled")
	}()
	close(start)
	first, second := <-results, <-results
	if !((first == nil && errors.Is(second, ErrJobStatusConflict)) || (second == nil && errors.Is(first, ErrJobStatusConflict))) {
		t.Fatalf("errors = %v, %v", first, second)
	}
	got, _ := storage.GetJob(ctx, job.ID)
	if got.Status != domain.JobCompleted && got.Status != domain.JobCanceled {
		t.Fatalf("status = %s", got.Status)
	}
}

func TestStorageSavesResultsOnlyForRunningJob(t *testing.T) {
	ctx := context.Background()
	s := NewStorage()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	job.Status, job.Total = domain.JobRunning, 2
	s.Jobs[job.ID] = job
	batch := []domain.Measurement{{JobID: job.ID, Seq: 1}, {JobID: job.ID, Seq: 1}}
	if err := s.SaveMeasurements(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveMeasurements(ctx, batch); err != nil {
		t.Fatal(err)
	}
	got, _ := s.GetJob(ctx, job.ID)
	if got.Processed != 1 {
		t.Fatalf("processed = %d, want 1", got.Processed)
	}
	if err := s.SaveMeasurements(ctx, []domain.Measurement{{JobID: job.ID, Seq: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := s.CompleteJob(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveMeasurements(ctx, batch); !errors.Is(err, ErrJobStatusConflict) {
		t.Fatalf("late save error = %v", err)
	}
}

func TestFinishJobRecordsReasonAndTime(t *testing.T) {
	ctx := context.Background()
	s := NewStorage()
	job, _ := s.CreateJob(ctx)
	if err := s.FinishJob(ctx, job.ID, domain.JobUploading, domain.JobFailed, "interrupted"); err != nil {
		t.Fatal(err)
	}
	got, _ := s.GetJob(ctx, job.ID)
	if got.Status != domain.JobFailed || got.FinishedAt == nil || got.ErrorReason != "interrupted" {
		t.Fatalf("job = %+v", got)
	}
}
