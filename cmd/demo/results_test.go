package main

import (
	"context"
	"errors"
	"testing"

	"domainwatch/internal/domain"
	"domainwatch/internal/service"
)

func TestMeasurementPages(t *testing.T) {
	for _, status := range []domain.JobStatus{domain.JobCompleted, domain.JobFailed, domain.JobCanceled} {
		t.Run(string(status), func(t *testing.T) {
			ctx := context.Background()
			storage := NewStorage()
			job, _ := storage.CreateJob(ctx)
			targets := []domain.Target{{JobID: job.ID, Seq: 1}, {JobID: job.ID, Seq: 3}, {JobID: job.ID, Seq: 7}}
			if err := storage.SaveBatchTargets(ctx, targets); err != nil {
				t.Fatal(err)
			}
			if err := storage.FinishImport(ctx, job.ID); err != nil {
				t.Fatal(err)
			}
			if err := storage.UpdateStatus(ctx, job.ID, domain.JobQueued, domain.JobRunning); err != nil {
				t.Fatal(err)
			}
			measurements := []domain.Measurement{{JobID: job.ID, Seq: 7}, {JobID: job.ID, Seq: 1}, {JobID: job.ID, Seq: 3}}
			if err := storage.SaveMeasurements(ctx, measurements); err != nil {
				t.Fatal(err)
			}
			svc := service.New(nil, storage, nil, 1, 5)
			defer svc.Close(ctx)
			if _, err := svc.GetMeasurements(ctx, job.ID, 0, 2); !errors.Is(err, domain.ErrResultsNotReady) {
				t.Fatalf("running: %v", err)
			}
			if status == domain.JobCompleted {
				if err := storage.CompleteJob(ctx, job.ID); err != nil {
					t.Fatal(err)
				}
			} else if err := storage.FinishJob(ctx, job.ID, domain.JobRunning, status, "test"); err != nil {
				t.Fatal(err)
			}
			page, err := svc.GetMeasurements(ctx, job.ID, 0, 2)
			if err != nil || len(page) != 2 || page[0].Seq != 1 || page[1].Seq != 3 {
				t.Fatalf("page = %+v err = %v", page, err)
			}
			page, err = svc.GetMeasurements(ctx, job.ID, 3, 2)
			if err != nil || len(page) != 1 || page[0].Seq != 7 {
				t.Fatalf("page = %+v err = %v", page, err)
			}
			page, err = svc.GetMeasurements(ctx, job.ID, 7, 2)
			if err != nil || len(page) != 0 {
				t.Fatalf("page = %+v err = %v", page, err)
			}
		})
	}
}

func TestMeasurementPagesValidation(t *testing.T) {
	ctx := context.Background()
	storage := NewStorage()
	job, _ := storage.CreateJob(ctx)
	for _, tt := range []struct {
		id, after int64
		limit     int
	}{{0, 0, 1}, {job.ID, -1, 1}, {job.ID, 0, 0}, {job.ID, 0, -1}, {job.ID, 0, domain.MaxMeasurementPageSize + 1}} {
		if _, err := storage.GetMeasurements(ctx, tt.id, tt.after, tt.limit); err == nil {
			t.Fatalf("accepted %+v", tt)
		}
	}
	if _, err := storage.GetMeasurements(ctx, job.ID, 0, 1); !errors.Is(err, domain.ErrResultsNotReady) {
		t.Fatalf("uploading: %v", err)
	}
	if _, err := storage.GetMeasurements(ctx, job.ID+1, 0, 1); !errors.Is(err, domain.ErrJobNotFound) {
		t.Fatalf("missing job: %v", err)
	}
	if err := storage.FinishImport(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.GetMeasurements(ctx, job.ID, 0, 1); !errors.Is(err, domain.ErrResultsNotReady) {
		t.Fatalf("queued: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := storage.GetMeasurements(cancelled, job.ID, 0, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("context: %v", err)
	}
}
