package service

import (
	"context"
	"errors"
	"testing"

	"domainwatch/internal/domain"
)

type cancelTestStorage struct {
	Storage
	job domain.Job
	err error
}

func (s cancelTestStorage) GetJob(context.Context, int64) (domain.Job, error) {
	return s.job, s.err
}

func TestCancelJob(t *testing.T) {
	t.Run("sends cancellation signal", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan struct{})
		close(done)
		storage := cancelTestStorage{job: domain.Job{Status: domain.JobCanceled}}
		svc := New(nil, storage, nil, 1, 5)
		defer svc.cancel()
		svc.jobCancels[42] = jobControl{cancel: cancel, done: done}
		if err := svc.CancelJob(context.Background(), 42); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatal("job context was not canceled")
		}
	})

	for _, tc := range []struct {
		name       string
		status     domain.JobStatus
		storageErr error
		want       error
	}{
		{"already canceled", domain.JobCanceled, nil, nil},
		{"completed", domain.JobCompleted, nil, domain.ErrJobNotCancelable},
		{"failed", domain.JobFailed, nil, domain.ErrJobNotCancelable},
		{"no active cancel function", domain.JobRunning, nil, domain.ErrJobNotCancelable},
		{"not found", "", domain.ErrJobNotFound, domain.ErrJobNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := New(nil, cancelTestStorage{job: domain.Job{Status: tc.status}, err: tc.storageErr}, nil, 1, 5)
			defer svc.cancel()
			if err := svc.CancelJob(context.Background(), 42); !errors.Is(err, tc.want) {
				t.Fatalf("CancelJob error = %v, want %v", err, tc.want)
			}
		})
	}
}
