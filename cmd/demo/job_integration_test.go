package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"domainwatch/internal/checker/simulated"
	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
	"domainwatch/internal/service"
)

type failingChecker struct{ err error }

func (c failingChecker) Check(context.Context, domain.Target) (domain.Measurement, error) {
	return domain.Measurement{}, c.err
}

type waitingChecker struct{ started chan struct{} }

func (c waitingChecker) Check(ctx context.Context, _ domain.Target) (domain.Measurement, error) {
	close(c.started)
	<-ctx.Done()
	return domain.Measurement{}, ctx.Err()
}

type cancelTestChecker struct{ started chan int64 }

func (c cancelTestChecker) Check(ctx context.Context, target domain.Target) (domain.Measurement, error) {
	c.started <- target.JobID
	<-ctx.Done()
	return domain.Measurement{}, ctx.Err()
}

func TestCancelJobStopsOnlyRequestedJob(t *testing.T) {
	storage := NewStorage()
	pool, err := runner.New(1, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan int64, 2)
	svc := service.New(cancelTestChecker{started}, storage, pool, 2, 5)
	defer svc.Close(context.Background())
	first, err := svc.StartJob(context.Background(), targetSource{"example.com"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.StartJob(context.Background(), targetSource{"example.org"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("checker did not start")
		}
	}
	if err := svc.CancelJob(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	job := waitJob(t, storage, first, domain.JobCanceled)
	if job.ErrorReason != "canceled" {
		t.Fatalf("job = %+v", job)
	}
	other, err := storage.GetJob(context.Background(), second)
	if err != nil {
		t.Fatal(err)
	}
	if other.Status != domain.JobRunning {
		t.Fatalf("other job status = %s, want running", other.Status)
	}
	if err := svc.CancelJob(context.Background(), first); err != nil {
		t.Fatalf("repeat cancellation: %v", err)
	}
}

func waitJob(t *testing.T, storage *Storage, id int64, status domain.JobStatus) domain.Job {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		job, err := storage.GetJob(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if job.Status == status {
			return job
		}
		select {
		case <-deadline:
			t.Fatalf("job = %+v, want %s", job, status)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestStartJobFinishes(t *testing.T) {
	storage := NewStorage()
	checker, _ := simulated.New(42, 0)
	pool, _ := runner.New(2, time.Millisecond)
	svc := service.New(checker, storage, pool, 1, 5)
	defer svc.Close(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	id, err := svc.StartJob(ctx, targetSource{"example.com", "example.org"})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	job := waitJob(t, storage, id, domain.JobCompleted)
	if job.Processed != 2 || job.FinishedAt == nil {
		t.Fatalf("job = %+v", job)
	}
	for i := int64(1); i <= 2; i++ {
		if _, err := storage.GetMeasurement(context.Background(), i, id); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStartJobFailureIsFinalized(t *testing.T) {
	storage := NewStorage()
	pool, _ := runner.New(1, time.Millisecond)
	svc := service.New(failingChecker{errors.New("checker failed")}, storage, pool, 1, 5)
	defer svc.Close(context.Background())
	id, err := svc.StartJob(context.Background(), targetSource{"example.com"})
	if err != nil {
		t.Fatal(err)
	}
	job := waitJob(t, storage, id, domain.JobFailed)
	if job.FinishedAt == nil || job.ErrorReason != "execution_failed" {
		t.Fatalf("job = %+v", job)
	}
}

func TestCloseCancelsRunningJob(t *testing.T) {
	storage := NewStorage()
	pool, _ := runner.New(1, time.Millisecond)
	started := make(chan struct{})
	svc := service.New(waitingChecker{started}, storage, pool, 1, 5)
	id, err := svc.StartJob(context.Background(), targetSource{"example.com"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("checker did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := svc.Close(ctx); err != nil {
		t.Fatal(err)
	}
	job := waitJob(t, storage, id, domain.JobCanceled)
	if job.FinishedAt == nil || job.ErrorReason != "canceled" {
		t.Fatalf("job = %+v", job)
	}
	if _, err := svc.StartJob(context.Background(), targetSource{"example.com"}); err == nil {
		t.Fatal("started after close")
	}
}

func TestStartJobRejectsInvalidImport(t *testing.T) {
	storage := NewStorage()
	checker, _ := simulated.New(42, 0)
	pool, _ := runner.New(1, time.Millisecond)
	svc := service.New(checker, storage, pool, 1, 5)
	defer svc.Close(context.Background())
	id, err := svc.StartJob(context.Background(), targetSource{"example.com", "https://bad.example"})
	if err == nil {
		t.Fatal("expected import error")
	}
	job := waitJob(t, storage, id, domain.JobFailed)
	if job.Processed != 0 || job.ErrorReason != "import_failed" {
		t.Fatalf("job = %+v", job)
	}
}

type blockingSource struct{ started chan struct{} }

func (s blockingSource) ReadTargets(ctx context.Context, _ chan<- domain.Target) error {
	close(s.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestCloseCancelsImport(t *testing.T) {
	storage := NewStorage()
	checker, _ := simulated.New(42, 0)
	pool, _ := runner.New(1, time.Millisecond)
	svc := service.New(checker, storage, pool, 1, 5)
	started := make(chan struct{})
	type result struct {
		id  int64
		err error
	}
	done := make(chan result, 1)
	go func() {
		id, err := svc.StartJob(context.Background(), blockingSource{started})
		done <- result{id, err}
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("import did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := svc.Close(ctx); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if !errors.Is(got.err, context.Canceled) {
		t.Fatalf("error = %v", got.err)
	}
	job := waitJob(t, storage, got.id, domain.JobFailed)
	if job.ErrorReason != "import_failed" {
		t.Fatalf("job = %+v", job)
	}
}

type gatedChecker struct {
	started chan struct{}
	release chan struct{}
}

func (c gatedChecker) Check(ctx context.Context, target domain.Target) (domain.Measurement, error) {
	close(c.started)
	select {
	case <-c.release:
		return domain.Measurement{JobID: target.JobID, Seq: target.Seq, Outcome: domain.DNSError}, nil
	case <-ctx.Done():
		return domain.Measurement{}, ctx.Err()
	}
}

func TestRequestCancellationDoesNotStopBackgroundJob(t *testing.T) {
	storage := NewStorage()
	pool, _ := runner.New(1, time.Millisecond)
	checker := gatedChecker{started: make(chan struct{}), release: make(chan struct{})}
	svc := service.New(checker, storage, pool, 1, 5)
	defer svc.Close(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	id, err := svc.StartJob(ctx, targetSource{"example.com"})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	select {
	case <-checker.started:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("checker did not start")
	}
	cancel()
	close(checker.release)
	waitJob(t, storage, id, domain.JobCompleted)
}

type failingSaveStorage struct {
	*Storage
	checkerStarted <-chan struct{}
	err            error
}

func (s *failingSaveStorage) SaveMeasurements(ctx context.Context, _ []domain.Measurement) error {
	select {
	case <-s.checkerStarted:
		return s.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type partiallyBlockedChecker struct {
	started chan struct{}
	stopped chan struct{}
}

func (c partiallyBlockedChecker) Check(ctx context.Context, target domain.Target) (domain.Measurement, error) {
	if target.Seq == 101 {
		close(c.started)
		<-ctx.Done()
		close(c.stopped)
		return domain.Measurement{}, ctx.Err()
	}
	return domain.Measurement{JobID: target.JobID, Seq: target.Seq, Domain: target.Domain, Outcome: domain.DNSError}, nil
}

func TestStartJobStorageErrorStopsWorkersAndFailsJob(t *testing.T) {
	storage := &failingSaveStorage{Storage: NewStorage(), err: errors.New("database unavailable")}
	checker := partiallyBlockedChecker{started: make(chan struct{}), stopped: make(chan struct{})}
	storage.checkerStarted = checker.started
	pool, _ := runner.New(2, time.Microsecond)
	svc := service.New(checker, storage, pool, 1, 5)
	defer svc.Close(context.Background())
	targets := make(targetSource, 101)
	for i := range targets {
		targets[i] = "example.com"
	}
	id, err := svc.StartJob(context.Background(), targets)
	if err != nil {
		t.Fatal(err)
	}
	job := waitJob(t, storage.Storage, id, domain.JobFailed)
	if job.Processed != 0 || job.ErrorReason != "execution_failed" {
		t.Fatalf("job = %+v", job)
	}
	select {
	case <-checker.stopped:
	default:
		t.Fatal("checker still running after job finalization")
	}
	if _, err := storage.GetMeasurement(context.Background(), 1, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("measurement error = %v", err)
	}
}

type blockedCompletionStorage struct {
	*Storage
	completeStarted chan struct{}
	allowComplete   chan struct{}
	finalized       chan struct{}
}

func (s *blockedCompletionStorage) CompleteJob(ctx context.Context, jobID int64) error {
	close(s.completeStarted)
	select {
	case <-s.allowComplete:
		return s.Storage.CompleteJob(ctx, jobID)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *blockedCompletionStorage) FinishJob(ctx context.Context, jobID int64, from, to domain.JobStatus, reason string) error {
	err := s.Storage.FinishJob(ctx, jobID, from, to, reason)
	close(s.finalized)
	return err
}

func TestCancellationIsNotOverwrittenByCompletion(t *testing.T) {
	storage := &blockedCompletionStorage{Storage: NewStorage(), completeStarted: make(chan struct{}), allowComplete: make(chan struct{}), finalized: make(chan struct{})}
	checker, _ := simulated.New(42, 0)
	pool, _ := runner.New(1, time.Millisecond)
	svc := service.New(checker, storage, pool, 1, 5)
	defer svc.Close(context.Background())
	id, err := svc.StartJob(context.Background(), targetSource{"example.com"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-storage.completeStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("completion did not start")
	}
	if err := storage.Storage.FinishJob(context.Background(), id, domain.JobRunning, domain.JobCanceled, "canceled"); err != nil {
		t.Fatal(err)
	}
	close(storage.allowComplete)
	select {
	case <-storage.finalized:
	case <-time.After(3 * time.Second):
		t.Fatal("finalization did not finish")
	}
	job := waitJob(t, storage.Storage, id, domain.JobCanceled)
	if job.ErrorReason != "canceled" || job.Processed != 1 {
		t.Fatalf("job = %+v", job)
	}
	if err := storage.Storage.SaveMeasurements(context.Background(), []domain.Measurement{{JobID: id, Seq: 1}}); !errors.Is(err, ErrJobStatusConflict) {
		t.Fatalf("late save = %v", err)
	}
}
