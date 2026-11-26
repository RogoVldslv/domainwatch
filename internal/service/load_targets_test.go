package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"domainwatch/internal/domain"
)

type testTargetSource struct {
	count            int
	jobID            int64
	err              error
	waitBeforeReturn <-chan struct{}
	stopped          chan<- struct{}
}

func (s testTargetSource) ReadTargets(ctx context.Context, output chan<- domain.Target) error {
	if s.stopped != nil {
		defer close(s.stopped)
	}
	for i := 1; i <= s.count; i++ {
		target := domain.Target{JobID: s.jobID, Seq: int64(i), Domain: "example.com"}
		select {
		case output <- target:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.waitBeforeReturn != nil {
		select {
		case <-s.waitBeforeReturn:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.err
}

func TestLoadTargetsSavesCompleteInput(t *testing.T) {
	var saved []domain.Target
	var sizes []int
	storage := importTestStorage{saveTargets: func(_ context.Context, batch []domain.Target) error {
		sizes = append(sizes, len(batch))
		saved = append(saved, batch...)
		return nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := New(nil, storage, nil, 1, 5).loadTargets(ctx, 42, testTargetSource{count: 237, jobID: 42}); err != nil {
		t.Fatal(err)
	}
	if len(saved) != 237 || len(sizes) != 3 || sizes[0] != 100 || sizes[1] != 100 || sizes[2] != 37 {
		t.Fatalf("saved %d targets in batches %v", len(saved), sizes)
	}
	for i, target := range saved {
		if target.JobID != 42 || target.Seq != int64(i+1) {
			t.Fatalf("target %d = %+v", i, target)
		}
	}
}

func TestLoadTargetsReturnsSourceError(t *testing.T) {
	want := errors.New("source read failed")
	batchSaved := make(chan struct{})
	saved := 0
	storage := importTestStorage{saveTargets: func(_ context.Context, batch []domain.Target) error {
		saved += len(batch)
		close(batchSaved)
		return nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	source := testTargetSource{count: 100, jobID: 42, err: want, waitBeforeReturn: batchSaved}
	err := New(nil, storage, nil, 1, 5).loadTargets(ctx, 42, source)
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
	if saved != 100 {
		t.Fatalf("saved = %d, want 100", saved)
	}
}

func TestLoadTargetsStorageErrorStopsSource(t *testing.T) {
	want := errors.New("database unavailable")
	stopped := make(chan struct{})
	storage := importTestStorage{saveTargets: func(context.Context, []domain.Target) error { return want }}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	source := testTargetSource{count: 1000, jobID: 42, stopped: stopped}
	err := New(nil, storage, nil, 1, 5).loadTargets(ctx, 42, source)
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("source is still running after LoadTargets returned")
	}
}

func TestLoadTargetsFinishesOnlyAfterSuccess(t *testing.T) {
	for _, sourceErr := range []error{nil, errors.New("read failure")} {
		name := "success"
		if sourceErr != nil {
			name = "source error"
		}
		t.Run(name, func(t *testing.T) {
			finished := false
			storage := importTestStorage{
				saveTargets: func(context.Context, []domain.Target) error { return nil },
				finishImport: func(_ context.Context, jobID int64) error {
					if jobID != 42 {
						t.Errorf("jobID = %d", jobID)
					}
					finished = true
					return nil
				},
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := New(nil, storage, nil, 1, 5).loadTargets(ctx, 42, testTargetSource{jobID: 42, err: sourceErr})
			if !errors.Is(err, sourceErr) || finished != (sourceErr == nil) {
				t.Fatalf("error = %v, finished = %v", err, finished)
			}
		})
	}
}

type finalizationTestStorage struct {
	importTestStorage
	finishJob func(context.Context, int64, domain.JobStatus, domain.JobStatus, string) error
}

func (s finalizationTestStorage) FinishJob(ctx context.Context, jobID int64, from, to domain.JobStatus, reason string) error {
	return s.finishJob(ctx, jobID, from, to, reason)
}

type waitingTargetSource struct{ started chan struct{} }

func (s waitingTargetSource) ReadTargets(ctx context.Context, _ chan<- domain.Target) error {
	close(s.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestLoadTargetsFinalizesFailedImport(t *testing.T) {
	want := errors.New("source read failed")
	finished := false
	queued := false
	storage := finalizationTestStorage{
		importTestStorage: importTestStorage{
			saveTargets:  func(context.Context, []domain.Target) error { t.Error("unexpected save"); return nil },
			finishImport: func(context.Context, int64) error { queued = true; return nil },
		},
		finishJob: func(ctx context.Context, jobID int64, from, to domain.JobStatus, reason string) error {
			finished = true
			if jobID != 42 || from != domain.JobUploading || to != domain.JobFailed || reason != "import_failed" {
				t.Errorf("finish arguments: %d, %s, %s, %q", jobID, from, to, reason)
			}
			if ctx.Err() != nil {
				t.Errorf("cleanup context already canceled: %v", ctx.Err())
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Error("cleanup context has no deadline")
			}
			return nil
		},
	}
	err := New(nil, storage, nil, 1, 5).loadTargets(context.Background(), 42, testTargetSource{jobID: 42, err: want})
	if !errors.Is(err, want) || !finished || queued {
		t.Fatalf("error = %v, finished = %v, queued = %v", err, finished, queued)
	}
}

func TestLoadTargetsStorageErrorFinalizesAndStopsSource(t *testing.T) {
	want := errors.New("save failed")
	stopped := make(chan struct{})
	finished := false
	storage := finalizationTestStorage{
		importTestStorage: importTestStorage{saveTargets: func(context.Context, []domain.Target) error { return want }},
		finishJob: func(_ context.Context, _ int64, from, to domain.JobStatus, _ string) error {
			if from != domain.JobUploading || to != domain.JobFailed {
				t.Errorf("transition = %s -> %s", from, to)
			}
			select {
			case <-stopped:
			default:
				t.Error("source has not stopped before finalization")
			}
			finished = true
			return nil
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := New(nil, storage, nil, 1, 5).loadTargets(ctx, 42, testTargetSource{count: 1000, jobID: 42, stopped: stopped})
	if !errors.Is(err, want) || !finished {
		t.Fatalf("error = %v, finished = %v", err, finished)
	}
}

func TestLoadTargetsCancellationUsesCleanupContext(t *testing.T) {
	started := make(chan struct{})
	finished := false
	storage := finalizationTestStorage{
		importTestStorage: importTestStorage{saveTargets: func(context.Context, []domain.Target) error { t.Error("unexpected save"); return nil }},
		finishJob: func(ctx context.Context, _ int64, from, to domain.JobStatus, _ string) error {
			finished = true
			if ctx.Err() != nil {
				t.Errorf("cleanup context = %v", ctx.Err())
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Error("cleanup context has no deadline")
			}
			if from != domain.JobUploading || to != domain.JobFailed {
				t.Errorf("transition = %s -> %s", from, to)
			}
			return nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- New(nil, storage, nil, 1, 5).loadTargets(ctx, 42, waitingTargetSource{started: started})
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("source did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || !finished {
			t.Fatalf("error = %v, finished = %v", err, finished)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("load did not stop")
	}
}

func TestLoadTargetsPreservesSourceAndFinalizationErrors(t *testing.T) {
	readErr := errors.New("source failed")
	finishErr := errors.New("status conflict or database unavailable")
	status := domain.JobCanceled
	storage := finalizationTestStorage{
		importTestStorage: importTestStorage{saveTargets: func(context.Context, []domain.Target) error { t.Error("unexpected save"); return nil }},
		finishJob: func(_ context.Context, _ int64, from, to domain.JobStatus, _ string) error {
			if status != from {
				return finishErr
			}
			status = to
			return nil
		},
	}
	err := New(nil, storage, nil, 1, 5).loadTargets(context.Background(), 42, testTargetSource{jobID: 42, err: readErr})
	if !errors.Is(err, readErr) || !errors.Is(err, finishErr) || status != domain.JobCanceled {
		t.Fatalf("error = %v, status = %s", err, status)
	}
}

type importStatusTestStorage struct {
	finalizationTestStorage
	getJob func(context.Context, int64) (domain.Job, error)
}

func (s importStatusTestStorage) GetJob(ctx context.Context, id int64) (domain.Job, error) {
	return s.getJob(ctx, id)
}

func TestLoadTargetsFinishImportErrorBeforeCommit(t *testing.T) {
	commitErr := errors.New("commit failed")
	status := domain.JobUploading
	storage := finalizationTestStorage{
		importTestStorage: importTestStorage{
			saveTargets:  func(context.Context, []domain.Target) error { return nil },
			finishImport: func(context.Context, int64) error { return commitErr },
		},
		finishJob: func(_ context.Context, _ int64, from, to domain.JobStatus, _ string) error {
			if status != from {
				t.Fatalf("expected %s, got %s", from, status)
			}
			status = to
			return nil
		},
	}
	err := New(nil, storage, nil, 1, 5).loadTargets(context.Background(), 42, testTargetSource{jobID: 42})
	if !errors.Is(err, commitErr) || status != domain.JobFailed {
		t.Fatalf("error = %v, status = %s", err, status)
	}
}

func TestLoadTargetsFinishImportErrorAfterCommit(t *testing.T) {
	commitErr := errors.New("commit acknowledgement lost")
	conflictErr := errors.New("status conflict")
	status := domain.JobUploading
	storage := importStatusTestStorage{
		finalizationTestStorage: finalizationTestStorage{
			importTestStorage: importTestStorage{
				saveTargets:  func(context.Context, []domain.Target) error { return nil },
				finishImport: func(context.Context, int64) error { status = domain.JobQueued; return commitErr },
			},
			finishJob: func(_ context.Context, _ int64, from, to domain.JobStatus, _ string) error {
				if status != from {
					return conflictErr
				}
				status = to
				return nil
			},
		},
		getJob: func(context.Context, int64) (domain.Job, error) { return domain.Job{Status: status}, nil },
	}
	err := New(nil, storage, nil, 1, 5).loadTargets(context.Background(), 42, testTargetSource{jobID: 42})
	if !errors.Is(err, commitErr) || !errors.Is(err, conflictErr) || status != domain.JobQueued {
		t.Fatalf("error = %v, status = %s", err, status)
	}
	if !strings.Contains(err.Error(), "current job status: queued") {
		t.Fatalf("missing current status: %v", err)
	}
}

func TestLoadTargetsFinishImportErrorStatusUnavailable(t *testing.T) {
	commitErr := errors.New("commit failed")
	finishErr := errors.New("finalization unavailable")
	readErr := errors.New("status unavailable")
	storage := importStatusTestStorage{
		finalizationTestStorage: finalizationTestStorage{
			importTestStorage: importTestStorage{saveTargets: func(context.Context, []domain.Target) error { return nil }, finishImport: func(context.Context, int64) error { return commitErr }},
			finishJob:         func(context.Context, int64, domain.JobStatus, domain.JobStatus, string) error { return finishErr },
		},
		getJob: func(context.Context, int64) (domain.Job, error) { return domain.Job{}, readErr },
	}
	err := New(nil, storage, nil, 1, 5).loadTargets(context.Background(), 42, testTargetSource{jobID: 42})
	if !errors.Is(err, commitErr) || !errors.Is(err, finishErr) || !errors.Is(err, readErr) {
		t.Fatalf("error = %v", err)
	}
}

type cancelBeforeReturnSource struct{ cancel context.CancelFunc }

func (s cancelBeforeReturnSource) ReadTargets(context.Context, chan<- domain.Target) error {
	s.cancel()
	return nil
}

func TestLoadTargetsCancelledDuringCompletionFinalizes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := false
	storage := finalizationTestStorage{
		importTestStorage: importTestStorage{saveTargets: func(context.Context, []domain.Target) error { t.Error("unexpected save"); return nil }, finishImport: func(context.Context, int64) error { t.Error("unexpected finish import"); return nil }},
		finishJob: func(ctx context.Context, _ int64, from, to domain.JobStatus, _ string) error {
			if ctx.Err() != nil || from != domain.JobUploading || to != domain.JobFailed {
				t.Errorf("invalid finalization: %v, %s -> %s", ctx.Err(), from, to)
			}
			finished = true
			return nil
		},
	}
	err := New(nil, storage, nil, 1, 5).loadTargets(ctx, 42, cancelBeforeReturnSource{cancel: cancel})
	if !errors.Is(err, context.Canceled) || !finished {
		t.Fatalf("error = %v, finished = %v", err, finished)
	}
}

type invalidTargetSource struct{ jobID int64 }

func (s invalidTargetSource) ReadTargets(ctx context.Context, output chan<- domain.Target) error {
	for i := int64(1); i <= 101; i++ {
		name := "example.com"
		if i == 101 {
			name = "https://example.com"
		}
		select {
		case output <- domain.Target{JobID: s.jobID, Seq: i, Domain: name}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestLoadTargetsRejectsInvalidDomainAfterSavedBatch(t *testing.T) {
	saved := 0
	queued := false
	failed := false
	storage := finalizationTestStorage{
		importTestStorage: importTestStorage{
			saveTargets:  func(_ context.Context, batch []domain.Target) error { saved += len(batch); return nil },
			finishImport: func(context.Context, int64) error { queued = true; return nil },
		},
		finishJob: func(_ context.Context, _ int64, from, to domain.JobStatus, _ string) error {
			failed = from == domain.JobUploading && to == domain.JobFailed
			return nil
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := New(nil, storage, nil, 1, 5).loadTargets(ctx, 42, invalidTargetSource{jobID: 42})
	if err == nil || !strings.Contains(err.Error(), "seq 101") || !failed || queued || saved != 100 {
		t.Fatalf("error=%v failed=%v queued=%v saved=%d", err, failed, queued, saved)
	}
}

func TestImportTargetsNormalizesDomainsBeforeSave(t *testing.T) {
	var saved []domain.Target
	storage := importTestStorage{saveTargets: func(_ context.Context, batch []domain.Target) error { saved = append(saved, batch...); return nil }}
	input := make(chan domain.Target, 2)
	input <- domain.Target{JobID: 42, Seq: 1, Domain: " Example.COM. "}
	input <- domain.Target{JobID: 42, Seq: 2, Domain: "пример.рф"}
	close(input)
	if err := New(nil, storage, nil, 1, 5).importTargets(context.Background(), 42, input); err != nil {
		t.Fatal(err)
	}
	if len(saved) != 2 || saved[0].Domain != "example.com" || saved[1].Domain != "xn--e1afmkfd.xn--p1ai" {
		t.Fatalf("saved = %+v", saved)
	}
}
