package service

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"domainwatch/internal/domain"
)

type importTestStorage struct {
	writerTestStorage
	saveTargets  func(context.Context, []domain.Target) error
	finishImport func(context.Context, int64) error
}

func (s importTestStorage) FinishImport(ctx context.Context, jobID int64) error {
	if s.finishImport == nil {
		return nil
	}
	return s.finishImport(ctx, jobID)
}

func (s importTestStorage) SaveBatchTargets(ctx context.Context, batch []domain.Target) error {
	return s.saveTargets(ctx, batch)
}

func TestImportTargetsBatchSizes(t *testing.T) {
	for _, count := range []int{0, 1, 100, 101, 237} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			var saved []domain.Target
			var sizes []int
			storage := importTestStorage{saveTargets: func(_ context.Context, batch []domain.Target) error {
				sizes = append(sizes, len(batch))
				saved = append(saved, batch...)
				return nil
			}}
			targets := make(chan domain.Target, count)
			for i := 1; i <= count; i++ {
				targets <- domain.Target{JobID: 42, Seq: int64(i), Domain: "example.com"}
			}
			close(targets)
			if err := New(nil, storage, nil, 1, 5).importTargets(context.Background(), 42, targets); err != nil {
				t.Fatal(err)
			}
			if len(saved) != count {
				t.Fatalf("saved %d targets, want %d", len(saved), count)
			}
			for i, target := range saved {
				if target.JobID != 42 || target.Seq != int64(i+1) {
					t.Fatalf("target %d: %+v", i, target)
				}
			}
			for i, size := range sizes {
				if size < 1 || size > 100 || (i < len(sizes)-1 && size != 100) {
					t.Fatalf("batch sizes = %v", sizes)
				}
			}
		})
	}
}

func TestImportTargetsStopsOnStorageError(t *testing.T) {
	want := errors.New("storage failed")
	calls := 0
	storage := importTestStorage{saveTargets: func(_ context.Context, _ []domain.Target) error { calls++; return want }}
	targets := make(chan domain.Target, 101)
	for i := 0; i < 101; i++ {
		targets <- domain.Target{JobID: 1, Seq: int64(i + 1), Domain: "example.com"}
	}
	close(targets)
	err := New(nil, storage, nil, 1, 5).importTargets(context.Background(), 1, targets)
	if !errors.Is(err, want) || calls != 1 || len(targets) != 1 {
		t.Fatalf("error = %v, calls = %d, remaining = %d", err, calls, len(targets))
	}
}

func TestImportTargetsAssignsJobID(t *testing.T) {
	storage := importTestStorage{saveTargets: func(_ context.Context, batch []domain.Target) error {
		if batch[0].JobID != 1 {
			t.Errorf("job ID = %d", batch[0].JobID)
		}
		return nil
	}}
	targets := make(chan domain.Target, 1)
	targets <- domain.Target{JobID: 2, Seq: 1, Domain: "example.com"}
	close(targets)
	if err := New(nil, storage, nil, 1, 5).importTargets(context.Background(), 1, targets); err != nil {
		t.Fatal(err)
	}
}

func TestImportTargetsCancellation(t *testing.T) {
	storage := importTestStorage{saveTargets: func(context.Context, []domain.Target) error { t.Error("unexpected save"); return nil }}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := New(nil, storage, nil, 1, 5).importTargets(ctx, 1, make(chan domain.Target)); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
}
