package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
)

type storedJobTestStorage struct {
	writerTestStorage
	getPage     func(context.Context, int64, int64, int) ([]domain.Target, error)
	saveResults func(context.Context, []domain.Measurement) error
	completed   bool
	failed      bool
}

func (s *storedJobTestStorage) GetTargets(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Target, error) {
	return s.getPage(ctx, jobID, afterSeq, limit)
}
func (s *storedJobTestStorage) SaveMeasurements(ctx context.Context, results []domain.Measurement) error {
	return s.saveResults(ctx, results)
}
func (s *storedJobTestStorage) UpdateStatus(context.Context, int64, domain.JobStatus, domain.JobStatus) error {
	return nil
}
func (s *storedJobTestStorage) CompleteJob(context.Context, int64) error {
	s.completed = true
	return nil
}
func (s *storedJobTestStorage) FinishJob(_ context.Context, _ int64, _, to domain.JobStatus, _ string) error {
	s.failed = to == domain.JobFailed
	return nil
}

func TestRunStoredJobReadsPagesAndSavesResults(t *testing.T) {
	var saved []domain.Measurement
	var cursors []int64
	storage := &storedJobTestStorage{
		getPage: func(_ context.Context, jobID, afterSeq int64, limit int) ([]domain.Target, error) {
			cursors = append(cursors, afterSeq)
			var page []domain.Target
			for seq := afterSeq + 1; seq <= 105 && len(page) < limit; seq++ {
				page = append(page, domain.Target{JobID: jobID, Seq: seq, Domain: "example.com"})
			}
			return page, nil
		},
		saveResults: func(_ context.Context, results []domain.Measurement) error {
			saved = append(saved, results...)
			return nil
		},
	}
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		return domain.Measurement{JobID: target.JobID, Seq: target.Seq, Outcome: domain.DNSError}, nil
	})
	pool, _ := runner.New(4, time.Microsecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := New(checker, storage, nil, 1, 5).runStoredJob(ctx, 42, pool); err != nil {
		t.Fatal(err)
	}
	if !storage.completed || storage.failed || len(saved) != 105 || len(cursors) != 2 || cursors[0] != 0 || cursors[1] != 100 {
		t.Fatalf("completed=%v failed=%v saved=%d cursors=%v", storage.completed, storage.failed, len(saved), cursors)
	}
	seen := map[int64]bool{}
	for _, m := range saved {
		if m.JobID != 42 || seen[m.Seq] {
			t.Fatalf("unexpected result %+v", m)
		}
		seen[m.Seq] = true
	}
}

func TestRunStoredJobReadErrorFailsJob(t *testing.T) {
	want := errors.New("read failed")
	storage := &storedJobTestStorage{
		getPage:     func(context.Context, int64, int64, int) ([]domain.Target, error) { return nil, want },
		saveResults: func(context.Context, []domain.Measurement) error { t.Error("unexpected save"); return nil },
	}
	checker := checkerFunc(func(context.Context, domain.Target) (domain.Measurement, error) {
		t.Error("unexpected check")
		return domain.Measurement{}, nil
	})
	pool, _ := runner.New(1, time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := New(checker, storage, nil, 1, 5).runStoredJob(ctx, 42, pool)
	if !errors.Is(err, want) || !storage.failed || storage.completed {
		t.Fatalf("error=%v failed=%v completed=%v", err, storage.failed, storage.completed)
	}
}

func TestSendStoredTargetsRejectsInvalidPage(t *testing.T) {
	storage := &storedJobTestStorage{getPage: func(context.Context, int64, int64, int) ([]domain.Target, error) {
		return []domain.Target{{JobID: 42, Seq: 2}, {JobID: 42, Seq: 1}}, nil
	}}
	err := New(nil, storage, nil, 1, 5).sendStoredTargets(context.Background(), 42, make(chan domain.Target, 2))
	if err == nil {
		t.Fatal("expected page order error")
	}
}
