package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
)

type blockChecker struct {
	started chan struct{}
	block   chan struct{}
}

func (c blockChecker) Check(ctx context.Context, target domain.Target) (domain.Measurement, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	select {
	case <-c.block:
		return domain.Measurement{JobID: target.JobID, Seq: target.Seq, Outcome: domain.ResponseReceived}, nil
	case <-ctx.Done():
		return domain.Measurement{}, ctx.Err()
	}
}

type queueMemoryStorage struct {
	Storage
	jobs    map[int64]*domain.Job
	targets map[int64][]domain.Target
	nextID  int64
}

func newQueueMemoryStorage() *queueMemoryStorage {
	return &queueMemoryStorage{
		jobs:    make(map[int64]*domain.Job),
		targets: make(map[int64][]domain.Target),
	}
}

func (s *queueMemoryStorage) CreateJob(ctx context.Context) (domain.Job, error) {
	s.nextID++
	j := &domain.Job{ID: s.nextID, Status: domain.JobUploading}
	s.jobs[j.ID] = j
	return *j, nil
}

func (s *queueMemoryStorage) SaveBatchTargets(ctx context.Context, batch []domain.Target) error {
	for _, t := range batch {
		s.targets[t.JobID] = append(s.targets[t.JobID], t)
	}
	return nil
}

func (s *queueMemoryStorage) FinishImport(ctx context.Context, jobID int64) error {
	j := s.jobs[jobID]
	j.Status = domain.JobQueued
	j.Total = int64(len(s.targets[jobID]))
	return nil
}

func (s *queueMemoryStorage) UpdateStatus(ctx context.Context, jobID int64, from, to domain.JobStatus) error {
	j := s.jobs[jobID]
	if j.Status != from {
		return errors.New("status conflict")
	}
	j.Status = to
	return nil
}

func (s *queueMemoryStorage) GetTargets(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Target, error) {
	all := s.targets[jobID]
	var res []domain.Target
	for _, t := range all {
		if t.Seq > afterSeq {
			res = append(res, t)
			if len(res) >= limit {
				break
			}
		}
	}
	return res, nil
}

func (s *queueMemoryStorage) SaveMeasurements(ctx context.Context, measurements []domain.Measurement) error {
	if len(measurements) > 0 {
		s.jobs[measurements[0].JobID].Processed += int64(len(measurements))
	}
	return nil
}

func (s *queueMemoryStorage) CompleteJob(ctx context.Context, jobID int64) error {
	s.jobs[jobID].Status = domain.JobCompleted
	return nil
}

func (s *queueMemoryStorage) FinishJob(ctx context.Context, jobID int64, from, to domain.JobStatus, reason string) error {
	j := s.jobs[jobID]
	j.Status = to
	j.ErrorReason = reason
	return nil
}

func (s *queueMemoryStorage) GetJob(ctx context.Context, jobID int64) (domain.Job, error) {
	j, ok := s.jobs[jobID]
	if !ok {
		return domain.Job{}, domain.ErrJobNotFound
	}
	return *j, nil
}

func TestQueueFullRejection(t *testing.T) {
	storage := newQueueMemoryStorage()
	checker := blockChecker{started: make(chan struct{}, 10), block: make(chan struct{})}
	defer close(checker.block)

	pool, err := runner.New(1, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	// 1 running slot, 1 queue slot
	svc := New(checker, storage, pool, 1, 1)
	defer svc.Close(context.Background())

	// 1st job: takes running slot
	id1, err := svc.StartJob(context.Background(), testTargetSource{count: 1})
	if err != nil || id1 != 1 {
		t.Fatalf("job 1: id=%d, err=%v", id1, err)
	}

	// Wait for job 1 to start executing
	select {
	case <-checker.started:
	case <-time.After(2 * time.Second):
		t.Fatal("job 1 did not start")
	}

	// 2nd job: takes queue slot
	id2, err := svc.StartJob(context.Background(), testTargetSource{count: 1})
	if err != nil || id2 != 2 {
		t.Fatalf("job 2: id=%d, err=%v", id2, err)
	}

	// 3rd job: queue full -> should return ErrQueueFull!
	id3, err := svc.StartJob(context.Background(), testTargetSource{count: 1})
	if !errors.Is(err, domain.ErrQueueFull) {
		t.Fatalf("job 3: expected ErrQueueFull, got id=%d, err=%v", id3, err)
	}
}
