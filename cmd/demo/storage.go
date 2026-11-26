package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"domainwatch/internal/domain"
)

var ErrNotFound = errors.New("measurement not found")
var ErrJobStatusConflict = errors.New("job status conflict")
var ErrInvalidJobTransition = errors.New("invalid job transition")
var ErrJobIncomplete = errors.New("job has unprocessed targets")

type Storage struct {
	mu          sync.Mutex
	ResultTable map[[2]int64]domain.Measurement
	Targets     map[[2]int64]domain.Target
	Jobs        map[int64]domain.Job
	NextID      int64
}

func NewStorage() *Storage {
	return &Storage{
		ResultTable: make(map[[2]int64]domain.Measurement),
		Targets:     make(map[[2]int64]domain.Target),
		Jobs:        make(map[int64]domain.Job),
	}
}

func (s *Storage) Ping(ctx context.Context) error {
	return ctx.Err()
}

func (s *Storage) SaveBatchTargets(ctx context.Context, batch []domain.Target) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(batch) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	jobID := batch[0].JobID
	job, ok := s.Jobs[jobID]
	if !ok {
		return domain.ErrJobNotFound
	}
	if job.Status != domain.JobUploading {
		return ErrJobStatusConflict
	}
	keys := make(map[[2]int64]struct{}, len(batch))
	for _, target := range batch {
		if target.JobID != jobID || target.Seq <= 0 {
			return errors.New("invalid target")
		}
		key := [2]int64{target.JobID, target.Seq}
		if _, exists := s.Targets[key]; exists {
			return errors.New("duplicate target")
		}
		if _, exists := keys[key]; exists {
			return errors.New("duplicate target")
		}
		keys[key] = struct{}{}
	}
	for _, target := range batch {
		s.Targets[[2]int64{target.JobID, target.Seq}] = target
	}
	return nil
}

func (s *Storage) FinishImport(ctx context.Context, jobID int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.Jobs[jobID]
	if !ok {
		return domain.ErrJobNotFound
	}
	if job.Status != domain.JobUploading {
		return ErrJobStatusConflict
	}
	var total int64
	for key := range s.Targets {
		if key[0] == jobID {
			total++
		}
	}
	job.Total = total
	job.Status = domain.JobQueued
	s.Jobs[jobID] = job
	return nil
}

func (s *Storage) GetTargets(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Target, error) {
	if jobID <= 0 || afterSeq < 0 || limit <= 0 || limit > domain.MaxTargetPageSize {
		return nil, errors.New("get targets: invalid job ID, cursor or limit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// demo storage uses a map and keeps only the earliest page in memory
	page := make([]domain.Target, 0, limit)
	for _, target := range s.Targets {
		if target.JobID != jobID || target.Seq <= afterSeq {
			continue
		}
		index := sort.Search(len(page), func(i int) bool { return page[i].Seq >= target.Seq })
		if index >= limit {
			continue
		}
		if len(page) < limit {
			page = append(page, domain.Target{})
		}
		copy(page[index+1:], page[index:len(page)-1])
		page[index] = target
	}
	return page, nil
}

func (s *Storage) SaveMeasurements(ctx context.Context, measurements []domain.Measurement) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(measurements) == 0 {
		return nil
	}
	jobID := measurements[0].JobID
	job, ok := s.Jobs[jobID]
	if !ok {
		return domain.ErrJobNotFound
	}
	if job.Status != domain.JobRunning {
		return fmt.Errorf("%w: cannot save results for %s", ErrJobStatusConflict, job.Status)
	}
	newKeys := make(map[[2]int64]struct{}, len(measurements))
	for _, measurement := range measurements {
		if measurement.JobID != jobID {
			return errors.New("batch contains multiple jobs")
		}
		key := [2]int64{jobID, measurement.Seq}
		if _, exists := s.ResultTable[key]; !exists {
			newKeys[key] = struct{}{}
		}
	}
	if int64(len(newKeys)) > job.Total-job.Processed {
		return errors.New("results exceed job total")
	}
	for _, measurement := range measurements {
		key := [...]int64{measurement.JobID, measurement.Seq}
		if _, exists := s.ResultTable[key]; !exists {
			s.ResultTable[key] = measurement
		}
	}
	job.Processed += int64(len(newKeys))
	s.Jobs[jobID] = job
	return nil
}

func (s *Storage) GetMeasurement(ctx context.Context, seq int64, jobID int64) (domain.Measurement, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	val, ok := s.ResultTable[[...]int64{jobID, seq}]
	if !ok {
		return domain.Measurement{}, ErrNotFound
	}
	return val, nil

}

func (s *Storage) GetMeasurements(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Measurement, error) {
	if jobID <= 0 || afterSeq < 0 || limit <= 0 || limit > domain.MaxMeasurementPageSize {
		return nil, errors.New("get measurements: invalid job ID, cursor or limit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.Jobs[jobID]
	if !ok {
		return nil, domain.ErrJobNotFound
	}
	if job.Status != domain.JobCompleted && job.Status != domain.JobFailed && job.Status != domain.JobCanceled {
		return nil, domain.ErrResultsNotReady
	}
	page := make([]domain.Measurement, 0, limit)
	for _, measurement := range s.ResultTable {
		if measurement.JobID != jobID || measurement.Seq <= afterSeq {
			continue
		}
		index := sort.Search(len(page), func(i int) bool { return page[i].Seq >= measurement.Seq })
		if index >= limit {
			continue
		}
		if len(page) < limit {
			page = append(page, domain.Measurement{})
		}
		copy(page[index+1:], page[index:len(page)-1])
		page[index] = measurement
	}
	return page, nil
}

func (s *Storage) CreateJob(ctx context.Context) (domain.Job, error) {
	if err := ctx.Err(); err != nil {
		return domain.Job{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.NextID++
	createdAt := time.Now()
	job := domain.Job{ID: s.NextID, Status: domain.JobUploading, CreatedAt: &createdAt}
	s.Jobs[job.ID] = job
	return job, nil
}

func (s *Storage) GetJob(ctx context.Context, jobID int64) (domain.Job, error) {
	if err := ctx.Err(); err != nil {
		return domain.Job{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.Jobs[jobID]
	if !ok {
		return domain.Job{}, domain.ErrJobNotFound
	}
	return job, nil
}

func (s *Storage) UpdateStatus(ctx context.Context, jobID int64, from domain.JobStatus, to domain.JobStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.Jobs[jobID]
	if !ok {
		return domain.ErrJobNotFound
	}
	if job.Status != from {
		return fmt.Errorf("%w: expected %s, got %s", ErrJobStatusConflict, from, job.Status)
	}
	if !domain.CanTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidJobTransition, from, to)
	}
	if to == domain.JobQueued || to == domain.JobCompleted || to == domain.JobFailed || to == domain.JobCanceled {
		return fmt.Errorf("%w: use a finalization method", ErrInvalidJobTransition)
	}
	job.Status = to
	s.Jobs[jobID] = job
	return nil
}

func (s *Storage) FinishJob(ctx context.Context, jobID int64, from, to domain.JobStatus, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.Jobs[jobID]
	if !ok {
		return domain.ErrJobNotFound
	}
	if job.Status != from {
		return fmt.Errorf("%w: expected %s, got %s", ErrJobStatusConflict, from, job.Status)
	}
	if (to != domain.JobFailed && to != domain.JobCanceled) || !domain.CanTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidJobTransition, from, to)
	}
	finishedAt := time.Now()
	job.Status = to
	job.FinishedAt = &finishedAt
	job.ErrorReason = reason
	s.Jobs[jobID] = job
	return nil
}

func (s *Storage) CompleteJob(ctx context.Context, jobID int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.Jobs[jobID]
	if !ok {
		return domain.ErrJobNotFound
	}
	if job.Status != domain.JobRunning {
		return fmt.Errorf("%w: expected %s, got %s", ErrJobStatusConflict, domain.JobRunning, job.Status)
	}
	if job.Processed != job.Total {
		return fmt.Errorf("%w: processed %d of %d", ErrJobIncomplete, job.Processed, job.Total)
	}
	finishedAt := time.Now()
	job.Status = domain.JobCompleted
	job.FinishedAt = &finishedAt
	s.Jobs[jobID] = job
	return nil
}
