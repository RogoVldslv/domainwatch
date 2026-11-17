package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"domainwatch/internal/domain"
)

type Service struct {
	checker  Checker
	storage  Storage
	runner   Runner
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	stopping bool
	wg       sync.WaitGroup
	done     chan struct{}
}

// GetMeasurements возвращает страницу результатов завершённого job
func (s *Service) GetMeasurements(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Measurement, error) {
	if s.storage == nil {
		return nil, errors.New("get measurements: storage is required")
	}
	return s.storage.GetMeasurements(ctx, jobID, afterSeq, limit)
}

func New(checker Checker, storage Storage, runner Runner) *Service {
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{checker: checker, storage: storage, runner: runner, ctx: ctx, cancel: cancel, done: make(chan struct{})}
}

// StartJob создаёт job импортирует цели и запускает проверку в фоне при ошибке после создания возвращает id job вместе с ошибкой
func (s *Service) StartJob(ctx context.Context, source TargetSource) (int64, error) {
	if ctx == nil || source == nil || s.checker == nil || s.storage == nil || s.runner == nil {
		return 0, errors.New("start job: context, source, checker, storage and runner are required")
	}
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return 0, errors.New("start job: service is stopping")
	}
	s.wg.Add(1)
	s.mu.Unlock()
	started := false
	defer func() {
		if !started {
			s.wg.Done()
		}
	}()

	importCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.ctx, cancel)
	defer func() { stop(); cancel() }()
	job, err := s.storage.CreateJob(importCtx)
	if err != nil {
		return 0, fmt.Errorf("create job: %w", err)
	}
	if err := s.loadTargets(importCtx, job.ID, source); err != nil {
		return job.ID, err
	}
	started = true
	go func() {
		defer s.wg.Done()
		if err := s.runStoredJob(s.ctx, job.ID, s.runner); err != nil {
			slog.Error("job execution failed", "job_id", job.ID, "error", err)
		}
	}()
	return job.ID, nil
}

// Close отменяет активные импорты и проверки и ждёт завершения
func (s *Service) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.stopping {
		s.stopping = true
		s.cancel()
		go func() { s.wg.Wait(); close(s.done) }()
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
