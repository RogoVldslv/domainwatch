package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"domainwatch/internal/domain"
)

type jobControl struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type Service struct {
	checker      Checker
	storage      Storage
	runner       Runner
	ctx          context.Context
	cancel       context.CancelFunc
	mu           sync.Mutex
	stopping     bool
	wg           sync.WaitGroup
	done         chan struct{}
	jobCancels   map[int64]jobControl // управление отменой
	runningSlots chan struct{}        // для проверки свободного места на выполнение джобы
	queuedSlots  chan struct{}        // для проверки свободного места в очереди джобов
}

func (s *Service) GetMeasurements(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Measurement, error) {
	if s.storage == nil {
		return nil, errors.New("get measurements: storage is required")
	}
	return s.storage.GetMeasurements(ctx, jobID, afterSeq, limit)
}

func New(checker Checker, storage Storage, runner Runner, maxParallelJobs int, maxQueuedJobs int) *Service {
	if maxParallelJobs <= 0 {
		maxParallelJobs = 1
	}
	if maxQueuedJobs <= 0 {
		maxQueuedJobs = 5
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{checker: checker,
		storage:      storage,
		runner:       runner,
		ctx:          ctx,
		cancel:       cancel,
		done:         make(chan struct{}),
		jobCancels:   make(map[int64]jobControl),
		runningSlots: make(chan struct{}, maxParallelJobs),
		queuedSlots:  make(chan struct{}, maxQueuedJobs),
	}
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

	select {
	case s.queuedSlots <- struct{}{}:
		// Место в очереди есть дём дальше
	default:
		// Мест нет, выходим с ошибкой
		s.mu.Unlock()
		return 0, domain.ErrQueueFull
	}

	s.wg.Add(1)
	s.mu.Unlock()
	started := false
	defer func() {
		if !started {
			s.wg.Done()
			<-s.queuedSlots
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

	jobCtx, cancelJob := context.WithCancel(s.ctx)

	ctrlJob := jobControl{cancel: cancelJob, done: make(chan struct{})}

	s.mu.Lock()
	s.jobCancels[job.ID] = ctrlJob
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		defer close(ctrlJob.done)

		defer func() {
			s.mu.Lock()
			delete(s.jobCancels, job.ID)
			s.mu.Unlock()

			cancelJob()
		}()

		select {
		case <-jobCtx.Done():
			<-s.queuedSlots
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), 5*time.Second)
			defer cancel()
			_ = s.storage.FinishJob(cleanupCtx, job.ID, domain.JobQueued, domain.JobCanceled, "canceled")
			return
		case s.runningSlots <- struct{}{}:
			<-s.queuedSlots
		}
		defer func() {
			<-s.runningSlots
		}()

		if err := s.runStoredJob(jobCtx, job.ID, s.runner); err != nil {
			op := "service.StartJob"
			slog.Error("job execution failed", "op", op, "job_id", job.ID, "error", err)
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

func (s *Service) GetJob(ctx context.Context, jobID int64) (domain.Job, error) {
	job, err := s.storage.GetJob(ctx, jobID)
	if err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func (s *Service) CancelJob(ctx context.Context, jobID int64) error {
	s.mu.Lock()
	jobController, ok := s.jobCancels[jobID]
	s.mu.Unlock()

	if ok {
		jobController.cancel()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-jobController.done: // джоба завершилась
		}
	}

	job, err := s.storage.GetJob(ctx, jobID)
	if err != nil {
		return err
	}

	if job.Status == domain.JobCanceled {
		return nil
	}
	return domain.ErrJobNotCancelable
}

func (s *Service) Ready(ctx context.Context) error {
	s.mu.Lock()
	stopping := s.stopping
	s.mu.Unlock()
	if stopping {
		return errors.New("service is stopping")
	}
	if s.storage == nil {
		return errors.New("storage is required")
	}
	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.storage.Ping(pingCtx); err != nil {
		return fmt.Errorf("storage is not ready: %w", err)
	}
	s.mu.Lock()
	stopping = s.stopping
	s.mu.Unlock()
	if stopping {
		return errors.New("service is stopping")
	}
	return nil
}
