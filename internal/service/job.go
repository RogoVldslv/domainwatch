package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"domainwatch/internal/domain"

	"golang.org/x/sync/errgroup"
)

func (s *Service) runStoredJob(ctx context.Context, jobID int64, runner Runner) error {
	if jobID <= 0 || runner == nil || s.storage == nil || s.checker == nil {
		return errors.New("run stored job: job ID, runner, checker and storage are required")
	}
	if err := s.storage.UpdateStatus(ctx, jobID, domain.JobQueued, domain.JobRunning); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		status, reason := domain.JobFailed, "execution_failed"
		if errors.Is(ctx.Err(), context.Canceled) {
			status, reason = domain.JobCanceled, "canceled"
		}
		if finishErr := s.storage.FinishJob(cleanupCtx, jobID, domain.JobQueued, status, reason); finishErr != nil {
			return errors.Join(fmt.Errorf("start job: %w", err), fmt.Errorf("finalize queued job: %w", finishErr))
		}
		return fmt.Errorf("start job: %w", err)
	}
	targets := make(chan domain.Target, 100)
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		defer close(targets)
		if err := s.sendStoredTargets(groupCtx, jobID, targets); err != nil {
			return err
		}

		return nil
	})
	group.Go(func() error { return s.checkStream(groupCtx, targets, runner, jobID) })
	runErr := group.Wait()
	if runErr == nil && ctx.Err() != nil {
		runErr = ctx.Err()
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if runErr == nil {
		if err := s.storage.CompleteJob(cleanupCtx, jobID); err == nil {
			return nil
		} else {
			runErr = fmt.Errorf("complete job: %w", err)
		}
	}
	status, reason := domain.JobFailed, "execution_failed"
	if errors.Is(runErr, context.Canceled) && errors.Is(ctx.Err(), context.Canceled) {
		status, reason = domain.JobCanceled, "canceled"
	}
	if err := s.storage.FinishJob(cleanupCtx, jobID, domain.JobRunning, status, reason); err != nil {
		return errors.Join(runErr, fmt.Errorf("finalize job: %w", err))
	}
	return runErr
}

func (s *Service) sendStoredTargets(ctx context.Context, jobID int64, output chan<- domain.Target) error {
	const pageSize = 100
	var afterSeq int64
	for {
		page, err := s.storage.GetTargets(ctx, jobID, afterSeq, pageSize)
		if err != nil {
			return fmt.Errorf("read targets: %w", err)
		}
		if len(page) > pageSize {
			return errors.New("read targets: page exceeds limit")
		}
		if len(page) == 0 {
			return nil
		}
		for _, target := range page {
			if target.JobID != jobID || target.Seq <= afterSeq {
				return errors.New("read targets: invalid page order or job ID")
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case output <- target:
			}
			afterSeq = target.Seq
		}
		if len(page) < pageSize {
			return nil
		}
	}
}
