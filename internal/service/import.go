package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"domainwatch/internal/domain"

	"golang.org/x/sync/errgroup"
)

type TargetSource interface {
	ReadTargets(ctx context.Context, output chan<- domain.Target) error
}

func (s *Service) loadTargets(
	ctx context.Context,
	jobID int64,
	source TargetSource,
) error {
	targets := make(chan domain.Target, 100)

	group, groupCtx := errgroup.WithContext(ctx)

	// Первая горутина получает таргеты из источника
	group.Go(func() error {
		defer close(targets)
		return source.ReadTargets(groupCtx, targets)
	})

	// Вторая собирает цели в пачки и сохраняет
	group.Go(func() error {
		return s.importTargets(groupCtx, jobID, targets)
	})

	if err := group.Wait(); err != nil {
		return s.failImport(ctx, jobID, err)
	}
	if err := ctx.Err(); err != nil {
		return s.failImport(ctx, jobID, err)
	}
	if err := s.storage.FinishImport(ctx, jobID); err != nil {
		return s.failImport(ctx, jobID, fmt.Errorf("finish import: %w", err))
	}
	return nil
}

func (s *Service) failImport(ctx context.Context, jobID int64, cause error) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	finishErr := s.storage.FinishJob(cleanupCtx, jobID, domain.JobUploading, domain.JobFailed, "import_failed")
	if finishErr == nil {
		return cause
	}
	job, readErr := s.storage.GetJob(cleanupCtx, jobID)
	if readErr != nil {
		return errors.Join(cause, fmt.Errorf("finish failed import: %w", finishErr), fmt.Errorf("read job status after finalization: %w", readErr))
	}
	return errors.Join(cause, fmt.Errorf("finish failed import: %w (current job status: %s)", finishErr, job.Status))
}

func (s *Service) importTargets(ctx context.Context, jobID int64, targets <-chan domain.Target) error {
	if jobID <= 0 || targets == nil || s.storage == nil {
		return errors.New("import targets: job ID targets and storage are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	const batchSize = 100
	batch := make([]domain.Target, 0, batchSize)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case target, ok := <-targets:
			if !ok {
				if len(batch) > 0 {
					if err := s.storage.SaveBatchTargets(ctx, batch); err != nil {
						return fmt.Errorf("import targets: save batch: %w", err)
					}
				}
				return nil
			}
			target.JobID = jobID
			normalized, err := domain.NormalizeDomain(target.Domain)
			if err != nil {
				return fmt.Errorf("import targets: %w at seq %d: %w", domain.ErrInvalidDomain, target.Seq, err)
			}
			target.Domain = normalized
			batch = append(batch, target)
			if len(batch) == batchSize {
				if err := s.storage.SaveBatchTargets(ctx, batch); err != nil {
					return fmt.Errorf("import targets: save batch: %w", err)
				}
				batch = batch[:0]
			}
		}
	}
}
