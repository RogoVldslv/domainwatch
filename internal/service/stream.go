package service

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"

	"domainwatch/internal/domain"
)

type Runner interface {
	Run(context.Context,
		<-chan domain.Target,
		chan<- domain.Measurement,
		func(context.Context, domain.Target) (domain.Measurement, error),
	) error
}

func (s *Service) checkStream(ctx context.Context, targets <-chan domain.Target, runner Runner, jobID int64) error {
	if runner == nil {
		return fmt.Errorf("service.checkStream: runner is required")
	}
	check := func(ctx context.Context, target domain.Target) (domain.Measurement, error) {
		if jobID != 0 && target.JobID != jobID {
			return domain.Measurement{}, fmt.Errorf("target job ID %d does not match job %d", target.JobID, jobID)
		}
		normalized, err := domain.NormalizeDomain(target.Domain)
		if err != nil {
			return domain.Measurement{}, fmt.Errorf("invalid stored domain at seq %d: %w", target.Seq, err)
		}
		target.Domain = normalized
		measurement, err := s.checker.Check(ctx, target)
		if err == nil && jobID != 0 && (measurement.JobID != target.JobID || measurement.Seq != target.Seq) {
			return domain.Measurement{}, fmt.Errorf("checker returned an incorrect target identity")
		}
		return measurement, err
	}

	outputCh := make(chan domain.Measurement, 10)
	group, groupCtx := errgroup.WithContext(ctx)

	group.Go(func() error {
		if err := runner.Run(groupCtx, targets, outputCh, check); err != nil {
			return err
		}
		close(outputCh)
		return nil
	})

	group.Go(func() error {
		return s.writeMeasurements(groupCtx, outputCh, 100, time.Second)
	})

	if err := group.Wait(); err != nil {
		return fmt.Errorf("service.checkStream: %w", err)
	}

	return nil
}
