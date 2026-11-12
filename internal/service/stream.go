package service

import (
	"context"
	"fmt"

	"domainwatch/internal/domain"
)

type Runner interface {
	Run(context.Context, <-chan domain.Target, func(context.Context, domain.Target) (domain.Measurement, error), func(context.Context, domain.Measurement) error) error
}

func (s *Service) CheckStream(ctx context.Context, targets <-chan domain.Target, runner Runner, consume func(context.Context, domain.Measurement) error) error {
	if runner == nil {
		return fmt.Errorf("service.CheckStream: runner is required")
	}
	check := func(ctx context.Context, target domain.Target) (domain.Measurement, error) {
		normalized, err := domain.NormalizeDomain(target.Domain)
		if err != nil {
			return domain.Measurement{Domain: target.Domain, Seq: target.Seq, Outcome: domain.InvalidInput}, nil
		}
		target.Domain = normalized
		return s.checker.Check(ctx, target)
	}
	if err := runner.Run(ctx, targets, check, consume); err != nil {
		return fmt.Errorf("service.CheckStream: %w", err)
	}
	return nil
}
