package service

import (
	"context"
	"domainwatch/internal/domain"
	"fmt"
)

type Service struct {
	checker Checker
}

func New(checker Checker) *Service {
	return &Service{checker}
}

func (s *Service) CheckAll(ctx context.Context, targets []domain.Target) ([]domain.Measurement, error) {
	const op = "service.CheckAll"
	measurements := make([]domain.Measurement, 0, len(targets))
	var measurement domain.Measurement
	var err error
	for _, v := range targets {
		err = ctx.Err()
		if err != nil {
			return measurements, fmt.Errorf("%s:%w", op, err)
		}
		normalized, normalizeErr := domain.NormalizeDomain(v.Domain)
		if normalizeErr != nil {
			measurements = append(measurements, domain.Measurement{Domain: v.Domain, Seq: v.Seq, Outcome: domain.InvalidInput})
			continue
		}
		v.Domain = normalized

		measurement, err = s.checker.Check(ctx, v)

		if err != nil {
			return measurements, fmt.Errorf("%s:%w", op, err)
		}

		measurements = append(measurements, measurement)

	}
	return measurements, nil
}
