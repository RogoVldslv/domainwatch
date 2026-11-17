package service

import (
	"context"
	"domainwatch/internal/domain"
	"errors"
	"fmt"
	"time"
)

func (s *Service) writeMeasurements(ctx context.Context, results <-chan domain.Measurement, batchSize int, flushInterval time.Duration) error {
	if batchSize <= 0 {
		return errors.New("batch size must be positive")
	}

	if flushInterval <= 0 {
		return errors.New("flush interval must be positive")
	}

	measurements := make([]domain.Measurement, 0, batchSize)
	timer := time.NewTimer(flushInterval)
	timer.Stop()
	defer timer.Stop()
	for {
		select {

		case <-ctx.Done():
			return ctx.Err()

		case <-timer.C:
			if len(measurements) == 0 {
				continue
			}
			err := s.storage.SaveMeasurements(ctx, measurements)
			if err != nil {
				return fmt.Errorf("save measurements: %w", err)
			}
			measurements = make([]domain.Measurement, 0, batchSize)

		case measurement, ok := <-results:
			if !ok {
				if len(measurements) > 0 {
					return s.storage.SaveMeasurements(ctx, measurements)
				}

				return nil
			}

			if len(measurements) == 0 { // при первом сохранении
				timer.Reset(flushInterval)
			}

			measurements = append(measurements, measurement)
			if len(measurements) == batchSize {
				timer.Stop()
				err := s.storage.SaveMeasurements(ctx, measurements)
				if err != nil {
					return fmt.Errorf("save measurements: %w", err)
				}
				measurements = make([]domain.Measurement, 0, batchSize)
			}

		}
	}
}
