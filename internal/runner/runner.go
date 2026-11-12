package runner

import (
	"context"
	"fmt"
	"sync"
	"time"

	"domainwatch/internal/domain"
)

type Pool struct {
	workers  int
	interval time.Duration
}

func New(workers int, interval time.Duration) (*Pool, error) {
	if workers <= 0 || interval <= 0 {
		return nil, fmt.Errorf("runner: workers and interval must be positive")
	}
	return &Pool{workers: workers, interval: interval}, nil
}

type checkResult struct {
	measurement domain.Measurement
	seq         int64
	err         error
}

func (p *Pool) Run(ctx context.Context, targets <-chan domain.Target, check func(context.Context, domain.Target) (domain.Measurement, error), consume func(context.Context, domain.Measurement) error) error {
	if targets == nil || check == nil || consume == nil {
		return fmt.Errorf("runner: targets, checker and consumer are required")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	results := make(chan checkResult, p.workers)
	var wg sync.WaitGroup
	wg.Add(p.workers)
	for i := 0; i < p.workers; i++ {
		go func() {
			defer wg.Done()
			for {
				var target domain.Target
				select {
				case <-ctx.Done():
					return
				case next, ok := <-targets:
					if !ok {
						return
					}
					target = next
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
				measurement, err := check(ctx, target)
				select {
				case <-ctx.Done():
					return
				case results <- checkResult{measurement: measurement, seq: target.Seq, err: err}:
				}
				if err != nil {
					return
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(results); close(done) }()
	var runErr error
receive:
	for {
		select {
		case <-ctx.Done():
			runErr = ctx.Err()
			break receive
		case result, ok := <-results:
			if !ok {
				break receive
			}
			if result.err != nil {
				runErr = fmt.Errorf("runner: check seq %d: %w", result.seq, result.err)
				break receive
			}
			if err := consume(ctx, result.measurement); err != nil {
				runErr = fmt.Errorf("runner: consume seq %d: %w", result.seq, err)
				break receive
			}
		}
	}
	cancel()
	<-done
	return runErr
}
