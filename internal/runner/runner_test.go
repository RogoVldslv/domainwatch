package runner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"domainwatch/internal/domain"
)

func TestPoolStreamResultsAndLimit(t *testing.T) {
	pool, err := New(2, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	targets := make(chan domain.Target, 3)
	for i := int64(1); i <= 3; i++ {
		targets <- domain.Target{Seq: i}
	}
	close(targets)
	var mu sync.Mutex
	active, maxActive := 0, 0
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	check := func(ctx context.Context, target domain.Target) (domain.Measurement, error) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
			return domain.Measurement{}, ctx.Err()
		}
		select {
		case <-release:
		case <-ctx.Done():
			return domain.Measurement{}, ctx.Err()
		}
		mu.Lock()
		active--
		mu.Unlock()
		return domain.Measurement{Seq: target.Seq}, nil
	}
	seen := map[int64]bool{}
	done := make(chan error, 1)
	go func() {
		done <- pool.Run(ctx, targets, check, func(_ context.Context, m domain.Measurement) error {
			if seen[m.Seq] {
				return errors.New("duplicate")
			}
			seen[m.Seq] = true
			return nil
		})
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("workers did not start")
		}
	}
	close(release)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("third check did not start")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(seen) != 3 || !seen[1] || !seen[2] || !seen[3] {
		t.Fatalf("results = %v", seen)
	}
	if maxActive != 2 {
		t.Fatalf("max active = %d, want 2", maxActive)
	}
}

func TestPoolReturnsConsumerAndCheckerErrors(t *testing.T) {
	for _, kind := range []string{"check", "consume"} {
		t.Run(kind, func(t *testing.T) {
			p, _ := New(2, time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			targets := make(chan domain.Target, 1)
			targets <- domain.Target{Seq: 7}
			close(targets)
			want := errors.New(kind + " failure")
			check := func(context.Context, domain.Target) (domain.Measurement, error) {
				if kind == "check" {
					return domain.Measurement{}, want
				}
				return domain.Measurement{Seq: 7}, nil
			}
			consume := func(context.Context, domain.Measurement) error {
				if kind == "consume" {
					return want
				}
				return nil
			}
			if err := p.Run(ctx, targets, check, consume); !errors.Is(err, want) {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestPoolCancellationWhileWaitingForInput(t *testing.T) {
	p, _ := New(2, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	targets := make(chan domain.Target)
	done := make(chan error, 1)
	go func() {
		done <- p.Run(ctx, targets, func(context.Context, domain.Target) (domain.Measurement, error) { return domain.Measurement{}, nil }, func(context.Context, domain.Measurement) error { return nil })
	}()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pool did not stop")
	}
}

func TestPoolCancellationWhileConsumerIsBlocked(t *testing.T) {
	p, _ := New(2, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	targets := make(chan domain.Target, 6)
	for i := int64(0); i < 6; i++ {
		targets <- domain.Target{Seq: i}
	}
	close(targets)
	consumerStarted := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- p.Run(ctx, targets,
			func(_ context.Context, target domain.Target) (domain.Measurement, error) {
				return domain.Measurement{Seq: target.Seq}, nil
			},
			func(ctx context.Context, _ domain.Measurement) error {
				close(consumerStarted)
				<-ctx.Done()
				return ctx.Err()
			})
	}()
	select {
	case <-consumerStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("consumer did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pool did not stop after cancellation")
	}
}
