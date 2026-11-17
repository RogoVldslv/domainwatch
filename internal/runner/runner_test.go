package runner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"domainwatch/internal/domain"
)

func TestPoolChecksTargetsAndLimitsConcurrency(t *testing.T) {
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
	seen := map[int64]int{}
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
		seen[target.Seq]++
		active--
		mu.Unlock()
		return domain.Measurement{Seq: target.Seq}, nil
	}
	output := make(chan domain.Measurement, 3)
	done := make(chan error, 1)
	go func() { done <- pool.Run(ctx, targets, output, check) }()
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
	got := map[int64]bool{}
	for len(output) > 0 {
		m := <-output
		got[m.Seq] = true
	}
	if len(got) != 3 || !got[1] || !got[2] || !got[3] {
		t.Fatalf("output = %v", got)
	}
	if len(seen) != 3 || seen[1] != 1 || seen[2] != 1 || seen[3] != 1 {
		t.Fatalf("results = %v", seen)
	}
	if maxActive != 2 {
		t.Fatalf("max active = %d, want 2", maxActive)
	}
}

func TestPoolReturnsCheckerError(t *testing.T) {
	p, _ := New(2, time.Millisecond)
	targets := make(chan domain.Target, 1)
	targets <- domain.Target{Seq: 7}
	close(targets)
	want := errors.New("check failure")
	err := p.Run(context.Background(), targets, make(chan domain.Measurement, 1), func(context.Context, domain.Target) (domain.Measurement, error) {
		return domain.Measurement{}, want
	})
	if !errors.Is(err, want) {
		t.Fatalf("error = %v", err)
	}
}

func TestPoolCancellationWhileWaitingForInput(t *testing.T) {
	p, _ := New(2, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	targets := make(chan domain.Target)
	done := make(chan error, 1)
	go func() {
		done <- p.Run(ctx, targets, make(chan domain.Measurement, 1), func(context.Context, domain.Target) (domain.Measurement, error) { return domain.Measurement{}, nil })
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

func TestPoolCancellationWhileCheckIsBlocked(t *testing.T) {
	p, _ := New(2, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	targets := make(chan domain.Target, 1)
	targets <- domain.Target{Seq: 1}
	close(targets)
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- p.Run(ctx, targets, make(chan domain.Measurement, 1), func(ctx context.Context, _ domain.Target) (domain.Measurement, error) {
			close(started)
			<-ctx.Done()
			return domain.Measurement{}, ctx.Err()
		})
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("check did not start")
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

func TestPoolCancellationWhileOutputBlocked(t *testing.T) {
	p, _ := New(1, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	targets := make(chan domain.Target, 1)
	targets <- domain.Target{Seq: 1}
	close(targets)
	checked := make(chan struct{})
	output := make(chan domain.Measurement)
	done := make(chan error, 1)
	go func() {
		done <- p.Run(ctx, targets, output, func(context.Context, domain.Target) (domain.Measurement, error) {
			close(checked)
			return domain.Measurement{Seq: 1}, nil
		})
	}()
	select {
	case <-checked:
	case <-time.After(3 * time.Second):
		t.Fatal("check did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("runner did not stop")
	}
}
