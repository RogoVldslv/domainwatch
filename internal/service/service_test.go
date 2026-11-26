package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
)

type checkerFunc func(context.Context, domain.Target) (domain.Measurement, error)

func (f checkerFunc) Check(ctx context.Context, target domain.Target) (domain.Measurement, error) {
	return f(ctx, target)
}

func TestCheckStreamSavesMeasurements(t *testing.T) {
	pool, _ := runner.New(4, time.Microsecond)
	const count = 105
	targets := make(chan domain.Target, count)
	for i := int64(1); i <= count; i++ {
		targets <- domain.Target{Domain: "example.com", Seq: i, JobID: 42}
	}
	close(targets)
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		outcome := domain.ResponseReceived
		if target.Seq == 1 {
			outcome = domain.DNSError
		}
		return domain.Measurement{Domain: target.Domain, Seq: target.Seq, JobID: target.JobID, Outcome: outcome}, nil
	})
	got := make(map[int64]domain.Measurement)
	batchSizes := []int{}
	storage := writerTestStorage{save: func(_ context.Context, batch []domain.Measurement) error {
		batchSizes = append(batchSizes, len(batch))
		for _, m := range batch {
			if _, exists := got[m.Seq]; exists {
				return fmt.Errorf("duplicate seq %d", m.Seq)
			}
			got[m.Seq] = m
		}
		return nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := New(checker, storage, nil, 1, 5).checkStream(ctx, targets, pool, 0); err != nil {
		t.Fatal(err)
	}
	if len(got) != count {
		t.Fatalf("saved %d, want %d", len(got), count)
	}
	for i := int64(1); i <= count; i++ {
		m, ok := got[i]
		if !ok || m.Seq != i || m.JobID != 42 || m.Domain != "example.com" {
			t.Fatalf("seq %d: %+v", i, m)
		}
	}
	if got[1].Outcome != domain.DNSError || got[2].Outcome != domain.ResponseReceived {
		t.Fatalf("outcomes: %+v %+v", got[1], got[2])
	}
	for _, size := range batchSizes {
		if size == 0 || size > 100 {
			t.Fatalf("batch sizes = %v", batchSizes)
		}
	}
}

func TestCheckStreamReturnsCheckerError(t *testing.T) {
	pool, _ := runner.New(1, time.Millisecond)
	targets := make(chan domain.Target, 1)
	targets <- domain.Target{Domain: "example.com", Seq: 1}
	close(targets)
	want := errors.New("checker failed")
	checker := checkerFunc(func(context.Context, domain.Target) (domain.Measurement, error) { return domain.Measurement{}, want })
	storage := writerTestStorage{save: func(context.Context, []domain.Measurement) error { t.Error("unexpected save"); return nil }}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := New(checker, storage, nil, 1, 5).checkStream(ctx, targets, pool, 0); !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func TestCheckStreamStorageErrorStopsWorkers(t *testing.T) {
	pool, _ := runner.New(2, time.Microsecond)
	targets := make(chan domain.Target, 150)
	for i := int64(1); i <= 150; i++ {
		targets <- domain.Target{Domain: "example.com", Seq: i}
	}
	close(targets)
	want := errors.New("database unavailable")
	storage := writerTestStorage{save: func(context.Context, []domain.Measurement) error { return want }}
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		return domain.Measurement{Seq: target.Seq}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := New(checker, storage, nil, 1, 5).checkStream(ctx, targets, pool, 0); !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func TestCheckStreamCancellationStopsActiveCheck(t *testing.T) {
	pool, _ := runner.New(1, time.Millisecond)
	targets := make(chan domain.Target, 1)
	targets <- domain.Target{Domain: "example.com", Seq: 1}
	close(targets)
	started := make(chan struct{})
	stopped := make(chan struct{})
	checker := checkerFunc(func(ctx context.Context, _ domain.Target) (domain.Measurement, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return domain.Measurement{}, ctx.Err()
	})
	storage := writerTestStorage{save: func(context.Context, []domain.Measurement) error { t.Error("unexpected save"); return nil }}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- New(checker, storage, nil, 1, 5).checkStream(ctx, targets, pool, 0) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("checker did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("service did not stop")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("checker still running")
	}
}

type runnerFunc func(context.Context, <-chan domain.Target, chan<- domain.Measurement, func(context.Context, domain.Target) (domain.Measurement, error)) error

func (f runnerFunc) Run(ctx context.Context, targets <-chan domain.Target, out chan<- domain.Measurement, check func(context.Context, domain.Target) (domain.Measurement, error)) error {
	return f(ctx, targets, out, check)
}

func TestCheckStreamStorageFailureUnblocksSender(t *testing.T) {
	blocked := make(chan struct{})
	stopped := make(chan struct{})
	want := errors.New("storage unavailable")
	storage := writerTestStorage{save: func(ctx context.Context, _ []domain.Measurement) error {
		select {
		case <-blocked:
			return want
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	pool := runnerFunc(func(ctx context.Context, _ <-chan domain.Target, out chan<- domain.Measurement, _ func(context.Context, domain.Target) (domain.Measurement, error)) error {
		defer close(stopped)
		for i := 0; ; i++ {
			if i == 110 {
				close(blocked)
			}
			select {
			case out <- domain.Measurement{Seq: int64(i)}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := New(nil, storage, nil, 1, 5).checkStream(ctx, nil, pool, 0)
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("runner did not stop")
	}
}
