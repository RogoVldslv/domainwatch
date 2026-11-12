package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
)

type checkerFunc func(context.Context, domain.Target) (domain.Measurement, error)

func (f checkerFunc) Check(ctx context.Context, target domain.Target) (domain.Measurement, error) {
	return f(ctx, target)
}

func TestCheckStreamKeepsNetworkFailuresAsMeasurements(t *testing.T) {
	pool, err := runner.New(2, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	targets := make(chan domain.Target, 2)
	targets <- domain.Target{Domain: "first.example", Seq: 1}
	targets <- domain.Target{Domain: "second.example", Seq: 2}
	close(targets)
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		outcome := domain.ResponseReceived
		if target.Seq == 1 {
			outcome = domain.DNSError
		}
		return domain.Measurement{Domain: target.Domain, Seq: target.Seq, Outcome: outcome}, nil
	})
	got := make(map[int64]domain.Measurement)
	err = New(checker).CheckStream(context.Background(), targets, pool, func(_ context.Context, m domain.Measurement) error {
		got[m.Seq] = m
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1].Outcome != domain.DNSError || got[2].Outcome != domain.ResponseReceived {
		t.Fatalf("measurements = %+v", got)
	}
}

func TestCheckStreamReturnsCheckerError(t *testing.T) {
	pool, err := runner.New(1, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	targets := make(chan domain.Target, 1)
	targets <- domain.Target{Domain: "example.com", Seq: 1}
	close(targets)
	want := errors.New("checker failed")
	checker := checkerFunc(func(context.Context, domain.Target) (domain.Measurement, error) { return domain.Measurement{}, want })
	err = New(checker).CheckStream(context.Background(), targets, pool, func(context.Context, domain.Measurement) error { return nil })
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}
