package service

import (
	"context"
	"errors"
	"testing"

	"domainwatch/internal/checker/simulated"
	"domainwatch/internal/domain"
)

type checkerFunc func(context.Context, domain.Target) (domain.Measurement, error)

func (f checkerFunc) Check(ctx context.Context, target domain.Target) (domain.Measurement, error) {
	return f(ctx, target)
}

func TestCheckAllContinuesAfterDNSFailure(t *testing.T) {
	targets := []domain.Target{{Domain: "first.example"}, {Domain: "second.example"}}
	var calls []string
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		calls = append(calls, target.Domain)
		outcome := domain.ResponseReceived
		if target.Domain == "first.example" {
			outcome = domain.DNSError
		}
		return domain.Measurement{Domain: target.Domain, Outcome: outcome}, nil
	})

	got, err := New(checker).CheckAll(context.Background(), targets)
	if err != nil {
		t.Fatalf("CheckAll: %v", err)
	}
	if len(calls) != 2 || calls[0] != targets[0].Domain || calls[1] != targets[1].Domain {
		t.Fatalf("call order = %v, want first then second", calls)
	}
	if len(got) != 2 || got[0].Domain != targets[0].Domain || got[0].Outcome != domain.DNSError || got[1].Domain != targets[1].Domain || got[1].Outcome != domain.ResponseReceived {
		t.Fatalf("unexpected measurements: %+v", got)
	}
}

func TestCheckAllReturnsPartialResultsOnError(t *testing.T) {
	targets := []domain.Target{{Domain: "first.example"}, {Domain: "second.example"}, {Domain: "third.example"}}
	wantErr := errors.New("checker failed")
	calls := 0
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		calls++
		if calls == 2 {
			return domain.Measurement{Domain: target.Domain}, wantErr
		}
		return domain.Measurement{Domain: target.Domain, Outcome: domain.ResponseReceived}, nil
	})

	got, err := New(checker).CheckAll(context.Background(), targets)
	if !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want wrapped %v", err, wantErr)
	}
	if calls != 2 || len(got) != 1 || got[0].Domain != targets[0].Domain {
		t.Fatalf("calls = %d, measurements = %+v; want two calls and first result", calls, got)
	}
}

func TestCheckAllStopsBeforeNextTargetWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	targets := []domain.Target{{Domain: "first.example"}, {Domain: "second.example"}}
	calls := 0
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		calls++
		cancel()
		return domain.Measurement{Domain: target.Domain, Outcome: domain.ResponseReceived}, nil
	})

	got, err := New(checker).CheckAll(ctx, targets)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if calls != 1 || len(got) != 1 || got[0].Domain != targets[0].Domain {
		t.Fatalf("calls = %d, measurements = %+v; want one call and first result", calls, got)
	}
}

func TestCheckAllSucceedsWhenLastResultArrivesAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		cancel()
		return domain.Measurement{Domain: target.Domain, Outcome: domain.ResponseReceived}, nil
	})

	got, err := New(checker).CheckAll(ctx, []domain.Target{{Domain: "last.example"}})
	if err != nil || len(got) != 1 || got[0].Domain != "last.example" {
		t.Fatalf("measurements = %+v, error = %v; want last result and nil error", got, err)
	}
}

func TestCheckAllWithSimulatorKeepsRepeatedTargetsDistinct(t *testing.T) {
	checker, err := simulated.New(42, 0)
	if err != nil {
		t.Fatal(err)
	}
	targets := []domain.Target{{Domain: "example.com", Seq: 1}, {Domain: "example.com", Seq: 2}}
	got, err := New(checker).CheckAll(context.Background(), targets)
	if err != nil || len(got) != 2 || got[0].Seq != 1 || got[1].Seq != 2 || got[0].Domain != targets[0].Domain || got[1].Domain != targets[1].Domain {
		t.Fatalf("measurements = %+v, error = %v", got, err)
	}
}

func TestCheckAllNormalizesAndContinuesAfterInvalidInput(t *testing.T) {
	var checked []domain.Target
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		checked = append(checked, target)
		return domain.Measurement{Domain: target.Domain, Seq: target.Seq, Outcome: domain.ResponseReceived}, nil
	})
	targets := []domain.Target{
		{Domain: "  ПРИМЕР.РФ. ", Seq: 1},
		{Domain: "https://example.com", Seq: 2},
		{Domain: " Example.COM. ", Seq: 3},
	}
	got, err := New(checker).CheckAll(context.Background(), targets)
	if err != nil || len(got) != 3 || len(checked) != 2 {
		t.Fatalf("results = %+v, checked = %+v, err = %v", got, checked, err)
	}
	if checked[0].Domain != "xn--e1afmkfd.xn--p1ai" || checked[0].Seq != 1 || checked[1].Domain != "example.com" || checked[1].Seq != 3 {
		t.Fatalf("unexpected checker inputs: %+v", checked)
	}
	if got[1].Outcome != domain.InvalidInput || got[1].Seq != 2 || got[1].Domain != targets[1].Domain {
		t.Fatalf("unexpected invalid input result: %+v", got[1])
	}
	if targets[0].Domain != "  ПРИМЕР.РФ. " {
		t.Fatalf("input was changed: %+v", targets[0])
	}
}
