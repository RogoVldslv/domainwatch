package service

import (
	"context"
	"testing"
	"time"

	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
)

func TestCheckStreamNormalizesAndPreservesDuplicates(t *testing.T) {
	pool, _ := runner.New(2, time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	targets := make(chan domain.Target, 4)
	targets <- domain.Target{Domain: " Example.COM. ", Seq: 1, JobID: 42}
	targets <- domain.Target{Domain: "example.com", Seq: 2, JobID: 42}
	targets <- domain.Target{Domain: "EXAMPLE.ORG.", Seq: 3, JobID: 42}
	targets <- domain.Target{Domain: " ПРИМЕР.РФ. ", Seq: 4, JobID: 42}
	close(targets)
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		return domain.Measurement{Domain: target.Domain, Seq: target.Seq, JobID: target.JobID, Outcome: domain.ResponseReceived}, nil
	})
	got := map[int64]domain.Measurement{}
	storage := writerTestStorage{save: func(_ context.Context, batch []domain.Measurement) error {
		for _, m := range batch {
			got[m.Seq] = m
		}
		return nil
	}}
	if err := New(checker, storage, nil, 1, 5).checkStream(ctx, targets, pool, 0); err != nil {
		t.Fatal(err)
	}
	for seq, m := range got {
		if m.JobID != 42 {
			t.Errorf("seq %d: JobID = %d, want 42", seq, m.JobID)
		}
	}
	if len(got) != 4 || got[1].Domain != "example.com" || got[2].Domain != "example.com" || got[3].Domain != "example.org" || got[4].Domain != "xn--e1afmkfd.xn--p1ai" {
		t.Fatalf("results = %+v", got)
	}
}

func TestCheckStreamRejectsInvalidStoredDomain(t *testing.T) {
	pool, err := runner.New(1, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	targets := make(chan domain.Target, 1)
	targets <- domain.Target{JobID: 42, Seq: 1, Domain: "https://example.com"}
	close(targets)
	checker := checkerFunc(func(context.Context, domain.Target) (domain.Measurement, error) {
		t.Error("unexpected check")
		return domain.Measurement{}, nil
	})
	storage := writerTestStorage{save: func(context.Context, []domain.Measurement) error { t.Error("unexpected save"); return nil }}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := New(checker, storage, nil, 1, 5).checkStream(ctx, targets, pool, 42); err == nil {
		t.Fatal("expected invalid domain error")
	}
}
