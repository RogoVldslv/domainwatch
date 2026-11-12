package service

import (
	"context"
	"testing"
	"time"

	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
)

func TestCheckStreamNormalizesAndPreservesDuplicates(t *testing.T) {
	pool, err := runner.New(2, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	targets := make(chan domain.Target, 4)
	targets <- domain.Target{Domain: " Example.COM. ", Seq: 1}
	targets <- domain.Target{Domain: "example.com", Seq: 2}
	targets <- domain.Target{Domain: "https://example.com", Seq: 3}
	targets <- domain.Target{Domain: " ПРИМЕР.РФ. ", Seq: 4}
	close(targets)
	checker := checkerFunc(func(_ context.Context, target domain.Target) (domain.Measurement, error) {
		return domain.Measurement{Domain: target.Domain, Seq: target.Seq, Outcome: domain.ResponseReceived}, nil
	})
	got := map[int64]domain.Measurement{}
	err = New(checker).CheckStream(ctx, targets, pool, func(_ context.Context, m domain.Measurement) error { got[m.Seq] = m; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 || got[1].Domain != "example.com" || got[2].Domain != "example.com" || got[3].Outcome != domain.InvalidInput || got[4].Domain != "xn--e1afmkfd.xn--p1ai" {
		t.Fatalf("results = %+v", got)
	}
}
