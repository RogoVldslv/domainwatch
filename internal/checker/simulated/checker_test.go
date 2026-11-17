package simulated

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"domainwatch/internal/domain"
)

func TestRepeatableOutcomesAndDelays(t *testing.T) {
	first, err := New(42, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(42, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for seq := int64(0); seq < 100; seq++ {
		target := domain.Target{Domain: "example.com", Seq: seq, JobID: 42}
		got, delay := first.result(target)
		want, wantDelay := second.result(target)
		if got != want || delay != wantDelay || got.Duration != delay || delay < 0 || delay > time.Second {
			t.Fatalf("seq %d: got %+v %v, want %+v %v", seq, got, delay, want, wantDelay)
		}
		if got.JobID != target.JobID {
			t.Fatalf("seq %d: JobID = %d, want %d", seq, got.JobID, target.JobID)
		}
		if got.Outcome != domain.ResponseReceived && got.HTTPStatus != 0 {
			t.Fatalf("seq %d: non-HTTP outcome has status %d", seq, got.HTTPStatus)
		}
	}
}

func TestOrderAndConcurrentUse(t *testing.T) {
	c, err := New(123, 0)
	if err != nil {
		t.Fatal(err)
	}
	const count = 100
	want := make([]domain.Measurement, count)
	for i := range want {
		want[i], err = c.Check(context.Background(), domain.Target{Domain: "example.com", Seq: int64(i)})
		if err != nil {
			t.Fatal(err)
		}
	}
	got := make([]domain.Measurement, count)
	var wg sync.WaitGroup
	for i := count - 1; i >= 0; i-- {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var checkErr error
			got[i], checkErr = c.Check(context.Background(), domain.Target{Domain: "example.com", Seq: int64(i)})
			if checkErr != nil {
				t.Errorf("seq %d: %v", i, checkErr)
			}
		}(i)
	}
	wg.Wait()
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("seq %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

type observedContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *observedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestCancellationDuringDelay(t *testing.T) {
	c, err := New(42, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	target := domain.Target{Domain: "example.com", Seq: 1}
	_, delay := c.result(target)
	if delay < time.Minute {
		t.Fatalf("test requires long delay, got %v", delay)
	}
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &observedContext{Context: base, waiting: make(chan struct{})}
	result := make(chan error, 1)
	go func() { _, checkErr := c.Check(ctx, target); result <- checkErr }()
	<-ctx.waiting
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func TestConstructorRejectsNegativeDelay(t *testing.T) {
	if _, err := New(1, -1); err == nil {
		t.Fatal("expected error")
	}
}
