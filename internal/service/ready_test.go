package service

import (
	"context"
	"errors"
	"testing"
	"time"
)

type readyTestStorage struct {
	Storage
	ping func(context.Context) error
}

func (s readyTestStorage) Ping(ctx context.Context) error { return s.ping(ctx) }

func TestReady(t *testing.T) {
	t.Run("database available", func(t *testing.T) {
		svc := New(nil, readyTestStorage{ping: func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("ping has no deadline")
			}
			return nil
		}}, nil, 1, 5)
		defer svc.cancel()
		if err := svc.Ready(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("database unavailable", func(t *testing.T) {
		want := errors.New("database unavailable")
		svc := New(nil, readyTestStorage{ping: func(context.Context) error { return want }}, nil, 1, 5)
		defer svc.cancel()
		if err := svc.Ready(context.Background()); !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	})
	t.Run("request canceled while ping waits", func(t *testing.T) {
		started := make(chan struct{})
		svc := New(nil, readyTestStorage{ping: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}}, nil, 1, 5)
		defer svc.cancel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- svc.Ready(ctx) }()
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("ping did not start")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v, want context canceled", err)
			}
		case <-time.After(time.Second):
			t.Fatal("ready did not stop")
		}
	})
	t.Run("service stopped", func(t *testing.T) {
		svc := New(nil, readyTestStorage{ping: func(context.Context) error { t.Error("unexpected ping"); return nil }}, nil, 1, 5)
		if err := svc.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := svc.Ready(context.Background()); err == nil {
			t.Fatal("stopped service reported ready")
		}
	})
}
