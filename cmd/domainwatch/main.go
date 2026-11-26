package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"domainwatch/internal/checker/httpcheck"
	"domainwatch/internal/config"
	"domainwatch/internal/runner"
	"domainwatch/internal/service"
	"domainwatch/internal/storage/postgresql"
	"domainwatch/internal/transport/httpapi"

	"github.com/jackc/pgx/v5/pgxpool"
)

func run() error {
	databaseURL := os.Getenv("DOMAINWATCH_DATABASE_URL")
	if databaseURL == "" {
		return errors.New("set DOMAINWATCH_DATABASE_URL")
	}
	cfg, err := config.Load("config.json")
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return fmt.Errorf("connect to database: %w", err)
	}
	checker := httpcheck.New()
	defer checker.CloseIdleConnections()
	workers, err := runner.New(cfg.WorkersPerJob, 100*time.Millisecond)
	if err != nil {
		pool.Close()
		return err
	}
	svc := service.New(checker, postgresql.New(pool), workers, cfg.MaxParallelJobs, cfg.MaxQueuedJobs)
	server := &http.Server{
		Addr:              "127.0.0.1:8080",
		Handler:           httpapi.New(svc).Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()
	slog.Info("server starting", "address", server.Addr)
	select {
	case <-ctx.Done():
	case err = <-serverErr:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = server.Close()
	}
	closeErr := svc.Close(shutdownCtx)
	if closeErr == nil {
		pool.Close()
	}
	return errors.Join(err, shutdownErr, closeErr)
}

func main() {
	if err := run(); err != nil {
		slog.Error("domainwatch failed", "error", err)
		os.Exit(1)
	}
}
