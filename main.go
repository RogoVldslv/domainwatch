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
	op := "main.run"
	databaseURL := os.Getenv("DOMAINWATCH_DATABASE_URL")
	if databaseURL == "" {
		return fmt.Errorf("%s: set DOMAINWATCH_DATABASE_URL environment variable", op)
	}
	cfg, err := config.Load("config.json")
	if err != nil {
		return fmt.Errorf("%s: load config: %w", op, err)
	}
	slog.Info("configuration loaded",
		"op", op,
		"max_parallel_jobs", cfg.MaxParallelJobs,
		"max_queued_jobs", cfg.MaxQueuedJobs,
		"workers_per_job", cfg.WorkersPerJob,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("%s: create database pool: %w", op, err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return fmt.Errorf("%s: connect to database: %w", op, err)
	}
	slog.Info("connected to database", "op", op)

	checker := httpcheck.New()
	defer checker.CloseIdleConnections()

	workers, err := runner.New(cfg.WorkersPerJob, 100*time.Millisecond)
	if err != nil {
		pool.Close()
		return fmt.Errorf("%s: init runner: %w", op, err)
	}

	svc := service.New(checker, postgresql.New(pool), workers, cfg.MaxParallelJobs, cfg.MaxQueuedJobs)

	addr := os.Getenv("DOMAINWATCH_ADDR")
	if addr == "" {
		addr = ":8080"
	}

	server := &http.Server{
		Addr:              addr,
		Handler:           httpapi.New(svc).Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.ListenAndServe()
	}()
	slog.Info("server starting", "op", op, "address", server.Addr)

	select {
	case <-ctx.Done():
		slog.Info("shutdown signal received", "op", op)
	case err = <-serverErr:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	slog.Info("shutting down HTTP server", "op", op)
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		slog.Error("server shutdown failed, forcing close", "op", op, "error", shutdownErr)
		_ = server.Close()
	}

	slog.Info("closing service and waiting for jobs", "op", op)
	closeErr := svc.Close(shutdownCtx)
	if closeErr != nil {
		slog.Error("service close failed", "op", op, "error", closeErr)
	}

	pool.Close()
	slog.Info("database pool closed, application stopped", "op", op)

	return errors.Join(err, shutdownErr, closeErr)
}

func main() {
	op := "main.main"
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	if err := run(); err != nil {
		slog.Error("domainwatch terminated with error", "op", op, "error", err)
		os.Exit(1)
	}
}
