package postgresql

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"domainwatch/internal/checker/simulated"
	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
	"domainwatch/internal/service"
)

func integrationStorage(t *testing.T) (*Storage, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("DOMAINWATCH_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("DOMAINWATCH_TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("domainwatch_test_%d", time.Now().UnixNano())
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
		admin.Close()
	})
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	migration, err := os.ReadFile("../../../migrations/000001_create_domainwatch.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(migration)); err != nil {
		t.Fatal(err)
	}
	return New(pool), pool
}

func TestPostgresJobAndMeasurements(t *testing.T) {
	s, pool := integrationStorage(t)
	ctx := context.Background()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.GetJob(ctx, job.ID)
	if err != nil || got.Status != domain.JobUploading || got.CreatedAt == nil {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO targets (job_id, seq, domain) VALUES ($1, 1, 'example.com'), ($1, 2, 'example.org')`, job.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishImport(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateStatus(ctx, job.ID, domain.JobQueued, domain.JobRunning); err != nil {
		t.Fatal(err)
	}
	one := domain.Measurement{JobID: job.ID, Seq: 1, Domain: "example.com", Outcome: domain.ResponseReceived, HTTPStatus: 200, Duration: time.Millisecond}
	two := domain.Measurement{JobID: job.ID, Seq: 2, Domain: "example.org", Outcome: domain.DNSError}
	if err := s.SaveMeasurements(ctx, []domain.Measurement{one, one, two}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveMeasurements(ctx, []domain.Measurement{one}); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetJob(ctx, job.ID)
	if err != nil || got.Processed != 2 {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
	measurement, err := s.GetMeasurement(ctx, 1, job.ID)
	if err != nil || measurement.HTTPStatus != 200 || measurement.Duration != time.Millisecond {
		t.Fatalf("measurement = %+v, error = %v", measurement, err)
	}
	if err := s.CompleteJob(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveMeasurements(ctx, []domain.Measurement{one}); !errors.Is(err, ErrStatusConflict) {
		t.Fatalf("late write = %v", err)
	}
	got, err = s.GetJob(ctx, job.ID)
	if err != nil || got.Status != domain.JobCompleted || got.FinishedAt == nil {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
}

func TestPostgresFailedBatchRollsBack(t *testing.T) {
	s, pool := integrationStorage(t)
	ctx := context.Background()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO targets (job_id, seq, domain) VALUES ($1, 1, 'example.com')`, job.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE jobs SET total = 2, status = 'running' WHERE id = $1`, job.ID); err != nil {
		t.Fatal(err)
	}
	batch := []domain.Measurement{{JobID: job.ID, Seq: 1, Domain: "example.com", Outcome: domain.DNSError}, {JobID: job.ID, Seq: 2, Domain: "missing.example", Outcome: domain.DNSError}}
	if err := s.SaveMeasurements(ctx, batch); err == nil {
		t.Fatal("expected foreign-key error")
	}
	job, err = s.GetJob(ctx, job.ID)
	if err != nil || job.Processed != 0 {
		t.Fatalf("job = %+v, error = %v", job, err)
	}
	if _, err := s.GetMeasurement(ctx, 1, job.ID); !errors.Is(err, domain.ErrMeasurementNotFound) {
		t.Fatalf("measurement error = %v", err)
	}
}

func TestPostgresCancelRacesCompletion(t *testing.T) {
	s, pool := integrationStorage(t)
	ctx := context.Background()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'running' WHERE id = $1`, job.ID); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() { <-start; results <- s.CompleteJob(ctx, job.ID) }()
	go func() {
		<-start
		results <- s.FinishJob(ctx, job.ID, domain.JobRunning, domain.JobCanceled, "canceled")
	}()
	close(start)
	a, b := <-results, <-results
	if !((a == nil && errors.Is(b, ErrStatusConflict)) || (b == nil && errors.Is(a, ErrStatusConflict))) {
		t.Fatalf("errors = %v, %v", a, b)
	}
	got, err := s.GetJob(ctx, job.ID)
	if err != nil || (got.Status != domain.JobCompleted && got.Status != domain.JobCanceled) || got.FinishedAt == nil {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
}

func TestPostgresCanceledJobRejectsLateMeasurements(t *testing.T) {
	s, _ := integrationStorage(t)
	ctx := context.Background()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveBatchTargets(ctx, []domain.Target{{JobID: job.ID, Seq: 1, Domain: "example.com"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishImport(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateStatus(ctx, job.ID, domain.JobQueued, domain.JobRunning); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishJob(ctx, job.ID, domain.JobRunning, domain.JobCanceled, "canceled"); err != nil {
		t.Fatal(err)
	}
	measurement := domain.Measurement{JobID: job.ID, Seq: 1, Domain: "example.com", Outcome: domain.DNSError}
	if err := s.SaveMeasurements(ctx, []domain.Measurement{measurement}); !errors.Is(err, ErrStatusConflict) {
		t.Fatalf("late save = %v", err)
	}
	if err := s.CompleteJob(ctx, job.ID); !errors.Is(err, ErrStatusConflict) {
		t.Fatalf("late completion = %v", err)
	}
	got, err := s.GetJob(ctx, job.ID)
	if err != nil || got.Status != domain.JobCanceled || got.Processed != 0 || got.ErrorReason != "canceled" {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
	if _, err := s.GetMeasurement(ctx, 1, job.ID); !errors.Is(err, domain.ErrMeasurementNotFound) {
		t.Fatalf("measurement error = %v", err)
	}
}

func TestPostgresSaveBatchTargets(t *testing.T) {
	s, pool := integrationStorage(t)
	ctx := context.Background()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveBatchTargets(ctx, nil); err != nil {
		t.Fatal(err)
	}
	batch := make([]domain.Target, 100)
	for i := range batch {
		batch[i] = domain.Target{JobID: job.ID, Seq: int64(i + 1), Domain: fmt.Sprintf("example-%d.com", i)}
	}
	batch[0].Domain = "example'quoted.com"
	if err := s.SaveBatchTargets(ctx, batch); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM targets WHERE job_id = $1`, job.ID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != len(batch) {
		t.Fatalf("saved %d targets, want %d", count, len(batch))
	}
	var name string
	if err := pool.QueryRow(ctx, `SELECT domain FROM targets WHERE job_id = $1 AND seq = 1`, job.ID).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != batch[0].Domain {
		t.Fatalf("domain = %q, want %q", name, batch[0].Domain)
	}
}

func TestPostgresFinishImport(t *testing.T) {
	s, _ := integrationStorage(t)
	ctx := context.Background()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	batch := []domain.Target{{JobID: job.ID, Seq: 1, Domain: "example.com"}, {JobID: job.ID, Seq: 2, Domain: "example.org"}}
	if err := s.SaveBatchTargets(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateStatus(ctx, job.ID, domain.JobUploading, domain.JobQueued); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("direct transition: %v", err)
	}
	if err := s.FinishImport(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetJob(ctx, job.ID)
	if err != nil || got.Status != domain.JobQueued || got.Total != 2 {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
	if err := s.SaveBatchTargets(ctx, []domain.Target{{JobID: job.ID, Seq: 3, Domain: "example.net"}}); !errors.Is(err, ErrStatusConflict) {
		t.Fatalf("late save: %v", err)
	}
	if err := s.FinishImport(ctx, job.ID); !errors.Is(err, ErrStatusConflict) {
		t.Fatalf("repeat finish: %v", err)
	}
}

func TestPostgresFinishImportRacesCancellation(t *testing.T) {
	s, _ := integrationStorage(t)
	ctx := context.Background()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() { <-start; results <- s.FinishImport(ctx, job.ID) }()
	go func() {
		<-start
		results <- s.FinishJob(ctx, job.ID, domain.JobUploading, domain.JobCanceled, "canceled")
	}()
	close(start)
	a, b := <-results, <-results
	if !((a == nil && errors.Is(b, ErrStatusConflict)) || (b == nil && errors.Is(a, ErrStatusConflict))) {
		t.Fatalf("errors = %v, %v", a, b)
	}
	got, err := s.GetJob(ctx, job.ID)
	if err != nil || (got.Status != domain.JobQueued && got.Status != domain.JobCanceled) {
		t.Fatalf("job = %+v, error = %v", got, err)
	}
}

func TestPostgresGetTargetsPages(t *testing.T) {
	s, _ := integrationStorage(t)
	ctx := context.Background()
	job, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	batch := []domain.Target{{JobID: job.ID, Seq: 3, Domain: "same.example"}, {JobID: job.ID, Seq: 1, Domain: "same.example"}, {JobID: job.ID, Seq: 5, Domain: "last.example"}}
	if err := s.SaveBatchTargets(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveBatchTargets(ctx, []domain.Target{{JobID: other.ID, Seq: 2, Domain: "other.example"}}); err != nil {
		t.Fatal(err)
	}
	page, err := s.GetTargets(ctx, job.ID, 0, 2)
	if err != nil || len(page) != 2 || page[0].Seq != 1 || page[1].Seq != 3 || page[0].Domain != page[1].Domain {
		t.Fatalf("page = %+v, error = %v", page, err)
	}
	page, err = s.GetTargets(ctx, job.ID, 3, 2)
	if err != nil || len(page) != 1 || page[0].Seq != 5 {
		t.Fatalf("page = %+v, error = %v", page, err)
	}
	page, err = s.GetTargets(ctx, job.ID, 5, 2)
	if err != nil || len(page) != 0 {
		t.Fatalf("page = %+v, error = %v", page, err)
	}
	for _, limit := range []int{0, -1, domain.MaxTargetPageSize + 1} {
		if _, err := s.GetTargets(ctx, job.ID, 0, limit); err == nil {
			t.Errorf("accepted limit %d", limit)
		}
	}
}

type repeatedTargetSource struct{ count int }

func (s repeatedTargetSource) ReadTargets(ctx context.Context, output chan<- domain.Target) error {
	for seq := int64(1); seq <= int64(s.count); seq++ {
		select {
		case output <- domain.Target{Seq: seq, Domain: "example.com"}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestPostgresStartJob(t *testing.T) {
	s, _ := integrationStorage(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	checker, err := simulated.New(42, 0)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := runner.New(4, time.Microsecond)
	if err != nil {
		t.Fatal(err)
	}
	svc := service.New(checker, s, pool, 1, 5)
	defer svc.Close(context.Background())
	id, err := svc.StartJob(ctx, repeatedTargetSource{count: 205})
	if err != nil {
		t.Fatal(err)
	}
	for {
		job, err := s.GetJob(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if job.Status == domain.JobCompleted {
			if job.Total != 205 || job.Processed != 205 {
				t.Fatalf("job = %+v", job)
			}
			break
		}
		if job.Status == domain.JobFailed || job.Status == domain.JobCanceled {
			t.Fatalf("job = %+v", job)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	for _, seq := range []int64{1, 100, 101, 205} {
		if _, err := s.GetMeasurement(ctx, seq, id); err != nil {
			t.Fatal(err)
		}
	}
}

type invalidImportSource struct{}

func (s invalidImportSource) ReadTargets(ctx context.Context, output chan<- domain.Target) error {
	for seq := int64(1); seq <= 101; seq++ {
		name := "example.com"
		if seq == 101 {
			name = "https://example.com"
		}
		select {
		case output <- domain.Target{Seq: seq, Domain: name}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestPostgresInvalidImportDoesNotQueue(t *testing.T) {
	s, pool := integrationStorage(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	checker, err := simulated.New(42, 0)
	if err != nil {
		t.Fatal(err)
	}
	runnerPool, err := runner.New(1, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	svc := service.New(checker, s, runnerPool, 1, 5)
	defer svc.Close(context.Background())
	id, err := svc.StartJob(ctx, invalidImportSource{})
	if err == nil {
		t.Fatal("expected invalid domain error")
	}
	got, err := s.GetJob(ctx, id)
	if err != nil || got.Status != domain.JobFailed || got.Total != 0 {
		t.Fatalf("job=%+v error=%v", got, err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM targets WHERE job_id = $1`, id).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 100 {
		t.Fatalf("stored targets = %d, want 100", count)
	}
}

func TestPostgresMeasurementPages(t *testing.T) {
	storage, _ := integrationStorage(t)
	ctx := context.Background()
	job, err := storage.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	other, err := storage.CreateJob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{job.ID, other.ID} {
		if err := storage.SaveBatchTargets(ctx, []domain.Target{{JobID: id, Seq: 1, Domain: "example.com"}, {JobID: id, Seq: 3, Domain: "example.org"}, {JobID: id, Seq: 7, Domain: "example.net"}, {JobID: id, Seq: 8, Domain: "missing.example"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := storage.GetMeasurements(ctx, id, 0, 2); !errors.Is(err, domain.ErrResultsNotReady) {
			t.Fatalf("uploading: %v", err)
		}
		if err := storage.FinishImport(ctx, id); err != nil {
			t.Fatal(err)
		}
		if _, err := storage.GetMeasurements(ctx, id, 0, 2); !errors.Is(err, domain.ErrResultsNotReady) {
			t.Fatalf("queued: %v", err)
		}
		if err := storage.UpdateStatus(ctx, id, domain.JobQueued, domain.JobRunning); err != nil {
			t.Fatal(err)
		}
		if _, err := storage.GetMeasurements(ctx, id, 0, 2); !errors.Is(err, domain.ErrResultsNotReady) {
			t.Fatalf("running: %v", err)
		}
		measurements := []domain.Measurement{
			{JobID: id, Seq: 7, Domain: "example.net", Outcome: domain.DNSError},
			{JobID: id, Seq: 1, Domain: "example.com", Outcome: domain.ResponseReceived, HTTPStatus: 200, StartedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Duration: time.Millisecond, RemoteIP: netip.MustParseAddr("192.0.2.1")},
			{JobID: id, Seq: 3, Domain: "example.org", Outcome: domain.Timeout},
		}
		if err := storage.SaveMeasurements(ctx, measurements); err != nil {
			t.Fatal(err)
		}
		if err := storage.FinishJob(ctx, id, domain.JobRunning, domain.JobFailed, "test"); err != nil {
			t.Fatal(err)
		}
	}
	page, err := storage.GetMeasurements(ctx, job.ID, 0, 2)
	if err != nil || len(page) != 2 || page[0].JobID != job.ID || page[0].Seq != 1 || page[1].Seq != 3 {
		t.Fatalf("page = %+v error = %v", page, err)
	}
	if page[0].HTTPStatus != 200 || page[0].Duration != time.Millisecond || page[0].RemoteIP.String() != "192.0.2.1" || !page[0].StartedAt.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("measurement = %+v", page[0])
	}
	page, err = storage.GetMeasurements(ctx, job.ID, 3, 2)
	if err != nil || len(page) != 1 || page[0].Seq != 7 {
		t.Fatalf("page = %+v error = %v", page, err)
	}
	page, err = storage.GetMeasurements(ctx, job.ID, 7, 2)
	if err != nil || len(page) != 0 {
		t.Fatalf("page = %+v error = %v", page, err)
	}
	if _, err := storage.GetMeasurements(ctx, other.ID+1, 0, 2); !errors.Is(err, domain.ErrJobNotFound) {
		t.Fatalf("missing job: %v", err)
	}
	for _, args := range []struct {
		id, after int64
		limit     int
	}{{0, 0, 1}, {job.ID, -1, 1}, {job.ID, 0, 0}, {job.ID, 0, -1}, {job.ID, 0, domain.MaxMeasurementPageSize + 1}} {
		if _, err := storage.GetMeasurements(ctx, args.id, args.after, args.limit); err == nil {
			t.Fatalf("accepted %+v", args)
		}
	}
}

func TestPostgresMeasurementPagesAllowAllFinalStatuses(t *testing.T) {
	storage, _ := integrationStorage(t)
	ctx := context.Background()
	for _, status := range []domain.JobStatus{domain.JobCompleted, domain.JobFailed, domain.JobCanceled} {
		t.Run(string(status), func(t *testing.T) {
			job, err := storage.CreateJob(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := storage.FinishImport(ctx, job.ID); err != nil {
				t.Fatal(err)
			}
			if err := storage.UpdateStatus(ctx, job.ID, domain.JobQueued, domain.JobRunning); err != nil {
				t.Fatal(err)
			}
			if status == domain.JobCompleted {
				if err := storage.CompleteJob(ctx, job.ID); err != nil {
					t.Fatal(err)
				}
			} else if err := storage.FinishJob(ctx, job.ID, domain.JobRunning, status, "test"); err != nil {
				t.Fatal(err)
			}
			page, err := storage.GetMeasurements(ctx, job.ID, 0, 1)
			if err != nil || len(page) != 0 {
				t.Fatalf("page = %+v, error = %v", page, err)
			}
		})
	}
}
