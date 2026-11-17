package postgresql

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"domainwatch/internal/domain"
)

var (
	ErrJobNotFound         = errors.New("job not found")
	ErrMeasurementNotFound = errors.New("measurement not found")
	ErrStatusConflict      = errors.New("job status conflict")
	ErrInvalidTransition   = errors.New("invalid job transition")
	ErrJobIncomplete       = errors.New("job has unprocessed targets")
)

type Storage struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Storage {
	return &Storage{pool: pool}
}

func (s *Storage) CreateJob(ctx context.Context) (domain.Job, error) {
	rows, err := s.pool.Query(ctx, `
		INSERT INTO jobs DEFAULT VALUES
		RETURNING id, status, total, processed, created_at, finished_at, COALESCE(error_reason, '') AS error_reason
	`)
	if err != nil {
		return domain.Job{}, fmt.Errorf("create job: %w", err)
	}
	job, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[domain.Job])
	if err != nil {
		return domain.Job{}, fmt.Errorf("create job: %w", err)
	}
	return job, nil
}

func (s *Storage) GetJob(ctx context.Context, jobID int64) (domain.Job, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, status, total, processed, created_at, finished_at, COALESCE(error_reason, '') AS error_reason
		FROM jobs WHERE id = $1
	`, jobID)
	if err != nil {
		return domain.Job{}, fmt.Errorf("get job %d: %w", jobID, err)
	}
	job, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[domain.Job])
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Job{}, fmt.Errorf("get job %d: %w", jobID, ErrJobNotFound)
	}
	if err != nil {
		return domain.Job{}, fmt.Errorf("get job %d: %w", jobID, err)
	}
	return job, nil
}

func (s *Storage) GetTargets(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Target, error) {
	if jobID <= 0 || afterSeq < 0 || limit <= 0 || limit > domain.MaxTargetPageSize {
		return nil, errors.New("get targets: invalid job ID, cursor or limit")
	}
	rows, err := s.pool.Query(ctx, `
		SELECT job_id, seq, domain FROM targets
		WHERE job_id = $1 AND seq > $2 ORDER BY seq LIMIT $3`, jobID, afterSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("get targets: %w", err)
	}
	targets, err := pgx.CollectRows(rows, pgx.RowToStructByName[domain.Target])
	if err != nil {
		return nil, fmt.Errorf("get targets: %w", err)
	}
	return targets, nil
}

func (s *Storage) UpdateStatus(ctx context.Context, jobID int64, from, to domain.JobStatus) error {
	if !domain.CanTransition(from, to) || to == domain.JobQueued || to == domain.JobCompleted || to == domain.JobFailed || to == domain.JobCanceled {
		return fmt.Errorf("update status %s -> %s: %w", from, to, ErrInvalidTransition)
	}
	tag, err := s.pool.Exec(ctx, `UPDATE jobs SET status = $1 WHERE id = $2 AND status = $3`, to, jobID, from)
	if err != nil {
		return fmt.Errorf("update status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("update status: %w", ErrStatusConflict)
	}
	return nil
}

func (s *Storage) CompleteJob(ctx context.Context, jobID int64) error {
	tag, err := s.pool.Exec(ctx, `UPDATE jobs SET status = 'completed', finished_at = now() WHERE id = $1 AND status = 'running' AND processed = total`, jobID)
	if err != nil {
		return fmt.Errorf("complete job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("complete job: %w", ErrStatusConflict)
	}
	return nil
}

func (s *Storage) FinishJob(ctx context.Context, jobID int64, from domain.JobStatus, to domain.JobStatus, reason string) error {
	if (to != domain.JobFailed && to != domain.JobCanceled) || !domain.CanTransition(from, to) {
		return fmt.Errorf("finish job %s -> %s: %w", from, to, ErrInvalidTransition)
	}
	tag, err := s.pool.Exec(ctx, `UPDATE jobs SET status = $1, finished_at = now(), error_reason = NULLIF($2, '') WHERE id = $3 AND status = $4`, to, reason, jobID, from)
	if err != nil {
		return fmt.Errorf("finish job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("finish job: %w", ErrStatusConflict)
	}
	return nil
}

func (s *Storage) SaveMeasurements(ctx context.Context, measurements []domain.Measurement) error {
	if len(measurements) == 0 {
		return nil
	}
	jobID := measurements[0].JobID
	for _, measurement := range measurements {
		if measurement.JobID != jobID {
			return errors.New("save measurements: batch contains multiple jobs")
		}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin save measurements: %w", err)
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanupCtx)
	}()
	type jobProgress struct {
		Status    domain.JobStatus
		Total     int64
		Processed int64
	}
	rows, err := tx.Query(ctx, `SELECT status, total, processed FROM jobs WHERE id = $1 FOR UPDATE`, jobID)
	if err != nil {
		return fmt.Errorf("lock job: %w", err)
	}
	job, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[jobProgress])
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("save measurements: %w", ErrJobNotFound)
	}
	if err != nil {
		return fmt.Errorf("lock job: %w", err)
	}
	if job.Status != domain.JobRunning {
		return fmt.Errorf("save measurements: %w", ErrStatusConflict)
	}
	var inserted int64
	for _, m := range measurements {
		var httpStatus any
		if m.HTTPStatus != 0 {
			httpStatus = m.HTTPStatus
		}
		var startedAt any
		if !m.StartedAt.IsZero() {
			startedAt = m.StartedAt
		}
		var remoteIP any
		if m.RemoteIP.IsValid() {
			remoteIP = m.RemoteIP
		}
		tag, err := tx.Exec(ctx, `INSERT INTO measurements (job_id, seq, domain, outcome, http_status, started_at, duration_ns, remote_ip)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8::inet) ON CONFLICT (job_id, seq) DO NOTHING`, m.JobID, m.Seq, m.Domain, m.Outcome, httpStatus, startedAt, int64(m.Duration), remoteIP)
		if err != nil {
			return fmt.Errorf("save measurement seq %d: %w", m.Seq, err)
		}
		inserted += tag.RowsAffected()
	}
	if inserted > job.Total-job.Processed {
		return fmt.Errorf("save measurements: %w", ErrJobIncomplete)
	}
	if _, err := tx.Exec(ctx, `UPDATE jobs SET processed = processed + $1 WHERE id = $2`, inserted, jobID); err != nil {
		return fmt.Errorf("update processed: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit measurements: %w", err)
	}
	return nil
}

type measurementRow struct {
	JobID      int64
	Seq        int64
	Domain     string
	Outcome    domain.Outcome
	HTTPStatus *int
	StartedAt  *time.Time
	DurationNS int64 `db:"duration_ns"`
	RemoteIP   *string
}

func (row measurementRow) measurement() (domain.Measurement, error) {
	m := domain.Measurement{JobID: row.JobID, Seq: row.Seq, Domain: row.Domain, Outcome: row.Outcome, Duration: time.Duration(row.DurationNS)}
	if row.HTTPStatus != nil {
		m.HTTPStatus = *row.HTTPStatus
	}
	if row.StartedAt != nil {
		m.StartedAt = *row.StartedAt
	}
	if row.RemoteIP != nil {
		var err error
		m.RemoteIP, err = netip.ParseAddr(*row.RemoteIP)
		if err != nil {
			return domain.Measurement{}, fmt.Errorf("parse stored IP: %w", err)
		}
	}
	return m, nil
}

func (s *Storage) GetMeasurement(ctx context.Context, seq, jobID int64) (domain.Measurement, error) {
	rows, err := s.pool.Query(ctx, `
  SELECT job_id, seq, domain, outcome, http_status, started_at, duration_ns,
         host(remote_ip) AS remote_ip
  FROM measurements WHERE job_id = $1 AND seq = $2`, jobID, seq)
	if err != nil {
		return domain.Measurement{}, fmt.Errorf("get measurement: %w", err)
	}
	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[measurementRow])
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Measurement{}, fmt.Errorf("get measurement: %w", ErrMeasurementNotFound)
	}
	if err != nil {
		return domain.Measurement{}, fmt.Errorf("get measurement: %w", err)
	}
	return row.measurement()
}

func (s *Storage) GetMeasurements(ctx context.Context, jobID, afterSeq int64, limit int) ([]domain.Measurement, error) {
	if jobID <= 0 || afterSeq < 0 || limit <= 0 || limit > domain.MaxMeasurementPageSize {
		return nil, errors.New("get measurements: invalid job ID, cursor or limit")
	}
	job, err := s.GetJob(ctx, jobID)
	if err != nil {
		return nil, fmt.Errorf("get measurements: %w", err)
	}
	if job.Status != domain.JobCompleted && job.Status != domain.JobFailed && job.Status != domain.JobCanceled {
		return nil, fmt.Errorf("get measurements: %w", domain.ErrResultsNotReady)
	}
	rows, err := s.pool.Query(ctx, `
  SELECT job_id, seq, domain, outcome, http_status, started_at, duration_ns,
         host(remote_ip) AS remote_ip
  FROM measurements WHERE job_id = $1 AND seq > $2 ORDER BY seq LIMIT $3`, jobID, afterSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("get measurements: %w", err)
	}
	stored, err := pgx.CollectRows(rows, pgx.RowToStructByName[measurementRow])
	if err != nil {
		return nil, fmt.Errorf("get measurements: %w", err)
	}
	measurements := make([]domain.Measurement, 0, len(stored))
	for _, row := range stored {
		measurement, err := row.measurement()
		if err != nil {
			return nil, fmt.Errorf("get measurements: %w", err)
		}
		measurements = append(measurements, measurement)
	}
	return measurements, nil
}

func getJobStatusForUpdate(
	ctx context.Context,
	tx pgx.Tx,
	jobID int64,
) (domain.JobStatus, error) {
	rows, err := tx.Query(ctx, `
        SELECT status
        FROM jobs
        WHERE id = $1
        FOR UPDATE
    `, jobID)
	if err != nil {
		return "", fmt.Errorf("get job status: %w", err)
	}

	status, err := pgx.CollectExactlyOneRow(
		rows,
		pgx.RowTo[domain.JobStatus],
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("get job status: %w", ErrJobNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("get job status: %w", err)
	}

	return status, nil
}

func (s *Storage) FinishImport(ctx context.Context, jobID int64) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin finish import: %w", err)
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanupCtx)
	}()

	status, err := getJobStatusForUpdate(ctx, tx, jobID)
	if err != nil {
		return fmt.Errorf("finish import: %w", err)
	}
	if status != domain.JobUploading {
		return fmt.Errorf("finish import: %w", ErrStatusConflict)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE jobs SET total = (SELECT count(*) FROM targets WHERE job_id = $1), status = 'queued'
		WHERE id = $1 AND status = 'uploading'`, jobID)
	if err != nil {
		return fmt.Errorf("finish import: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("finish import: %w", ErrStatusConflict)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit finish import: %w", err)
	}
	return nil
}

func (s *Storage) SaveBatchTargets(ctx context.Context, batch []domain.Target) error {
	if len(batch) == 0 {
		return nil
	}
	query := "INSERT INTO targets (job_id, seq, domain) VALUES "

	jobID := batch[0].JobID

	values := make([]string, 0, len(batch))
	args := make([]any, 0, len(batch)*3)
	for i, target := range batch {
		if target.JobID != jobID {
			return errors.New("postgresql saveBatchTargets : batch contains targets from different jobs")
		}
		first := i*3 + 1
		values = append(values, fmt.Sprintf("($%d, $%d, $%d)", first, first+1, first+2))
		args = append(args, target.JobID, target.Seq, target.Domain)
	}
	query += strings.Join(values, ", ")

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin target batch: %w", err)
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			5*time.Second,
		)
		defer cancel()

		_ = tx.Rollback(cleanupCtx) /// отменит незакрытые транзакции если база ответит за 5 секунд
	}()

	status, err := getJobStatusForUpdate(ctx, tx, jobID)
	if err != nil {
		return fmt.Errorf("postgresql saveBatchTargets : %w", err)
	}

	if status != domain.JobUploading {
		return ErrStatusConflict
	}

	_, err = tx.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("postgresql saveBatchTargets : %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit target batch: %w", err)
	}

	return nil
}
