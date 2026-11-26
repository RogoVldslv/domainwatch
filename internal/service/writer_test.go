package service

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"domainwatch/internal/domain"
)

type writerTestStorage struct {
	save func(context.Context, []domain.Measurement) error
}

func (writerTestStorage) Ping(ctx context.Context) error {
	return ctx.Err()
}

func (s writerTestStorage) SaveMeasurements(ctx context.Context, batch []domain.Measurement) error {
	return s.save(ctx, batch)
}

func (writerTestStorage) SaveBatchTargets(context.Context, []domain.Target) error {
	return errors.New("unexpected SaveBatchTargets call")
}

func (writerTestStorage) GetTargets(context.Context, int64, int64, int) ([]domain.Target, error) {
	return nil, errors.New("unexpected GetTargets call")
}

func (writerTestStorage) FinishImport(context.Context, int64) error {
	return errors.New("unexpected FinishImport call")
}

func (writerTestStorage) GetMeasurement(context.Context, int64, int64) (domain.Measurement, error) {
	panic("unexpected GetMeasurement")
}

func (writerTestStorage) GetMeasurements(context.Context, int64, int64, int) ([]domain.Measurement, error) {
	panic("unexpected GetMeasurements")
}

func (writerTestStorage) CreateJob(context.Context) (domain.Job, error) {
	return domain.Job{}, errors.New("unexpected CreateJob call")
}

func (writerTestStorage) GetJob(context.Context, int64) (domain.Job, error) {
	return domain.Job{}, errors.New("unexpected GetJob call")
}

func (writerTestStorage) UpdateStatus(context.Context, int64, domain.JobStatus, domain.JobStatus) error {
	return errors.New("unexpected UpdateStatus call")
}

func (writerTestStorage) CompleteJob(context.Context, int64) error {
	return errors.New("unexpected CompleteJob call")
}

func (writerTestStorage) FinishJob(context.Context, int64, domain.JobStatus, domain.JobStatus, string) error {
	return errors.New("unexpected FinishJob call")
}

func TestWriterSavesFullAndFinalBatch(t *testing.T) {
	var batches [][]domain.Measurement
	storage := writerTestStorage{save: func(_ context.Context, batch []domain.Measurement) error {
		batches = append(batches, append([]domain.Measurement(nil), batch...))
		return nil
	}}
	results := make(chan domain.Measurement, 3)
	for i := int64(1); i <= 3; i++ {
		results <- domain.Measurement{Seq: i, JobID: 42}
	}
	close(results)
	if err := New(nil, storage, nil, 1, 5).writeMeasurements(context.Background(), results, 2, time.Hour); err != nil {
		t.Fatal(err)
	}
	want := [][]domain.Measurement{{{Seq: 1, JobID: 42}, {Seq: 2, JobID: 42}}, {{Seq: 3, JobID: 42}}}
	if !reflect.DeepEqual(batches, want) {
		t.Fatalf("batches = %+v, want %+v", batches, want)
	}
}

func TestWriterSavesPartialBatchOnTimer(t *testing.T) {
	saved := make(chan []domain.Measurement, 1)
	storage := writerTestStorage{save: func(_ context.Context, batch []domain.Measurement) error {
		saved <- append([]domain.Measurement(nil), batch...)
		return nil
	}}
	results := make(chan domain.Measurement, 1)
	results <- domain.Measurement{Seq: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- New(nil, storage, nil, 1, 5).writeMeasurements(ctx, results, 2, 10*time.Millisecond) }()
	select {
	case batch := <-saved:
		if len(batch) != 1 || batch[0].Seq != 1 {
			t.Fatalf("batch = %+v", batch)
		}
	case <-ctx.Done():
		t.Fatal("timer did not flush batch")
	}
	close(results)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case batch := <-saved:
		t.Fatalf("unexpected empty or duplicate batch: %+v", batch)
	default:
	}
}

func TestWriterDoesNotSaveEmptyBatch(t *testing.T) {
	storage := writerTestStorage{save: func(context.Context, []domain.Measurement) error {
		t.Error("unexpected save")
		return nil
	}}
	results := make(chan domain.Measurement)
	close(results)
	if err := New(nil, storage, nil, 1, 5).writeMeasurements(context.Background(), results, 2, time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestWriterReturnsStorageError(t *testing.T) {
	want := errors.New("storage failed")
	for _, tt := range []struct {
		name       string
		batchSize  int
		interval   time.Duration
		closeInput bool
	}{
		{"full batch", 1, time.Hour, false},
		{"timer", 2, 10 * time.Millisecond, false},
		{"closed input", 2, time.Hour, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			storage := writerTestStorage{save: func(context.Context, []domain.Measurement) error { return want }}
			results := make(chan domain.Measurement, 1)
			results <- domain.Measurement{Seq: 1}
			if tt.closeInput {
				close(results)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := New(nil, storage, nil, 1, 5).writeMeasurements(ctx, results, tt.batchSize, tt.interval); !errors.Is(err, want) {
				t.Fatalf("error = %v, want %v", err, want)
			}
		})
	}
}

func TestWriterCancellationDuringSave(t *testing.T) {
	started := make(chan struct{})
	storage := writerTestStorage{save: func(ctx context.Context, _ []domain.Measurement) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}}
	results := make(chan domain.Measurement, 1)
	results <- domain.Measurement{Seq: 1}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- New(nil, storage, nil, 1, 5).writeMeasurements(ctx, results, 1, time.Hour) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("save did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not stop")
	}
}

func TestWriterRejectsInvalidSettings(t *testing.T) {
	for _, tt := range []struct {
		size     int
		interval time.Duration
	}{{0, time.Second}, {-1, time.Second}, {1, 0}, {1, -time.Second}} {
		if err := New(nil, nil, nil, 1, 5).writeMeasurements(context.Background(), nil, tt.size, tt.interval); err == nil {
			t.Errorf("size %d, interval %v: expected error", tt.size, tt.interval)
		}
	}
}
