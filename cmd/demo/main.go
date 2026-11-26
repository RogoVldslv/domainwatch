package main

import (
	"context"
	"log"
	"time"

	"domainwatch/internal/checker/simulated"
	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
	"domainwatch/internal/service"
)

type targetSource []string

func (s targetSource) ReadTargets(ctx context.Context, output chan<- domain.Target) error {
	for i, name := range s {
		select {
		case output <- domain.Target{Domain: name, Seq: int64(i + 1)}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func main() {
	checker, err := simulated.New(42, 0)
	if err != nil {
		log.Fatal(err)
	}
	pool, err := runner.New(2, 100*time.Millisecond)
	if err != nil {
		log.Fatal(err)
	}
	storage := NewStorage()
	svc := service.New(checker, storage, pool, 1, 5)
	defer svc.Close(context.Background())
	jobID, err := svc.StartJob(context.Background(), targetSource{"example.com", "example.org"})
	if err != nil {
		log.Fatal(err)
	}
	for {
		job, err := storage.GetJob(context.Background(), jobID)
		if err != nil {
			log.Fatal(err)
		}
		if job.Status == domain.JobCompleted || job.Status == domain.JobFailed || job.Status == domain.JobCanceled {
			log.Printf("job %d: %s", jobID, job.Status)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}
