package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"domainwatch/internal/checker/simulated"
	"domainwatch/internal/domain"
	"domainwatch/internal/runner"
	"domainwatch/internal/service"
)

func main() {
	checker, err := simulated.New(42, 0)
	if err != nil {
		log.Fatal(err)
	}
	pool, err := runner.New(2, 100*time.Millisecond)
	if err != nil {
		log.Fatal(err)
	}
	targets := make(chan domain.Target, 2)
	targets <- domain.Target{Domain: "example.com", Seq: 1}
	targets <- domain.Target{Domain: "example.org", Seq: 2}
	close(targets)

	err = service.New(checker).CheckStream(context.Background(), targets, pool, func(_ context.Context, result domain.Measurement) error {
		fmt.Printf("%d %s: %s", result.Seq, result.Domain, result.Outcome)
		if result.HTTPStatus != 0 {
			fmt.Printf(" (HTTP %d)", result.HTTPStatus)
		}
		fmt.Println()
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
