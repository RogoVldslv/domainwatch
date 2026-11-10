// Command demo запускает пару проверок без сети.
package main

import (
	"context"
	"fmt"
	"log"

	"domainwatch/internal/checker/simulated"
	"domainwatch/internal/domain"
	"domainwatch/internal/service"
)

func main() {
	checker, err := simulated.New(42, 0)
	if err != nil {
		log.Fatal(err)
	}
	targets := []domain.Target{
		{Domain: "example.com", Seq: 1},
		{Domain: "example.org", Seq: 2},
	}
	results, err := service.New(checker).CheckAll(context.Background(), targets)
	if err != nil {
		log.Fatal(err)
	}
	for _, result := range results {
		fmt.Printf("%d %s: %s", result.Seq, result.Domain, result.Outcome)
		if result.HTTPStatus != 0 {
			fmt.Printf(" (HTTP %d)", result.HTTPStatus)
		}
		fmt.Println()
	}
}
