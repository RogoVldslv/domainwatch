package httpapi

import (
	"bufio"
	"context"
	"domainwatch/internal/domain"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

const maxLineBytes = 4096
const maxNDSJONDomains = 100000
const maxJSONDomains = 20

type ndjsonSource struct {
	reader io.Reader
}

func (s *ndjsonSource) ReadTargets(ctx context.Context, output chan<- domain.Target) error {
	scanner := bufio.NewScanner(s.reader)
	scanner.Buffer(make([]byte, 1024), maxLineBytes+2)
	var i int64
	for scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return err
		}
		if len(scanner.Bytes()) > maxLineBytes {
			return fmt.Errorf("%w: line %d is too long", errInvalidNDJSON, i+1)
		}
		if i >= maxNDSJONDomains {
			return fmt.Errorf("%w: too many domains", errInvalidNDJSON)
		}
		var item struct {
			Domain string `json:"domain"`
		}

		if err := json.Unmarshal(scanner.Bytes(), &item); err != nil {
			return fmt.Errorf("%w: line %d: %v", errInvalidNDJSON, i+1, err)
		}
		i++
		select {
		case output <- domain.Target{Domain: item.Domain, Seq: i}:
		case <-ctx.Done():
			return ctx.Err()

		}

	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return fmt.Errorf("%w: line %d is too long", errInvalidNDJSON, i+1)
		}
		return err
	}
	if i == 0 {
		return fmt.Errorf("%w: empty input", errInvalidNDJSON)
	}

	return nil
}

type jsonSource struct {
	reader io.Reader
}

func (s *jsonSource) ReadTargets(ctx context.Context, output chan<- domain.Target) error {
	var req struct {
		Domains []string `json:"domains"`
	}
	if err := json.NewDecoder(s.reader).Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return err
		}
		return fmt.Errorf("%w: %v", errInvalidJSON, err)
	}
	if len(req.Domains) == 0 {
		return fmt.Errorf("%w: empty input", errInvalidJSON)
	}
	if len(req.Domains) > maxJSONDomains {
		return fmt.Errorf("%w: too many domains (max %d)", errInvalidJSON, maxJSONDomains)
	}

	for i, d := range req.Domains {
		if len(d) > maxLineBytes {
			return fmt.Errorf("%w: domain is longer %d bytes", errInvalidJSON, maxLineBytes)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case output <- domain.Target{Domain: d, Seq: int64(i + 1)}:
		}
	}
	return nil
}
