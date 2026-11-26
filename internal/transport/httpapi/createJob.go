package httpapi

import (
	"bufio"
	"context"
	"domainwatch/internal/domain"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
)

const maxRequestBytes = 8 << 20
const maxLineBytes = 4096
const maxDomains = 100000

var errInvalidNDJSON = errors.New("invalid NDJSON")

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
		if i >= maxDomains {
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

func (h *Handler) createJob(w http.ResponseWriter, r *http.Request) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/x-ndjson" {
		http.Error(w, "expected application/x-ndjson", http.StatusUnsupportedMediaType)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	source := &ndjsonSource{
		reader: r.Body,
	}

	jobID, err := h.service.StartJob(r.Context(), source)
	if err != nil {
		status, message := http.StatusInternalServerError, "internal error"
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			status, message = http.StatusRequestEntityTooLarge, "request too large"
		} else if errors.Is(err, errInvalidNDJSON) || errors.Is(err, domain.ErrInvalidDomain) {
			status, message = http.StatusBadRequest, "invalid input"
		} else {
			slog.Error("failed to start job", "job_id", jobID, "error", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if encodeErr := json.NewEncoder(w).Encode(struct {
			Error string `json:"error"`
			JobID int64  `json:"job_id,omitempty"`
		}{message, jobID}); encodeErr != nil {
			slog.Error("failed to write response", "error", encodeErr)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Location", fmt.Sprintf("/v1/jobs/%d", jobID))
	w.WriteHeader(http.StatusAccepted)

	if err = json.NewEncoder(w).Encode(JobIdResponse{jobID}); err != nil {
		slog.Error("failed to write response", "error", err)
		return
	}
}
