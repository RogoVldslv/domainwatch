package httpapi

import (
	"context"
	"domainwatch/internal/domain"
	"domainwatch/internal/service"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
)

type JobService interface {
	StartJob(ctx context.Context, source service.TargetSource) (int64, error)

	GetJob(ctx context.Context, jobID int64) (domain.Job, error)

	GetMeasurements(
		ctx context.Context,
		jobID int64,
		afterSeq int64,
		limit int,
	) ([]domain.Measurement, error)

	CancelJob(ctx context.Context, jobID int64) error

	Ready(ctx context.Context) error
}

func New(jobService JobService) *Handler {
	return &Handler{
		service: jobService,
	}
}

func (h *Handler) getJob(w http.ResponseWriter, r *http.Request) {
	op := "httpapi.getJob"
	idText := r.PathValue("id")
	id, err := strconv.ParseInt(idText, 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid job id", http.StatusBadRequest)
		return
	}
	job, err := h.service.GetJob(r.Context(), id)
	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
		} else {
			slog.Error("failed to get job", "op", op, "job_id", id, "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	slog.Info("job retrieved", "op", op, "job_id", id, "status", job.Status)

	if err = json.NewEncoder(w).Encode(job); err != nil {
		slog.Error("failed to write job response", "op", op, "job_id", id, "error", err)
	}

}

func (h *Handler) cancelJob(w http.ResponseWriter, r *http.Request) {
	op := "httpapi.cancelJob"
	idText := r.PathValue("id")
	id, err := strconv.ParseInt(idText, 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid job id", http.StatusBadRequest)
		return
	}

	err = h.service.CancelJob(r.Context(), id)

	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			http.Error(w, "job not found", http.StatusNotFound)
		} else if errors.Is(err, domain.ErrJobNotCancelable) {
			http.Error(w, "job cannot be canceled", http.StatusConflict)
		} else {
			slog.Error("failed to cancel job", "op", op, "job_id", id, "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
		}
		return
	}

	slog.Info("job canceled", "op", op, "job_id", id)
	w.WriteHeader(http.StatusOK)

}

func (h *Handler) live(w http.ResponseWriter, r *http.Request) {
	op := "httpapi.live"
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("I am alive")); err != nil {
		slog.Error("failed to write response", "op", op, "error", err)
	}
}

func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	op := "httpapi.ready"
	err := h.service.Ready(r.Context())
	if err != nil {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}

	w.WriteHeader(http.StatusOK)

	if _, err := w.Write([]byte("ready")); err != nil {
		slog.Error("failed to write response", "op", op, "error", err)
	}
}

func (h *Handler) getResults(w http.ResponseWriter, r *http.Request) {
	op := "httpapi.getResults"
	idText := r.PathValue("id")
	id, err := strconv.ParseInt(idText, 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid job id", http.StatusBadRequest)
		return
	}
	afterSeqText := r.URL.Query().Get("after_seq")
	limitText := r.URL.Query().Get("limit")
	if afterSeqText == "" {
		afterSeqText = "0"
	}
	if limitText == "" {
		limitText = "25"
	}
	afterSeq, err := strconv.ParseInt(afterSeqText, 10, 64)
	if err != nil || afterSeq < 0 {
		http.Error(w, "invalid after seq", http.StatusBadRequest)
		return
	}
	limit, err := strconv.Atoi(limitText)
	if err != nil || limit <= 0 || limit > 100 {
		http.Error(w, "invalid limit", http.StatusBadRequest)
		return
	}

	measurements, err := h.service.GetMeasurements(r.Context(), id, afterSeq, limit)

	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			http.Error(w, "job not found", http.StatusNotFound)
		} else if errors.Is(err, domain.ErrResultsNotReady) {
			http.Error(w, "results not ready", http.StatusConflict)
		} else {
			slog.Error("failed to get measurements", "op", op, "job_id", id, "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	slog.Info("results retrieved", "op", op, "job_id", id, "after_seq", afterSeq, "limit", limit, "count", len(measurements))

	if err = json.NewEncoder(w).Encode(measurements); err != nil {
		slog.Error("failed to write job results response", "op", op, "job_id", id, "error", err)
	}
}

const maxRequestNDJSONBytes = 8 << 20
const maxRequestJSONBytes = 32 << 10

var errInvalidNDJSON = errors.New("invalid NDJSON")
var errInvalidJSON = errors.New("invalid JSON")

func (h *Handler) createJob(w http.ResponseWriter, r *http.Request) {
	op := "httpapi.createJob"
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		http.Error(w, "expected application/x-ndjson", http.StatusUnsupportedMediaType)
		return
	}

	var source service.TargetSource
	switch mediaType {
	case "application/json":
		r.Body = http.MaxBytesReader(w, r.Body, maxRequestJSONBytes)
		source = &jsonSource{
			reader: r.Body,
		}
	case "application/x-ndjson":
		r.Body = http.MaxBytesReader(w, r.Body, maxRequestNDJSONBytes)
		source = &ndjsonSource{
			reader: r.Body,
		}
	default:
		http.Error(w, "expected application/x-ndjson or application/json", http.StatusUnsupportedMediaType)
		return
	}

	jobID, err := h.service.StartJob(r.Context(), source)
	if err != nil {
		status, message := http.StatusInternalServerError, "internal error"
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			status, message = http.StatusRequestEntityTooLarge, "request too large"
		} else if errors.Is(err, errInvalidNDJSON) || errors.Is(err, domain.ErrInvalidDomain) || errors.Is(err, errInvalidJSON) {
			status, message = http.StatusBadRequest, "invalid input"
		} else if errors.Is(err, domain.ErrQueueFull) {
			status, message = http.StatusServiceUnavailable, "job queue is full"
		} else {
			slog.Error("failed to start job", "op", op, "job_id", jobID, "error", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if encodeErr := json.NewEncoder(w).Encode(struct {
			Error string `json:"error"`
			JobID int64  `json:"job_id,omitempty"`
		}{message, jobID}); encodeErr != nil {
			slog.Error("failed to write response", "op", op, "job_id", jobID, "error", encodeErr)
		}
		return
	}

	slog.Info("job accepted", "op", op, "job_id", jobID)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Location", fmt.Sprintf("/v1/jobs/%d", jobID))
	w.WriteHeader(http.StatusAccepted)

	if err = json.NewEncoder(w).Encode(JobIdResponse{jobID}); err != nil {
		slog.Error("failed to write response", "op", op, "job_id", jobID, "error", err)
		return
	}
}
