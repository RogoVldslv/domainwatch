package httpapi

import (
	"context"
	"domainwatch/internal/domain"
	"domainwatch/internal/service"
	"encoding/json"
	"errors"
	"log/slog"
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
			http.Error(w, "internal error", http.StatusInternalServerError)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if err = json.NewEncoder(w).Encode(job); err != nil {
		slog.Error("failed to write job response", "error", err)
	}

}

func (h *Handler) cancelJob(w http.ResponseWriter, r *http.Request) {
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
			http.Error(w, "internal error", http.StatusInternalServerError)
			slog.Error("failed to cancel job", "error", err)
		}
		return
	}

	w.WriteHeader(http.StatusOK)

}

func (h *Handler) live(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("I am alive")); err != nil {
		slog.Error("failed to write response", "error", err)
	}
}

func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	err := h.service.Ready(r.Context())
	if err != nil {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}

	w.WriteHeader(http.StatusOK)

	if _, err := w.Write([]byte("ready")); err != nil {
		slog.Error("failed to write response", "error", err)
	}
}

func (h *Handler) getResults(w http.ResponseWriter, r *http.Request) {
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
			http.Error(w, "internal error", http.StatusInternalServerError)
			slog.Error("failed to get measurements", "error", err)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if err = json.NewEncoder(w).Encode(measurements); err != nil {
		slog.Error("failed to write job results response", "error", err)
	}
}
