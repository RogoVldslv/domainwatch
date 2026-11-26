package httpapi

import (
	"net/http"
)

type Handler struct {
	service JobService
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /v1/jobs", h.createJob)
	mux.HandleFunc("GET /v1/jobs/{id}", h.getJob)
	mux.HandleFunc("GET /v1/jobs/{id}/results", h.getResults)
	mux.HandleFunc("DELETE /v1/jobs/{id}", h.cancelJob)

	mux.HandleFunc("GET /health/live", h.live)
	mux.HandleFunc("GET /health/ready", h.ready)

	return mux
}
