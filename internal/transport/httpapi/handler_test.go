package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"domainwatch/internal/domain"
	"domainwatch/internal/service"
)

type fakeService struct {
	start   func(context.Context, service.TargetSource) (int64, error)
	get     func(context.Context, int64) (domain.Job, error)
	results func(context.Context, int64, int64, int) ([]domain.Measurement, error)
	cancel  func(context.Context, int64) error
	ready   func(context.Context) error
}

var _ JobService = (*service.Service)(nil)

func (f fakeService) StartJob(ctx context.Context, source service.TargetSource) (int64, error) {
	return f.start(ctx, source)
}
func (f fakeService) GetJob(ctx context.Context, id int64) (domain.Job, error) {
	return f.get(ctx, id)
}
func (f fakeService) GetMeasurements(ctx context.Context, id, after int64, limit int) ([]domain.Measurement, error) {
	return f.results(ctx, id, after, limit)
}
func (f fakeService) CancelJob(ctx context.Context, id int64) error { return f.cancel(ctx, id) }
func (f fakeService) Ready(ctx context.Context) error               { return f.ready(ctx) }

func TestCreateJob(t *testing.T) {
	var received []domain.Target
	fake := fakeService{start: func(ctx context.Context, source service.TargetSource) (int64, error) {
		output := make(chan domain.Target)
		done := make(chan error, 1)
		go func() {
			err := source.ReadTargets(ctx, output)
			close(output)
			done <- err
		}()
		for target := range output {
			received = append(received, target)
		}
		return 42, <-done
	}}
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader("{\"domain\":\"example.com\"}\n{\"domain\":\"google.com\"}\n"))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()
	New(fake).Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	var response JobIdResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.JobID != 42 {
		t.Errorf("job id = %d, want 42", response.JobID)
	}
	want := []domain.Target{{Domain: "example.com", Seq: 1}, {Domain: "google.com", Seq: 2}}
	if !reflect.DeepEqual(received, want) {
		t.Errorf("targets = %+v, want %+v", received, want)
	}
}

func TestCreateJobJSON(t *testing.T) {
	var received []domain.Target
	fake := fakeService{start: func(ctx context.Context, source service.TargetSource) (int64, error) {
		output := make(chan domain.Target)
		done := make(chan error, 1)
		go func() {
			err := source.ReadTargets(ctx, output)
			close(output)
			done <- err
		}()
		for target := range output {
			received = append(received, target)
		}
		return 42, <-done
	}}
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"domains":["example.com","google.com"]}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	New(fake).Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202, body = %s", rec.Code, rec.Body.String())
	}
	var response JobIdResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.JobID != 42 {
		t.Errorf("job id = %d, want 42", response.JobID)
	}
	want := []domain.Target{{Domain: "example.com", Seq: 1}, {Domain: "google.com", Seq: 2}}
	if !reflect.DeepEqual(received, want) {
		t.Errorf("targets = %+v, want %+v", received, want)
	}
}

func TestNDJSONInvalidAndCanceled(t *testing.T) {
	t.Run("invalid JSON", func(t *testing.T) {
		source := ndjsonSource{reader: strings.NewReader("{invalid}\n")}
		if err := source.ReadTargets(context.Background(), make(chan domain.Target, 1)); err == nil {
			t.Fatal("expected an error")
		}
	})
	t.Run("canceled while sending", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		source := ndjsonSource{reader: strings.NewReader("{\"domain\":\"example.com\"}\n")}
		if err := source.ReadTargets(ctx, make(chan domain.Target)); !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context canceled", err)
		}
	})
}

func TestJSONSource(t *testing.T) {
	t.Run("empty input", func(t *testing.T) {
		source := jsonSource{reader: strings.NewReader(`{"domains":[]}`)}
		if err := source.ReadTargets(context.Background(), make(chan domain.Target, 1)); err == nil {
			t.Fatal("expected an error on empty input")
		}
	})
	t.Run("invalid syntax", func(t *testing.T) {
		source := jsonSource{reader: strings.NewReader(`{invalid}`)}
		if err := source.ReadTargets(context.Background(), make(chan domain.Target, 1)); err == nil {
			t.Fatal("expected an error on invalid syntax")
		}
	})
	t.Run("canceled while sending", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		source := jsonSource{reader: strings.NewReader(`{"domains":["example.com"]}`)}
		if err := source.ReadTargets(ctx, make(chan domain.Target)); !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context canceled", err)
		}
	})
}

func TestCreateJobInputErrors(t *testing.T) {
	fake := fakeService{start: func(ctx context.Context, source service.TargetSource) (int64, error) {
		output := make(chan domain.Target)
		done := make(chan error, 1)
		go func() { err := source.ReadTargets(ctx, output); close(output); done <- err }()
		for range output {
		}
		return 42, <-done
	}}
	for _, tc := range []struct {
		name, contentType, body string
		status                  int
	}{
		{"unsupported format", "text/plain", `{}`, http.StatusUnsupportedMediaType},
		{"invalid NDJSON", "application/x-ndjson", `{broken}`, http.StatusBadRequest},
		{"empty NDJSON", "application/x-ndjson", "", http.StatusBadRequest},
		{"line too long", "application/x-ndjson", strings.Repeat("x", maxLineBytes+10), http.StatusBadRequest},
		{"request too large NDJSON", "application/x-ndjson", strings.Repeat(`{"domain":"`+strings.Repeat("a", 4000)+`"}`+"\n", maxRequestNDJSONBytes/4014+2), http.StatusRequestEntityTooLarge},
		{"request too large JSON", "application/json", `{"domains":["` + strings.Repeat("a", maxRequestJSONBytes+10) + `"]}`, http.StatusRequestEntityTooLarge},
		{"invalid JSON", "application/json", `{broken}`, http.StatusBadRequest},
		{"empty JSON", "application/json", `{"domains":[]}`, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			rec := httptest.NewRecorder()
			New(fake).Routes().ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			if tc.status == http.StatusBadRequest || tc.status == http.StatusRequestEntityTooLarge {
				var response struct {
					JobID int64 `json:"job_id"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil || response.JobID != 42 {
					t.Fatalf("response = %s, error = %v", rec.Body, err)
				}
			}
		})
	}
}

func TestGetJob(t *testing.T) {
	fake := fakeService{get: func(_ context.Context, id int64) (domain.Job, error) {
		if id == 42 {
			return domain.Job{ID: id, Status: domain.JobRunning}, nil
		}
		return domain.Job{}, fmt.Errorf("get job: %w", domain.ErrJobNotFound)
	}}
	for _, tc := range []struct {
		path   string
		status int
	}{{"/v1/jobs/42", 200}, {"/v1/jobs/abc", 400}, {"/v1/jobs/99", 404}} {
		t.Run(tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			New(fake).Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			if tc.status == 200 {
				var job domain.Job
				if err := json.Unmarshal(rec.Body.Bytes(), &job); err != nil {
					t.Fatal(err)
				}
				if job.ID != 42 || job.Status != domain.JobRunning {
					t.Errorf("unexpected job: %+v", job)
				}
			}
		})
	}
}

func TestGetResults(t *testing.T) {
	fake := fakeService{results: func(_ context.Context, id, after int64, limit int) ([]domain.Measurement, error) {
		if id == 99 {
			return nil, domain.ErrJobNotFound
		}
		if id == 98 {
			return nil, domain.ErrResultsNotReady
		}
		if id != 42 || after != 5 || limit != 2 {
			return nil, fmt.Errorf("unexpected parameters: %d %d %d", id, after, limit)
		}
		return []domain.Measurement{{Seq: 6, Domain: "example.com"}}, nil
	}}
	for _, tc := range []struct {
		path   string
		status int
	}{
		{"/v1/jobs/42/results?after_seq=5&limit=2", 200},
		{"/v1/jobs/42/results?after_seq=-1", 400},
		{"/v1/jobs/42/results?limit=0", 400},
		{"/v1/jobs/99/results", 404},
		{"/v1/jobs/98/results", 409},
	} {
		t.Run(tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			New(fake).Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			if tc.status == 200 {
				var results []domain.Measurement
				if err := json.Unmarshal(rec.Body.Bytes(), &results); err != nil {
					t.Fatal(err)
				}
				if len(results) != 1 || results[0].Seq != 6 {
					t.Errorf("unexpected results: %+v", results)
				}
			}
		})
	}
}

func TestCancelJob(t *testing.T) {
	fake := fakeService{cancel: func(_ context.Context, id int64) error {
		if id == 42 {
			return nil
		}
		if id == 43 {
			return fmt.Errorf("cancel: %w", domain.ErrJobNotCancelable)
		}
		return domain.ErrJobNotFound
	}}
	for _, tc := range []struct {
		path   string
		status int
	}{{"/v1/jobs/42", 200}, {"/v1/jobs/0", 400}, {"/v1/jobs/99", 404}, {"/v1/jobs/43", 409}} {
		t.Run(tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			New(fake).Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, tc.path, nil))
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
		})
	}
}

func TestHealth(t *testing.T) {
	for _, tc := range []struct {
		path     string
		readyErr error
		status   int
		body     string
	}{
		{"/health/live", nil, 200, "I am alive"},
		{"/health/ready", nil, 200, "ready"},
		{"/health/ready", errors.New("database unavailable"), 503, "not ready\n"},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.path, tc.status), func(t *testing.T) {
			fake := fakeService{ready: func(context.Context) error { return tc.readyErr }}
			rec := httptest.NewRecorder()
			New(fake).Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if rec.Code != tc.status || rec.Body.String() != tc.body {
				t.Errorf("got %d %q, want %d %q", rec.Code, rec.Body.String(), tc.status, tc.body)
			}
		})
	}
}
