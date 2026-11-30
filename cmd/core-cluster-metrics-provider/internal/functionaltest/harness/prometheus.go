// Package harness provides an in-process hermetic test harness for
// core-cluster-metrics-provider functional tests, wiring a fake Prometheus
// HTTP API, an in-process gRPC XASServer over bufconn, a fake Kubernetes
// clientset with real SharedInformerFactory, and the real Manager/Scraper SUT.
package harness

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"
)

// VectorSample represents a single instant-vector sample returned by
// FakePrometheus.
type VectorSample struct {
	Labels    map[string]string
	Timestamp time.Time
	Value     string
}

type queryResponse struct {
	statusCode int
	payload    map[string]any
}

// FakePrometheus serves the Prometheus /api/v1/query HTTP API for functional
// tests.
type FakePrometheus struct {
	server *httptest.Server

	mu        sync.Mutex
	responses map[string]queryResponse
	counts    map[string]int
	queryCh   chan struct{}
}

// NewFakePrometheus starts a FakePrometheus HTTP server and registers its
// shutdown with t.Cleanup.
func NewFakePrometheus(t *testing.T) *FakePrometheus {
	t.Helper()
	fp := &FakePrometheus{
		responses: make(map[string]queryResponse),
		counts:    make(map[string]int),
		queryCh:   make(chan struct{}, 1),
	}
	fp.server = httptest.NewServer(http.HandlerFunc(fp.handleQuery))
	t.Cleanup(fp.server.Close)
	return fp
}

// URL returns the base URL of the fake Prometheus server (suitable for
// MetricProviderClass.spec.config["url"]).
func (fp *FakePrometheus) URL() string {
	return fp.server.URL
}

// SetScalar configures a scalar response for query.
func (fp *FakePrometheus) SetScalar(query string, ts time.Time, value float64) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.responses[query] = queryResponse{
		statusCode: http.StatusOK,
		payload: map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "scalar",
				"result":     []any{float64(ts.UnixNano()) / 1e9, strconv.FormatFloat(value, 'f', -1, 64)},
			},
		},
	}
}

// SetVector configures an instant vector response for query.
func (fp *FakePrometheus) SetVector(query string, samples ...VectorSample) {
	result := make([]any, 0, len(samples))
	for _, s := range samples {
		labels := s.Labels
		if labels == nil {
			labels = map[string]string{}
		}
		result = append(result, map[string]any{
			"metric": labels,
			"value":  []any{float64(s.Timestamp.UnixNano()) / 1e9, s.Value},
		})
	}

	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.responses[query] = queryResponse{
		statusCode: http.StatusOK,
		payload: map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "vector",
				"result":     result,
			},
		},
	}
}

// SetError configures an error response for query.
func (fp *FakePrometheus) SetError(query string, statusCode int, errType, errMsg string) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.responses[query] = queryResponse{
		statusCode: statusCode,
		payload: map[string]any{
			"status":    "error",
			"errorType": errType,
			"error":     errMsg,
		},
	}
}

// QueryCount returns how many times query has been executed against this
// server.
func (fp *FakePrometheus) QueryCount(query string) int {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	return fp.counts[query]
}

// WaitForQuery blocks until query has been executed at least minCount times or
// timeout elapses.
func (fp *FakePrometheus) WaitForQuery(timeout time.Duration, query string, minCount int) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	for {
		if fp.QueryCount(query) >= minCount {
			return nil
		}
		select {
		case <-fp.queryCh:
		case <-deadline.C:
			return fmt.Errorf("timed out after %s waiting for %d queries of %q (got %d)", timeout, minCount, query, fp.QueryCount(query))
		}
	}
}

func (fp *FakePrometheus) handleQuery(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/api/v1/query" {
		http.NotFound(w, r)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	query := r.FormValue("query")

	fp.mu.Lock()
	resp, ok := fp.responses[query]
	fp.mu.Unlock()

	if !ok {
		resp = queryResponse{
			statusCode: http.StatusBadRequest,
			payload: map[string]any{
				"status":    "error",
				"errorType": "bad_data",
				"error":     fmt.Sprintf("no fake response registered for query %q", query),
			},
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.statusCode)
	_ = json.NewEncoder(w).Encode(resp.payload)
	_ = http.NewResponseController(w).Flush()

	fp.mu.Lock()
	fp.counts[query]++
	fp.mu.Unlock()

	select {
	case fp.queryCh <- struct{}{}:
	default:
	}
}
