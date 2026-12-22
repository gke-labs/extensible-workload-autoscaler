package promqlfetcher

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	prommodel "github.com/prometheus/common/model"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/logtest"
)

func newFakePrometheusServer(t *testing.T, handler func(query string) (int, any)) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			http.NotFound(w, r)
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		statusCode, payload := handler(r.FormValue("query"))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			t.Errorf("Encoding fake prometheus response: %v", err)
		}
	}))
}

func TestNewValidation(t *testing.T) {
	tests := []struct {
		name       string
		httpClient *http.Client
		opts       *Options
		wantErr    bool
	}{
		{name: "nil_http_client", httpClient: nil, opts: &Options{Query: "up", Backend: "http://prom:9090"}, wantErr: true},
		{name: "nil_options", httpClient: http.DefaultClient, opts: nil, wantErr: true},
		{name: "missing_query", httpClient: http.DefaultClient, opts: &Options{Backend: "http://prom:9090"}, wantErr: true},
		{name: "missing_backend", httpClient: http.DefaultClient, opts: &Options{Query: "up"}, wantErr: true},
		{name: "invalid_backend_scheme", httpClient: http.DefaultClient, opts: &Options{Query: "up", Backend: "ftp://prom:9090"}, wantErr: true},
		{name: "invalid_backend_host", httpClient: http.DefaultClient, opts: &Options{Query: "up", Backend: "http:///path"}, wantErr: true},
		{name: "hostless_port_only_backend", httpClient: http.DefaultClient, opts: &Options{Query: "up", Backend: "http://:9090"}, wantErr: true},
		{name: "empty_trailing_query_mark", httpClient: http.DefaultClient, opts: &Options{Query: "up", Backend: "http://prom:9090?"}, wantErr: true},
		{
			name:       "pod_missing_namespace",
			httpClient: http.DefaultClient,
			opts: &Options{
				Query:   "up",
				Backend: "http://prom:9090",
				Pod:     &PodOptions{Labels: Labels{PodName: "pod"}},
			},
			wantErr: true,
		},
		{
			name:       "pod_missing_pod_label",
			httpClient: http.DefaultClient,
			opts: &Options{
				Query:   "up",
				Backend: "http://prom:9090",
				Pod:     &PodOptions{Namespace: "default"},
			},
			wantErr: true,
		},
		{
			name:       "valid_external",
			httpClient: http.DefaultClient,
			opts:       &Options{Query: "up", Backend: "http://prom:9090"},
			wantErr:    false,
		},
		{
			name:       "valid_pod",
			httpClient: http.DefaultClient,
			opts: &Options{
				Query:   "up",
				Backend: "https://prom.example.com/prefix",
				Pod: &PodOptions{
					Namespace: "default",
					Labels:    Labels{PodName: "pod", Namespace: "namespace", ClusterName: "cluster"},
				},
			},
			wantErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, err := New(tc.httpClient, tc.opts)
			if tc.wantErr {
				if err == nil {
					t.Fatal("New() expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("New() unexpected error: %v", err)
			}
			if f.Type() != Type {
				t.Errorf("Type() = %q, want %q", f.Type(), Type)
			}
		})
	}

	t.Run("sanitizes_credentials_query_fragment_and_unparseable_urls_in_errors", func(t *testing.T) {
		for _, badURL := range []string{
			"ftp://user:supersecret@prom:9090/path?token=myquerytoken#myfrag",
			"https://user:supersecret@prom:9090",
			"https://supersecret@prom:9090",
			"http:supersecret",
			"https://prom:9090?token=myquerytoken",
			"https://prom:9090?",
			"https://prom:9090#myfrag",
			"http://prom:9090/\x7fsecret",
		} {
			_, err := New(http.DefaultClient, &Options{Query: "up", Backend: badURL})
			if err == nil {
				t.Fatalf("New(%q) expected error, got nil", badURL)
			}
			for _, secret := range []string{"supersecret", "myquerytoken", "myfrag", "\x7fsecret"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("Error %q leaked sensitive substring %q", err.Error(), secret)
				}
			}
		}
	})

	t.Run("sanitizes_url_error_query_params_from_transport_errors", func(t *testing.T) {
		rawErr := &url.Error{
			Op:  "Get",
			URL: "https://user:supersecret@prom:9090/api/v1/query?query=secret_metric&token=myquerytoken#myfrag",
			Err: context.DeadlineExceeded,
		}
		got := sanitizeQueryError(rawErr)
		for _, secret := range []string{"supersecret", "secret_metric", "myquerytoken", "myfrag"} {
			if strings.Contains(got.Error(), secret) {
				t.Errorf("Sanitized error %q leaked sensitive substring %q", got.Error(), secret)
			}
		}
	})
}

func TestFetchMetricExternal(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	fakeClock := &clock.FakeClock{CurrentTime: ts}

	tests := []struct {
		name       string
		statusCode int
		resp       map[string]any
		want       model.MetricPoints
		wantErr    bool
	}{
		{
			name:       "scalar_result",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "scalar",
					"result":     []any{1700000000.0, "42.5"},
				},
			},
			want: model.MetricPoints{{Timestamp: ts, Value: 42.5}},
		},
		{
			name:       "single_element_vector",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result": []any{
						map[string]any{
							"metric": map[string]string{"queue": "jobs"},
							"value":  []any{1700000000.0, "100"},
						},
					},
				},
			},
			want: model.MetricPoints{{Timestamp: ts, Value: 100}},
		},
		{
			name:       "empty_vector_errors",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result":     []any{},
				},
			},
			wantErr: true,
		},
		{
			name:       "nil_vector_sample_errors",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result":     []any{nil},
				},
			},
			wantErr: true,
		},
		{
			name:       "native_histogram_sample_errors",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result": []any{
						map[string]any{
							"metric": map[string]string{"queue": "jobs"},
							"histogram": []any{1700000000.0, map[string]any{
								"count":   "10",
								"sum":     "25.5",
								"buckets": []any{[]any{0, "0", "1", "10"}},
							}},
						},
					},
				},
			},
			wantErr: true,
		},
		{
			name:       "multi_element_vector_errors",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result": []any{
						map[string]any{"metric": map[string]string{"a": "1"}, "value": []any{1700000000.0, "1"}},
						map[string]any{"metric": map[string]string{"a": "2"}, "value": []any{1700000000.0, "2"}},
					},
				},
			},
			wantErr: true,
		},
		{
			name:       "scalar_nan_errors",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "scalar",
					"result":     []any{1700000000.0, "NaN"},
				},
			},
			wantErr: true,
		},
		{
			name:       "vector_pos_inf_errors",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result": []any{
						map[string]any{"metric": map[string]string{"queue": "jobs"}, "value": []any{1700000000.0, "+Inf"}},
					},
				},
			},
			wantErr: true,
		},
		{
			name:       "unsupported_string_result_errors",
			statusCode: http.StatusOK,
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "string",
					"result":     []any{1700000000.0, "hello"},
				},
			},
			wantErr: true,
		},
		{
			name:       "prometheus_api_error",
			statusCode: http.StatusBadRequest,
			resp: map[string]any{
				"status":    "error",
				"errorType": "bad_data",
				"error":     "parse error",
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotQuery string
			srv := newFakePrometheusServer(t, func(query string) (int, any) {
				gotQuery = query
				return tc.statusCode, tc.resp
			})
			defer srv.Close()

			f, err := NewWithClock(srv.Client(), &Options{
				ClusterName: "prod-cluster",
				Query:       "sum(queue_depth)",
				Backend:     srv.URL,
			}, fakeClock)
			if err != nil {
				t.Fatalf("NewWithClock() unexpected error: %v", err)
			}

			got, err := f.FetchMetric(t.Context())
			if gotQuery != "sum(queue_depth)" {
				t.Errorf("Received query = %q, want %q", gotQuery, "sum(queue_depth)")
			}
			if tc.wantErr {
				if err == nil {
					t.Fatal("FetchMetric() expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("FetchMetric() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("FetchMetric() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("nil_typed_scalar_errors", func(t *testing.T) {
		f := &Fetcher{options: &Options{}}
		var nilScalar *prommodel.Scalar
		if _, err := f.toExternalPoints(nilScalar); err == nil {
			t.Fatal("toExternalPoints(nilScalar) expected error, got nil")
		}
	})

	t.Run("logs_prometheus_warnings", func(t *testing.T) {
		logs, cancel := logtest.InitRecording(log.WithLevel(slog.LevelWarn))
		defer cancel()

		srv := newFakePrometheusServer(t, func(string) (int, any) {
			return http.StatusOK, map[string]any{
				"status":   "success",
				"warnings": []string{"partial response"},
				"data": map[string]any{
					"resultType": "scalar",
					"result":     []any{1700000000.0, "1"},
				},
			}
		})
		defer srv.Close()

		f, err := NewWithClock(srv.Client(), &Options{Query: "up", Backend: srv.URL}, fakeClock)
		if err != nil {
			t.Fatalf("NewWithClock() unexpected error: %v", err)
		}
		ctx := log.CtxWithAttrs(t.Context(),
			log.ClusterAttr("prod"),
			log.PolicyAttr(log.KRef("app", "web")),
			log.MetricAttr("qps"),
		)
		if _, err := f.FetchMetric(ctx); err != nil {
			t.Fatalf("FetchMetric() unexpected error: %v", err)
		}
		got := strings.Join(logs.Lines(), "\n")
		for _, want := range []string{`"severity":"WARN"`, "partial response", `"cluster":"prod"`, `"metric":"qps"`, `"name":"web"`, `"namespace":"app"`} {
			if !strings.Contains(got, want) {
				t.Errorf("Logs = %q, want substring %q", got, want)
			}
		}
	})
}

func TestFetchMetricPods(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	fakeClock := &clock.FakeClock{CurrentTime: ts}

	tests := []struct {
		name    string
		labels  Labels
		resp    map[string]any
		want    model.MetricPoints
		wantErr bool
	}{
		{
			name:   "scalar_rejected",
			labels: Labels{PodName: "pod", Namespace: "namespace", ClusterName: "cluster"},
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "scalar",
					"result":     []any{1700000000.0, "1"},
				},
			},
			wantErr: true,
		},
		{
			name:   "empty_vector_allowed",
			labels: Labels{PodName: "pod", Namespace: "namespace", ClusterName: "cluster"},
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result":     []any{},
				},
			},
			want: nil,
		},
		{
			name:   "filters_mismatched_labels_drops_missing_pod_nil_and_duplicates",
			labels: Labels{PodName: "pod", Namespace: "namespace", ClusterName: "cluster"},
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result": []any{
						// Malformed nil element -> skipped without panicking
						nil,
						// Matches all labels
						map[string]any{
							"metric": map[string]string{"pod": "pod-1", "namespace": "app-ns", "cluster": "prod"},
							"value":  []any{1700000000.0, "10"},
						},
						// Omits optional namespace/cluster labels -> still accepted
						map[string]any{
							"metric": map[string]string{"pod": "pod-2"},
							"value":  []any{1700000000.0, "20"},
						},
						// Wrong namespace -> discarded
						map[string]any{
							"metric": map[string]string{"pod": "pod-wrong-ns", "namespace": "other-ns", "cluster": "prod"},
							"value":  []any{1700000000.0, "30"},
						},
						// Wrong cluster -> discarded
						map[string]any{
							"metric": map[string]string{"pod": "pod-wrong-cluster", "namespace": "app-ns", "cluster": "staging"},
							"value":  []any{1700000000.0, "40"},
						},
						// Missing pod label -> discarded
						map[string]any{
							"metric": map[string]string{"namespace": "app-ns", "cluster": "prod"},
							"value":  []any{1700000000.0, "50"},
						},
						// Duplicate pod -> both samples discarded
						map[string]any{
							"metric": map[string]string{"pod": "pod-dup", "container": "a"},
							"value":  []any{1700000000.0, "60"},
						},
						map[string]any{
							"metric": map[string]string{"pod": "pod-dup", "container": "b"},
							"value":  []any{1700000000.0, "70"},
						},
						// Duplicate pod where second series is NaN -> still discarded as duplicate
						map[string]any{
							"metric": map[string]string{"pod": "pod-dup-nan", "container": "a"},
							"value":  []any{1700000000.0, "80"},
						},
						map[string]any{
							"metric": map[string]string{"pod": "pod-dup-nan", "container": "b"},
							"value":  []any{1700000000.0, "NaN"},
						},
						// Native histogram sample -> discarded instead of emitted as 0.0
						map[string]any{
							"metric": map[string]string{"pod": "pod-hist", "namespace": "app-ns", "cluster": "prod"},
							"histogram": []any{1700000000.0, map[string]any{
								"count":   "10",
								"sum":     "25.5",
								"buckets": []any{[]any{0, "0", "1", "10"}},
							}},
						},
						// Non-finite values -> discarded without breaking valid pods
						map[string]any{
							"metric": map[string]string{"pod": "pod-nan", "namespace": "app-ns", "cluster": "prod"},
							"value":  []any{1700000000.0, "NaN"},
						},
						map[string]any{
							"metric": map[string]string{"pod": "pod-inf", "namespace": "app-ns", "cluster": "prod"},
							"value":  []any{1700000000.0, "-Inf"},
						},
					},
				},
			},
			want: model.MetricPoints{
				{Timestamp: ts, Value: 10, PodName: "pod-1"},
				{Timestamp: ts, Value: 20, PodName: "pod-2"},
			},
		},
		{
			name:   "custom_label_names",
			labels: Labels{PodName: "pod_name", Namespace: "k8s_ns", ClusterName: "k8s_cluster"},
			resp: map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result": []any{
						map[string]any{
							"metric": map[string]string{"pod_name": "p1", "k8s_ns": "app-ns", "k8s_cluster": "prod"},
							"value":  []any{1700000000.0, "5.5"},
						},
						map[string]any{
							"metric": map[string]string{"pod_name": "p2", "k8s_ns": "wrong", "k8s_cluster": "prod"},
							"value":  []any{1700000000.0, "6.5"},
						},
					},
				},
			},
			want: model.MetricPoints{
				{Timestamp: ts, Value: 5.5, PodName: "p1"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := newFakePrometheusServer(t, func(string) (int, any) {
				return http.StatusOK, tc.resp
			})
			defer srv.Close()

			f, err := NewWithClock(srv.Client(), &Options{
				ClusterName: "prod",
				Query:       "rate(http_requests_total[1m])",
				Backend:     srv.URL,
				Pod: &PodOptions{
					Namespace: "app-ns",
					Labels:    tc.labels,
				},
			}, fakeClock)
			if err != nil {
				t.Fatalf("NewWithClock() unexpected error: %v", err)
			}

			got, err := f.FetchMetric(t.Context())
			if tc.wantErr {
				if err == nil {
					t.Fatal("FetchMetric() expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("FetchMetric() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("FetchMetric() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
