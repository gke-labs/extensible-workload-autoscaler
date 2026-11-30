package functionaltest

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/functionaltest/harness"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

const waitTimeout = 5 * time.Second

func promqlProviderClass(name, url string, extra map[string]string) *xasv1.MetricProviderClass {
	cfg := map[string]string{
		"url":            url,
		"scrapeInterval": "1s",
		"scrapeTimeout":  "1s",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	return &xasv1.MetricProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: xasv1.MetricProviderClassSpec{
			Type:   "PromQL",
			Config: cfg,
		},
	}
}

func TestExternalPromQLMetric(t *testing.T) {
	h := harness.New(t, harness.Options{ClusterName: "prod-cluster"})
	sampleTime := time.Unix(1700000000, 0).UTC()

	h.Prometheus.SetScalar("sum(queue_depth)", sampleTime, 42.5)
	h.CreateMetricProviderClass(t, promqlProviderClass("promql", h.Prometheus.URL(), nil))

	polID := policy.ID{Cluster: "prod-cluster", Namespace: "orders", Name: "worker"}
	h.XASServer.SetPolicy(pb.Policy_builder{
		Id: polID.Proto(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:     new("queue_depth"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(queue_depth)"},
				Gauge:    &pb.Gauge{},
			}.Build(),
		},
	}.Build())

	h.Start(t)

	got, err := h.XASServer.WaitForIngest(waitTimeout, func(req *pb.IngestMetricsRequest) bool {
		return hasMetricSample(req, "orders", "worker", "queue_depth")
	})
	if err != nil {
		t.Fatalf("Waiting for external metric ingest: %v", err)
	}

	wantPolicyMetrics := []*pb.PolicyMetricBatch{
		pb.PolicyMetricBatch_builder{
			Namespace: new("orders"),
			Name:      new("worker"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{
					Samples: []*pb.MetricSample{
						pb.MetricSample_builder{
							Name:      new("queue_depth"),
							Gauge:     new(42.5),
							Timestamp: timestamppb.New(sampleTime),
						}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}
	if got.GetClusterName() != "prod-cluster" {
		t.Errorf("ClusterName = %q, want %q", got.GetClusterName(), "prod-cluster")
	}
	if diff := cmp.Diff(wantPolicyMetrics, got.GetPolicyMetrics(), protocmp.Transform()); diff != "" {
		t.Errorf("PolicyMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestPodsPromQLMetricWithFilteringAndRecommenderOwnedMetric(t *testing.T) {
	h := harness.New(t, harness.Options{ClusterName: "prod-cluster"})
	sampleTime := time.Unix(1700000100, 0).UTC()

	h.Prometheus.SetVector("pod_qps_query",
		// Valid pod matching namespace & cluster
		harness.VectorSample{
			Labels:    map[string]string{"pod_name": "web-0", "namespace": "frontend", "cluster": "prod-cluster"},
			Timestamp: sampleTime,
			Value:     "12.5",
		},
		// Valid pod omitting optional namespace/cluster labels
		harness.VectorSample{
			Labels:    map[string]string{"pod_name": "web-1"},
			Timestamp: sampleTime,
			Value:     "25.0",
		},
		// Wrong namespace -> discarded
		harness.VectorSample{
			Labels:    map[string]string{"pod_name": "other-0", "namespace": "backend", "cluster": "prod-cluster"},
			Timestamp: sampleTime,
			Value:     "99.0",
		},
		// Wrong cluster -> discarded
		harness.VectorSample{
			Labels:    map[string]string{"pod_name": "other-1", "namespace": "frontend", "cluster": "staging"},
			Timestamp: sampleTime,
			Value:     "88.0",
		},
		// Duplicate pod -> both discarded
		harness.VectorSample{
			Labels:    map[string]string{"pod_name": "dup-0", "container": "app"},
			Timestamp: sampleTime,
			Value:     "1.0",
		},
		harness.VectorSample{
			Labels:    map[string]string{"pod_name": "dup-0", "container": "sidecar"},
			Timestamp: sampleTime,
			Value:     "2.0",
		},
		// Non-finite value -> discarded
		harness.VectorSample{
			Labels:    map[string]string{"pod_name": "bad-0", "namespace": "frontend", "cluster": "prod-cluster"},
			Timestamp: sampleTime,
			Value:     "NaN",
		},
	)

	h.CreateMetricProviderClass(t, promqlProviderClass("promql", h.Prometheus.URL(), map[string]string{
		"podLabel": "pod_name",
	}))

	polID := policy.ID{Cluster: "prod-cluster", Namespace: "frontend", Name: "web"}
	h.XASServer.SetPolicy(pb.Policy_builder{
		Id: polID.Proto(),
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"custom-rec": pb.MetricDefinitionList_builder{
				Definitions: []*pb.MetricDefinition{
					pb.MetricDefinition_builder{
						Name:     new("pod_qps"),
						Owner:    new("custom-rec"),
						Provider: new("promql"),
						Scope:    new("Pod"),
						Params:   map[string]string{"query": "pod_qps_query"},
						Gauge:    &pb.Gauge{},
					}.Build(),
				},
			}.Build(),
		},
	}.Build())

	h.Start(t)

	got, err := h.XASServer.WaitForIngest(waitTimeout, func(req *pb.IngestMetricsRequest) bool {
		return hasMetricSample(req, "frontend", "web", "pod_qps")
	})
	if err != nil {
		t.Fatalf("Waiting for pod metric ingest: %v", err)
	}

	wantPolicyMetrics := []*pb.PolicyMetricBatch{
		pb.PolicyMetricBatch_builder{
			Namespace: new("frontend"),
			Name:      new("web"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{
					PodName: new("web-0"),
					Samples: []*pb.MetricSample{
						pb.MetricSample_builder{
							Name:      new("pod_qps"),
							Owner:     new("custom-rec"),
							Gauge:     new(12.5),
							Timestamp: timestamppb.New(sampleTime),
						}.Build(),
					},
				}.Build(),
				pb.MetricBatch_builder{
					PodName: new("web-1"),
					Samples: []*pb.MetricSample{
						pb.MetricSample_builder{
							Name:      new("pod_qps"),
							Owner:     new("custom-rec"),
							Gauge:     new(25.0),
							Timestamp: timestamppb.New(sampleTime),
						}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}
	if diff := cmp.Diff(wantPolicyMetrics, got.GetPolicyMetrics(), protocmp.Transform()); diff != "" {
		t.Errorf("PolicyMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestLiveMetricProviderClassUpdateAndDeletion(t *testing.T) {
	h := harness.New(t, harness.Options{ClusterName: "prod-cluster"})
	ts := time.Unix(1700000200, 0).UTC()

	h.Prometheus.SetScalar("load_metric", ts, 10.0)
	secondProm := harness.NewFakePrometheus(t)
	secondProm.SetScalar("load_metric", ts, 200.0)

	class := h.CreateMetricProviderClass(t, promqlProviderClass("promql", h.Prometheus.URL(), nil))

	polID := policy.ID{Cluster: "prod-cluster", Namespace: "app", Name: "svc"}
	h.XASServer.SetPolicy(pb.Policy_builder{
		Id: polID.Proto(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:     new("load"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "load_metric"},
				Gauge:    &pb.Gauge{},
			}.Build(),
		},
	}.Build())

	h.Start(t)

	// Wait for initial sample from first backend.
	if _, err := h.XASServer.WaitForIngest(waitTimeout, func(req *pb.IngestMetricsRequest) bool {
		return hasGaugeValue(req, "load", 10.0)
	}); err != nil {
		t.Fatalf("Waiting for initial backend ingest: %v", err)
	}

	// Update MetricProviderClass URL to second Prometheus backend; real informer
	// event handler should stop the old scraper and start a new one.
	updated := class.DeepCopy()
	updated.Spec.Config["url"] = secondProm.URL()
	h.UpdateMetricProviderClass(t, updated)

	if _, err := h.XASServer.WaitForIngest(waitTimeout, func(req *pb.IngestMetricsRequest) bool {
		return hasGaugeValue(req, "load", 200.0)
	}); err != nil {
		t.Fatalf("Waiting for updated backend ingest: %v", err)
	}

	// Delete MetricProviderClass and verify the running scraper stops and its
	// goroutine exits cleanly.
	h.DeleteMetricProviderClass(t, "promql")
	if err := h.WaitForActiveScrapers(waitTimeout, 0); err != nil {
		t.Fatalf("Waiting for scrapers to stop after MetricProviderClass deletion: %v", err)
	}
}

func TestPolicyUpdateAndDeletionLifecycle(t *testing.T) {
	h := harness.New(t, harness.Options{ClusterName: "prod-cluster"})
	ts := time.Unix(1700000300, 0).UTC()

	h.Prometheus.SetScalar("query_a", ts, 11.0)
	h.Prometheus.SetScalar("query_b", ts, 22.0)
	h.CreateMetricProviderClass(t, promqlProviderClass("promql", h.Prometheus.URL(), nil))

	polID := policy.ID{Cluster: "prod-cluster", Namespace: "app", Name: "api"}
	setPolicyWithQuery := func(q string) {
		h.XASServer.SetPolicy(pb.Policy_builder{
			Id: polID.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:     new("rps"),
					Provider: new("promql"),
					Params:   map[string]string{"query": q},
					Gauge:    &pb.Gauge{},
				}.Build(),
			},
		}.Build())
	}

	setPolicyWithQuery("query_a")
	h.Start(t)

	if _, err := h.XASServer.WaitForIngest(waitTimeout, func(req *pb.IngestMetricsRequest) bool {
		return hasGaugeValue(req, "rps", 11.0)
	}); err != nil {
		t.Fatalf("Waiting for query_a ingest: %v", err)
	}

	// Update query on policy -> old scraper stops, new scraper starts.
	setPolicyWithQuery("query_b")
	if _, err := h.XASServer.WaitForIngest(waitTimeout, func(req *pb.IngestMetricsRequest) bool {
		return hasGaugeValue(req, "rps", 22.0)
	}); err != nil {
		t.Fatalf("Waiting for query_b ingest: %v", err)
	}

	// Delete policy and verify the running scraper stops and its goroutine
	// exits cleanly.
	h.XASServer.DeletePolicy(polID)
	if err := h.WaitForActiveScrapers(waitTimeout, 0); err != nil {
		t.Fatalf("Waiting for scrapers to stop after policy deletion: %v", err)
	}
}

func TestPrometheusErrorRecovery(t *testing.T) {
	h := harness.New(t, harness.Options{ClusterName: "prod-cluster"})
	ts := time.Unix(1700000350, 0).UTC()

	h.Prometheus.SetError("flaky_query", http.StatusServiceUnavailable, "unavailable", "backend overloaded")
	h.CreateMetricProviderClass(t, promqlProviderClass("promql", h.Prometheus.URL(), nil))

	polID := policy.ID{Cluster: "prod-cluster", Namespace: "app", Name: "resilient"}
	h.XASServer.SetPolicy(pb.Policy_builder{
		Id: polID.Proto(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:     new("depth"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "flaky_query"},
				Gauge:    &pb.Gauge{},
			}.Build(),
		},
	}.Build())

	h.Start(t)

	// Wait until the scraper has observed at least one Prometheus error.
	if err := h.Prometheus.WaitForQuery(waitTimeout, "flaky_query", 1); err != nil {
		t.Fatalf("Waiting for failing PromQL query: %v", err)
	}
	if got := len(h.XASServer.IngestedRequests()); got != 0 {
		t.Fatalf("IngestedRequests() during Prometheus error = %d, want 0", got)
	}

	// Recover Prometheus -> subsequent scrape ingests successfully.
	h.Prometheus.SetScalar("flaky_query", ts, 55.0)
	if _, err := h.XASServer.WaitForIngest(waitTimeout, func(req *pb.IngestMetricsRequest) bool {
		return hasGaugeValue(req, "depth", 55.0)
	}); err != nil {
		t.Fatalf("Waiting for ingest after Prometheus recovery: %v", err)
	}
}

func TestInvalidMetricIsolatedFromValidMetric(t *testing.T) {
	h := harness.New(t, harness.Options{ClusterName: "prod-cluster"})
	ts := time.Unix(1700000400, 0).UTC()

	h.Prometheus.SetScalar("good_query", ts, 77.0)
	h.CreateMetricProviderClass(t, promqlProviderClass("promql", h.Prometheus.URL(), nil))

	polID := policy.ID{Cluster: "prod-cluster", Namespace: "app", Name: "mixed"}
	h.XASServer.SetPolicy(pb.Policy_builder{
		Id: polID.Proto(),
		Metrics: []*pb.MetricDefinition{
			// Invalid: unsupported filter on PromQL metric
			pb.MetricDefinition_builder{
				Name:     new("bad_metric"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "bad_query"},
				Label:    pb.LabelFiltering_builder{Filter: map[string]string{"env": "prod"}}.Build(),
				Gauge:    &pb.Gauge{},
			}.Build(),
			// Valid metric in the same policy
			pb.MetricDefinition_builder{
				Name:     new("good_metric"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "good_query"},
				Gauge:    &pb.Gauge{},
			}.Build(),
		},
	}.Build())

	h.Start(t)

	if _, err := h.XASServer.WaitForIngest(waitTimeout, func(req *pb.IngestMetricsRequest) bool {
		return hasGaugeValue(req, "good_metric", 77.0)
	}); err != nil {
		t.Fatalf("Waiting for valid metric ingest: %v", err)
	}

	if count := h.Prometheus.QueryCount("bad_query"); count != 0 {
		t.Errorf("QueryCount(bad_query) = %d, want 0", count)
	}
}

func hasMetricSample(req *pb.IngestMetricsRequest, ns, name, metricName string) bool {
	for _, pm := range req.GetPolicyMetrics() {
		if pm.GetNamespace() != ns || pm.GetName() != name {
			continue
		}
		for _, b := range pm.GetBatches() {
			for _, s := range b.GetSamples() {
				if s.GetName() == metricName {
					return true
				}
			}
		}
	}
	return false
}

func hasGaugeValue(req *pb.IngestMetricsRequest, metricName string, want float64) bool {
	for _, pm := range req.GetPolicyMetrics() {
		for _, b := range pm.GetBatches() {
			for _, s := range b.GetSamples() {
				if s.GetName() == metricName && s.GetGauge() == want {
					return true
				}
			}
		}
	}
	return false
}
