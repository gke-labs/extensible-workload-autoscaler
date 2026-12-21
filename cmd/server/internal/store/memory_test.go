package store

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

func podAggregation(op string) *pb.Aggregation {
	return pb.Aggregation_builder{
		Series: []*pb.SeriesAggregation{
			pb.SeriesAggregation_builder{Op: new(op), Label: new(label.Pod)}.Build(),
		},
	}.Build()
}

func podRateAggregation(op string) *pb.Aggregation {
	return pb.Aggregation_builder{
		Temporal: pb.TemporalAggregation_builder{
			Op:     new("Rate"),
			Window: durationpb.New(time.Minute),
		}.Build(),
		Series: []*pb.SeriesAggregation{
			pb.SeriesAggregation_builder{Op: new(op), Label: new(label.Pod)}.Build(),
		},
	}.Build()
}

func TestMetricCalculations(t *testing.T) {
	tests := []struct {
		name     string
		metrics  []*pb.MetricDefinition
		ingest   func(s *MemoryStore, clk *clock.FakeClock, ns, pol string)
		workload []*pb.PodState
		want     map[string]float64
	}{
		{
			name: "Counters: Rate Calculation (Avg)",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("requests"), Aggregation: podRateAggregation("Avg")}.Build(),
			},
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(), pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				// T0
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p1", "requests", 100)
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p2", "requests", 200)
				// T1 (+10s)
				clk.Advance(10 * time.Second)
				// p1: +20 in 10s = 2.0 req/s
				// p2: +40 in 10s = 4.0 req/s
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p1", "requests", 120)
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p2", "requests", 240)
			},
			// Avg(2.0, 4.0) = 3.0
			want: map[string]float64{"requests": 3.0},
		},
		{
			name: "Counters: Rate Calculation (Sum)",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("requests"), Aggregation: podRateAggregation("Sum")}.Build(),
			},
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(), pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p1", "requests", 100)
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p2", "requests", 200)
				clk.Advance(10 * time.Second)
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p1", "requests", 120)
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p2", "requests", 240)
			},
			// Sum(2.0, 4.0) = 6.0
			want: map[string]float64{"requests": 6.0},
		},
		{
			name: "Counters: Rate Calculation (Reset)",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("requests"), Aggregation: podRateAggregation("Sum")}.Build(),
			},
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p1", "requests", 100)
				clk.Advance(10 * time.Second)
				// p1 restarted: its counter counts from zero again.
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p1", "requests", 20)
				clk.Advance(10 * time.Second)
				ingestCounter(s, clk.Now().Unix(), ns, pol, "p1", "requests", 60)
			},
			// (20 + 40) in 20s = 3.0 req/s, rather than (60 - 100) / 20s.
			want: map[string]float64{"requests": 3.0},
		},
		{
			name: "Gauges: Max Aggregation",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("queue_depth"), Aggregation: podAggregation("Max")}.Build(),
			},
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(), pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				ingest(s, clk.Now().Unix(), ns, pol, "p1", "queue_depth", 10)
				ingest(s, clk.Now().Unix(), ns, pol, "p2", "queue_depth", 50)
			},
			// Max(10, 50) = 50
			want: map[string]float64{"queue_depth": 50},
		},
		{
			name: "Gauges: Min Aggregation",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("latency"), Aggregation: podAggregation("Min")}.Build(),
			},
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(), pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				ingest(s, clk.Now().Unix(), ns, pol, "p1", "latency", 100)
				ingest(s, clk.Now().Unix(), ns, pol, "p2", "latency", 50)
			},
			// Min(100, 50) = 50
			want: map[string]float64{"latency": 50},
		},
		{
			name: "Counters: Rapid Updates (Same Timestamp)",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("reqs"), Aggregation: podRateAggregation("Sum")}.Build(),
			},
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				t0 := clk.Now().Unix()
				ingestCounter(s, t0, ns, pol, "p1", "reqs", 100)
				ingestCounter(s, t0, ns, pol, "p1", "reqs", 150) // Same timestamp: ignored, the first sample wins.

				clk.Advance(10 * time.Second)
				t1 := clk.Now().Unix()
				ingestCounter(s, t1, ns, pol, "p1", "reqs", 250) // diff = 250 - 100 = 150. rate = 150/10 = 15
			},
			want: map[string]float64{"reqs": 15.0},
		},
		{
			name: "Readiness: Ignore NotReady Pods",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Aggregation: podAggregation("Avg")}.Build(),
			},
			// p2 is NotReady
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(), pb.PodState_builder{Name: new("p2"), IsReady: new(false)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu", 10)
				ingest(s, clk.Now().Unix(), ns, pol, "p2", "cpu", 1000) // Should be ignored
			},
			// Avg(10) = 10. (Not 505)
			want: map[string]float64{"cpu": 10.0},
		},
		{
			name: "Window: Stale gauge is held",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Aggregation: podAggregation("Avg")}.Build(),
			},
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				// A gauge that stopped reporting 70s ago is still reported
				// until its series is garbage collected.
				oldTime := clk.Now().Add(-70 * time.Second).Unix()
				ingest(s, oldTime, ns, pol, "p1", "cpu", 100)
			},
			want: map[string]float64{"cpu": 100.0},
		},
		{
			name: "Window: Data Expiry",
			metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Aggregation: podAggregation("Avg")}.Build(),
			},
			workload: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()},
			ingest: func(s *MemoryStore, clk *clock.FakeClock, ns, pol string) {
				// The series stopped reporting longer than seriesRetention
				// ago: it is garbage collected.
				oldTime := clk.Now().Add(-seriesRetention - time.Minute).Unix()
				ingest(s, oldTime, ns, pol, "p1", "cpu", 100)
			},
			// No series left -> No metric calculated
			want: map[string]float64{}, // Empty
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(1000, 0)
			clk := &clock.FakeClock{CurrentTime: start}
			s := NewMemoryStoreWithClock(clk)

			policyName := "test-policy"
			ns := "default"

			policy := pb.Policy_builder{
				Id:       pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(policyName)}.Build(),
				Metrics:  tc.metrics,
				Workload: pb.WorkloadRef_builder{Name: new("app")}.Build(),
			}.Build()
			s.UpdatePolicy("default", true, policy)

			if tc.workload != nil {
				s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
					Id:       pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(policyName)}.Build(),
					Workload: pb.Workload_builder{Pods: tc.workload}.Build(),
				}.Build())
			}

			tc.ingest(s, clk, ns, policyName)

			s.CalculateAll()

			cm := policyControlMetrics(s, pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(policyName)}.Build())
			got := make(map[string]float64)
			if cm != nil {
				got = cm.GetValues()
			}

			// For missing keys in want (empty map), got should be empty or nil
			if len(tc.want) == 0 && len(got) > 0 {
				t.Errorf("Expected no metrics, got %v", got)
			}

			if diff := cmp.Diff(tc.want, got, cmpopts.EquateApprox(0, 0.0001)); diff != "" {
				t.Errorf("Metric calculation mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// --- Helpers ---

// policyControlMetrics returns the policy-wide control metrics of a policy,
// nil if it has not been calculated.
func policyControlMetrics(s *MemoryStore, id *pb.PolicyId) *pb.ControlMetrics {
	res, _ := s.GetControlMetrics(id)
	return res.GetControlMetrics()
}

func ingest(s *MemoryStore, ts int64, ns, pol, pod, metric string, val float64) {
	ingestWithLabels(s, ts, ns, pol, pod, metric, val, nil)
}

func ingestWithLabels(s *MemoryStore, ts int64, ns, pol, pod, metric string, val float64, labels map[string]string) {
	addBatchSample(s, ts, ns, pol, pod, pb.MetricSample_builder{
		Name:      new(metric),
		Gauge:     new(val),
		Labels:    labels,
		Timestamp: timestamppb.New(time.Unix(ts, 0)),
	}.Build())
}

func ingestCounter(s *MemoryStore, ts int64, ns, pol, pod, metric string, val float64) {
	addBatchSample(s, ts, ns, pol, pod, pb.MetricSample_builder{
		Name:      new(metric),
		Counter:   new(val),
		Timestamp: timestamppb.New(time.Unix(ts, 0)),
	}.Build())
}

// addBatchSample ingests a single sample, reported by pod at ts.
func addBatchSample(s *MemoryStore, ts int64, ns, pol, pod string, sample *pb.MetricSample) {
	s.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("default"),
		Timestamp:   timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new(ns), Name: new(pol),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{
				PodName: new(pod),
				Samples: []*pb.MetricSample{sample},
			}.Build()},
		}.Build()},
	}.Build())
}

func TestRecommendationArbitration(t *testing.T) {
	// Verify Max(Scaling) logic
	start := time.Unix(1000, 0)
	clk := &clock.FakeClock{CurrentTime: start}
	s := NewMemoryStoreWithClock(clk)

	policy := pb.Policy_builder{
		Id:          pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("arb-pol")}.Build(),
		MinReplicas: new(int32(1)),
		MaxReplicas: new(int32(10)),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("r1"), Recommender: new("Linear"), Type: new("Linear")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("r2"), Recommender: new("Linear"), Type: new("Linear")}.Build(),
		},
	}.Build()
	s.UpdatePolicy("default", true, policy)

	// R1=3, R2=5 -> Result=5.
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("arb-pol")}.Build(), RecommenderName: new("r1"),
		Recommendation: pb.Recommendation_builder{Replicas: new(int32(3))}.Build(),
	}.Build())
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("arb-pol")}.Build(), RecommenderName: new("r2"),
		Recommendation: pb.Recommendation_builder{Replicas: new(int32(5))}.Build(),
	}.Build())

	s.CalculateAll()
	rec, _ := s.GetArbitratedRecommendation(pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("arb-pol")}.Build())
	if rec.GetRecommendation().GetReplicas() != 5 {
		t.Errorf("Want 5, Got %d", rec.GetRecommendation().GetReplicas())
	}
}

func TestDump(t *testing.T) {
	start := time.Unix(1000, 0)
	clk := &clock.FakeClock{CurrentTime: start}
	s := NewMemoryStoreWithClock(clk)

	// 1. Policy
	policy := pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("dump-pol")}.Build(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{Name: new("cpu"), Aggregation: podAggregation("Avg")}.Build(),
		},
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("cpu-rec"), Recommender: new("Linear"), Type: new("Linear"), Params: map[string]string{"metric": "cpu", "target": "0.5"}}.Build(),
		},
		Workload:    pb.WorkloadRef_builder{Name: new("app")}.Build(),
		MinReplicas: new(int32(1)),
		MaxReplicas: new(int32(10)),
	}.Build()
	stored := mustUpdatePolicy(t, s, "default", policy)
	if stored.GetEtag() == "" {
		t.Fatal("UpdatePolicy() returned a policy without an ETag")
	}

	// 2. Workload
	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("dump-pol")}.Build(),
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build())

	// 3. Ingest (Series)
	s.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("default"),
		Timestamp:   timestamppb.New(time.Unix(1000, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("default"), Name: new("dump-pol"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{
				PodName: new("p1"),
				Samples: []*pb.MetricSample{pb.MetricSample_builder{
					Name: new("cpu"), Gauge: new(1.0), Timestamp: timestamppb.New(time.Unix(1000, 0)),
				}.Build()},
			}.Build()},
		}.Build()},
	}.Build())

	// 4. Calculate (ControlMetrics, RecommenderStatuses, arbitrated Recommendation)
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id:              pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("dump-pol")}.Build(),
		RecommenderName: new("cpu-rec"),
		Recommendation: pb.Recommendation_builder{
			Replicas: new(int32(2)),
		}.Build(),
	}.Build())

	s.CalculateAll()

	dump := s.Dump()
	data, err := json.MarshalIndent(dump, "", "  ")
	if err != nil {
		t.Fatalf("Failed to marshal dump: %v", err)
	}

	expected := `{
  "default/default/dump-pol": {
    "Policy": {
      "id": {
        "cluster_name": "default",
        "namespace": "default",
        "name": "dump-pol"
      },
      "workload": {
        "name": "app"
      },
      "min_replicas": 1,
      "max_replicas": 10,
      "metrics": [
        {
          "name": "cpu",
          "aggregation": {
            "series": [
              {
                "op": "Avg",
                "label": "xas.dev/pod"
              }
            ]
          }
        }
      ],
      "scaling": [
        {
          "recommender": "Linear",
          "name": "cpu-rec",
          "params": {
            "metric": "cpu",
            "target": "0.5"
          },
          "type": "Linear"
        }
      ],
      "etag": "ETAG"
    },
    "Workload": {
      "p1": {
        "name": "p1",
        "is_ready": true
      }
    },
    "Metrics": {
      "Series": {
        "cpu": {
          "Series": {
            "70281dc89bbc2cf3": {
              "ResourceName": "",
              "Labels": {
                "xas.dev/pod": "p1"
              },
              "Type": "Gauge",
              "LastRaw": {
                "Timestamp": "1970-01-01T00:16:40Z",
                "Value": 1,
                "Distribution": null
              },
              "LastRawWindow": 0,
              "LastIngested": "1970-01-01T00:16:40Z"
            }
          },
          "ResourceName": ""
        }
      }
    },
    "Events": [],
    "ArbitratedRecommendation": {
      "replicas": 2
    },
    "Explanation": [
      {
        "message": "",
        "last_updated": "1970-01-01T00:16:40Z",
        "mode": "",
        "name": "cpu-rec",
        "type": "Linear",
        "replicas": 2
      }
    ],
    "RecommenderStatuses": {
      "cpu-rec": {
        "message": "",
        "last_updated": "1970-01-01T00:16:40Z",
        "mode": "",
        "name": "cpu-rec",
        "type": "Linear",
        "replicas": 2
      }
    },
    "ControlMetrics": {
      "timestamp": "1970-01-01T00:16:40Z",
      "ready_replicas": 1,
      "control_metrics": {
        "values": {
          "cpu": 1
        }
      }
    }
  }
}`
	expected = strings.Replace(expected, `"etag": "ETAG"`, `"etag": "`+stored.GetEtag()+`"`, 1)

	if string(data) != expected {
		t.Errorf("Dump JSON mismatch.\nWant:\n%s\nGot:\n%s", expected, string(data))
	}
}

func TestWindowedMetrics(t *testing.T) {
	start := time.Unix(1000, 0)
	clk := &clock.FakeClock{CurrentTime: start}
	s := NewMemoryStoreWithClock(clk)
	ns, pol := "default", "window-pol"

	// 1. Policy with Windowed Metrics
	policy := pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name: new("cpu_hist"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("DecayingDistribution(0.1,p100)"),
						Window: durationpb.New(24 * time.Hour),
					}.Build(),
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Max")}.Build(),
					},
				}.Build(),
			}.Build(),
			pb.MetricDefinition_builder{
				Name:        new("cpu_slide"),
				Aggregation: podAggregation("Avg"),
			}.Build(),
		},
		Workload: pb.WorkloadRef_builder{Name: new("app")}.Build(),
	}.Build()
	s.UpdatePolicy("default", true, policy)

	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id:       pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	// 2. Ingest Data (Spiky)
	// T0: Low usage
	ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu_hist", 0.1)
	ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu_slide", 0.1)

	// T1: Spike (1m later)
	clk.Advance(1 * time.Minute)
	ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu_hist", 1.0)
	ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu_slide", 1.0)

	// T2: Back to normal (2m later)
	clk.Advance(1 * time.Minute)
	ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu_hist", 0.1)
	ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu_slide", 0.1)

	s.CalculateAll()
	cm := policyControlMetrics(s, pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build())

	// Histogram should remember the 1.0 spike (approx 1.0 bucket upper bound -> 1.1)
	// Sliding Window (Max) should see 1.0.
	gotHist := cm.GetValues()["cpu_hist"]
	gotSlide := cm.GetValues()["cpu_slide"]

	// Decaying Histogram p100 should capture the max bucket.
	// 1.0 falls into bucket [1.0, 1.1) or similar depending on implementation.
	// Let's just check it's >= 1.0
	if gotHist < 1.0 {
		t.Errorf("Histogram: Want >= 1.0, Got %f", gotHist)
	}

	// Gauge is now instantaneous, latest value is 0.1
	if gotSlide != 0.1 {
		t.Errorf("Gauge: Want 0.1, Got %f", gotSlide)
	}

	// T3: 6m later. Latest is 0.2.
	clk.Advance(6 * time.Minute)
	// Ingest new low value to trigger update
	ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu_slide", 0.2)

	s.CalculateAll()
	cm = policyControlMetrics(s, pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build())

	// Gauge should see 0.2.
	if cm.GetValues()["cpu_slide"] != 0.2 {
		t.Errorf("Gauge: Want 0.2, Got %f", cm.GetValues()["cpu_slide"])
	}
}

func TestDeletePolicy(t *testing.T) {
	s := NewMemoryStore()
	ns, name := "default", "pol"
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(name)}.Build()

	// 1. Setup state
	s.UpdatePolicy("default", true, pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(name)}.Build(),
	}.Build())
	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{Id: id, Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1")}.Build()}}.Build()}.Build())
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{Id: id, RecommenderName: new("r1"), Recommendation: pb.Recommendation_builder{Replicas: new(int32(1))}.Build()}.Build())

	// 2. Delete
	s.DeletePolicy(id)

	// 3. Verify
	if s.GetPolicy(id) != nil {
		t.Error("Policy still exists after deletion")
	}

	// Internal maps should be empty (or at least key should be missing)
	dump := s.Dump().(map[policy.ID]*PolicyState)
	if _, exists := dump[policy.ID{Cluster: "default", Namespace: "default", Name: "pol"}]; exists {
		t.Error("PolicyState still exists after deletion")
	}
}

func TestMultiTenantIsolation(t *testing.T) {
	start := time.Unix(1000, 0)
	clk := &clock.FakeClock{CurrentTime: start}
	s := NewMemoryStoreWithClock(clk)
	ns, name := "default", "common-policy"

	// 1. Setup Policies for Cluster A and Cluster B
	polA := pb.Policy_builder{
		Id:      pb.PolicyId_builder{ClusterName: new("cluster-A"), Namespace: new(ns), Name: new(name)}.Build(),
		Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("m"), Aggregation: podAggregation("Avg")}.Build()},
	}.Build()
	s.UpdatePolicy("cluster-A", true, polA)

	polB := pb.Policy_builder{
		Id:      pb.PolicyId_builder{ClusterName: new("cluster-B"), Namespace: new(ns), Name: new(name)}.Build(),
		Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("m"), Aggregation: podAggregation("Avg")}.Build()},
	}.Build()
	s.UpdatePolicy("cluster-B", true, polB)

	// 2. Setup Workloads
	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id:       pb.PolicyId_builder{ClusterName: new("cluster-A"), Namespace: new(ns), Name: new(name)}.Build(),
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-a"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())
	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id:       pb.PolicyId_builder{ClusterName: new("cluster-B"), Namespace: new(ns), Name: new(name)}.Build(),
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-b"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	// 3. Ingest Data (Value 100 for A, 200 for B)
	s.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("cluster-A"), Timestamp: timestamppb.New(time.Unix(1000, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new(ns), Name: new(name),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-a"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m"), Gauge: new(float64(100)), Timestamp: timestamppb.New(time.Unix(1000, 0))}.Build()}}.Build()},
		}.Build()},
	}.Build())
	s.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("cluster-B"), Timestamp: timestamppb.New(time.Unix(1000, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new(ns), Name: new(name),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-b"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m"), Gauge: new(float64(200)), Timestamp: timestamppb.New(time.Unix(1000, 0))}.Build()}}.Build()},
		}.Build()},
	}.Build())

	s.CalculateAll()

	// 4. Verify Isolation
	resA, okA := s.GetControlMetrics(pb.PolicyId_builder{ClusterName: new("cluster-A"), Namespace: new(ns), Name: new(name)}.Build())
	if !okA || resA.GetControlMetrics().GetValues()["m"] != 100 {
		t.Errorf("Cluster A: Want 100, Got %v", resA)
	}

	resB, okB := s.GetControlMetrics(pb.PolicyId_builder{ClusterName: new("cluster-B"), Namespace: new(ns), Name: new(name)}.Build())
	if !okB || resB.GetControlMetrics().GetValues()["m"] != 200 {
		t.Errorf("Cluster B: Want 200, Got %v", resB)
	}

	// 5. Verify ListPolicies Filtering
	listA := s.ListPolicies("cluster-A")
	if len(listA) != 1 {
		t.Errorf("ListPolicies(cluster-A): Want 1, Got %d", len(listA))
	}
	listB := s.ListPolicies("cluster-B")
	if len(listB) != 1 {
		t.Errorf("ListPolicies(cluster-B): Want 1, Got %d", len(listB))
	}
	listAll := s.ListPolicies("") // All
	if len(listAll) != 2 {
		t.Errorf("ListPolicies(''): Want 2, Got %d", len(listAll))
	}
}

func TestOrphanedMetricCleanup(t *testing.T) {
	// A fake clock keeps the ingested samples within the GC window, so that
	// only the orphan cleanup removes metrics.
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	s := NewMemoryStoreWithClock(clk)
	ns, name := "default", "pol"

	// 1. Setup policy with 2 metrics
	pol := pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(name)}.Build(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{Name: new("m1"), Aggregation: podAggregation("Avg")}.Build(),
			pb.MetricDefinition_builder{Name: new("m2"), Aggregation: podAggregation("Avg")}.Build(),
		},
	}.Build()
	stored := mustUpdatePolicy(t, s, "default", pol)

	// 2. Ingest data for both
	reportReadyPods(t, s, ns, name, "p1")
	ingest(s, clk.Now().Unix(), ns, name, "p1", "m1", 10)
	ingest(s, clk.Now().Unix(), ns, name, "p1", "m2", 20)

	// 3. Update policy: remove m1
	pol.SetMetrics([]*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("m2"), Aggregation: podAggregation("Avg")}.Build()})
	pol.SetEtag(stored.GetEtag())
	mustUpdatePolicy(t, s, "default", pol)

	// 4. Calculate
	s.CalculateAll()

	// 5. Verify m1 is gone from series map
	dump := s.Dump().(map[policy.ID]*PolicyState)
	policySeries := dump[policy.ID{Cluster: "default", Namespace: "default", Name: "pol"}].Metrics.Series

	if _, exists := policySeries[metricID{name: "m1"}]; exists {
		t.Error("Orphaned metric m1 still exists in series map")
	}
	if _, exists := policySeries[metricID{name: "m2"}]; !exists {
		t.Error("Active metric m2 was incorrectly deleted")
	}
}

func TestRemoveRecommender(t *testing.T) {
	s := NewMemoryStore()
	ns, name := "default", "pol"
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(name)}.Build()

	// 1. Setup policy with 1 recommender
	pol := pb.Policy_builder{
		Id:          id,
		MinReplicas: new(int32(1)),
		MaxReplicas: new(int32(10)),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("r1"), Recommender: new("Linear"), Type: new("Linear"), Params: map[string]string{"target": "10"}}.Build(),
		},
	}.Build()
	stored := mustUpdatePolicy(t, s, "default", pol)

	// 2. Simulate R1 recommendation = 10
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("r1"),
		Recommendation: pb.Recommendation_builder{Replicas: new(int32(10))}.Build(),
	}.Build())

	s.CalculateAll()
	rec, _ := s.GetArbitratedRecommendation(id)
	if rec.GetRecommendation().GetReplicas() != 10 {
		t.Errorf("Initial: Want 10, Got %d", rec.GetRecommendation().GetReplicas())
	}

	// 3. Update Policy: Remove R1
	pol.SetScaling([]*pb.RecommenderDefinition{}) // Empty list
	pol.SetEtag(stored.GetEtag())
	mustUpdatePolicy(t, s, "default", pol)

	s.CalculateAll()
	rec, ok := s.GetArbitratedRecommendation(id)
	if !ok || rec.HasRecommendation() {
		t.Errorf("After removal: Want nil recommendation, Got %v (ok=%v)", rec.GetRecommendation(), ok)
	}

	// 4. Simulate Zombie R1 recommendation = 100
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("r1"),
		Recommendation: pb.Recommendation_builder{Replicas: new(int32(100))}.Build(),
	}.Build())

	s.CalculateAll()
	rec, ok = s.GetArbitratedRecommendation(id)
	if !ok || rec.HasRecommendation() {
		t.Errorf("After zombie recommendation: Want nil recommendation, Got %v (ok=%v)", rec.GetRecommendation(), ok)
	}

	// 5. Verify cleanup of internal RecommenderStatuses map
	dump := s.Dump().(map[policy.ID]*PolicyState)
	if _, exists := dump[policy.ID{Cluster: "default", Namespace: "default", Name: "pol"}].RecommenderStatuses["r1"]; exists {
		t.Error("Orphaned status for r1 still exists in RecommenderStatuses map")
	}
}

func TestPodScopedDecayingHistogram(t *testing.T) {
	start := time.Unix(1000, 0)
	clk := &clock.FakeClock{CurrentTime: start}
	s := NewMemoryStoreWithClock(clk)
	ns, pol := "default", "pod-hist-pol"

	// Policy with Pod-Scoped DecayingHistogram
	policy := pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name: new("cpu"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("DecayingDistribution(0.1,p95)"),
						Window: durationpb.New(24 * time.Hour),
					}.Build(),
				}.Build(),
			}.Build(),
		},
		Workload: pb.WorkloadRef_builder{Name: new("app")}.Build(),
	}.Build()
	s.UpdatePolicy("default", true, policy)

	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id:       pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(), pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	ingest(s, clk.Now().Unix(), ns, pol, "p1", "cpu", 0.5)
	ingest(s, clk.Now().Unix(), ns, pol, "p2", "cpu", 1.5)

	s.CalculateAll()
	cm := policyControlMetrics(s, pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build())

	if cm.GetValues()["cpu"] != 0 {
		t.Errorf("Pod scoped metric should not have a global value, got %f", cm.GetValues()["cpu"])
	}

	if cm.GetPodMetrics() == nil {
		t.Fatalf("PodMetrics is nil")
	}

	if p1Val := cm.GetPodMetrics()["p1"].GetValues()["cpu"]; p1Val < 0.5 {
		t.Errorf("Pod 1 scoped metric: Want >= 0.5, Got %f", p1Val)
	}

	if p2Val := cm.GetPodMetrics()["p2"].GetValues()["cpu"]; p2Val < 1.5 {
		t.Errorf("Pod 2 scoped metric: Want >= 1.5, Got %f", p2Val)
	}
}

func TestVerticalResourceArbitration(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	s := NewMemoryStoreWithClock(clk)

	pol := "vpa-pol"
	ns := "default"
	policy := pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("vpa-1"), Recommender: new("PerPodVertical"), Mode: new("Active")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("vpa-2"), Recommender: new("PerPodVertical"), Mode: new("Active")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("dry-1"), Recommender: new("PerPodVertical"), Mode: new("DryRun")}.Build(),
		},
		Workload: pb.WorkloadRef_builder{Name: new("app")}.Build(),
	}.Build()
	s.UpdatePolicy("default", true, policy)

	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id:       pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	// vpa-1 recommends 500m CPU for p1
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id:              pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		RecommenderName: new("vpa-1"),
		Recommendation: pb.Recommendation_builder{
			PodContainerResources: []*pb.PodContainerResource{
				pb.PodContainerResource_builder{PodName: new("p1"), ContainerResources: pb.ContainerResource_builder{ContainerName: new("main"), Requests: map[string]string{"cpu": "500m"}}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	// vpa-2 recommends 800m CPU for p1 (higher)
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id:              pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		RecommenderName: new("vpa-2"),
		Recommendation: pb.Recommendation_builder{
			PodContainerResources: []*pb.PodContainerResource{
				pb.PodContainerResource_builder{PodName: new("p1"), ContainerResources: pb.ContainerResource_builder{ContainerName: new("main"), Requests: map[string]string{"cpu": "800m"}}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	// dry-1 recommends 2000m CPU for p1 (DryRun, should be ignored for arbitration)
	s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id:              pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		RecommenderName: new("dry-1"),
		Recommendation: pb.Recommendation_builder{
			PodContainerResources: []*pb.PodContainerResource{
				pb.PodContainerResource_builder{PodName: new("p1"), ContainerResources: pb.ContainerResource_builder{ContainerName: new("main"), Requests: map[string]string{"cpu": "2000m"}}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	s.CalculateAll()

	resp, ok := s.GetArbitratedRecommendation(pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build())
	if !ok || !resp.HasRecommendation() {
		t.Fatalf("Expected recommendation, got nil")
	}

	rec := resp.GetRecommendation()
	if len(rec.GetPodContainerResources()) != 1 {
		t.Fatalf("Want 1 arbitrated pod resource, got %d", len(rec.GetPodContainerResources()))
	}

	gotPod := rec.GetPodContainerResources()[0]
	if gotPod.GetPodName() != "p1" || gotPod.GetContainerResources().GetContainerName() != "main" {
		t.Errorf("Unexpected pod/container: %s/%s", gotPod.GetPodName(), gotPod.GetContainerResources().GetContainerName())
	}

	if gotCpu := gotPod.GetContainerResources().GetRequests()["cpu"]; gotCpu != "800m" {
		t.Errorf("Arbitration want max 800m CPU (ignoring dry-run 2000m), got %s", gotCpu)
	}
}

func TestLabelledResourceArbitration(t *testing.T) {
	labelled := func(key, val, container string, reqs, lims map[string]string) *pb.LabelledContainerResource {
		return pb.LabelledContainerResource_builder{
			Label: pb.MetricLabel_builder{Key: new(key), Value: new(val)}.Build(),
			ContainerResources: pb.ContainerResource_builder{
				ContainerName: new(container),
				Requests:      reqs,
				Limits:        lims,
			}.Build(),
		}.Build()
	}

	t.Run("active_recommenders_merge_by_max", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
		s := NewMemoryStoreWithClock(clk)

		id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("cache-vpa")}.Build()
		policy := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("cpu-ppv"), Recommender: new("PerPodVertical"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("mem-ppv"), Recommender: new("PerPodVertical"), Mode: new("Active")}.Build(),
			},
			Workload: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
		}.Build()
		mustUpdatePolicy(t, s, "default", policy)

		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("cpu-ppv"),
			Recommendation: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					nil,
					pb.LabelledContainerResource_builder{
						ContainerResources: pb.ContainerResource_builder{
							ContainerName: new("redis"),
							Requests:      map[string]string{"cpu": "9000m"},
						}.Build(),
					}.Build(),
					labelled("", "cache-0", "redis", map[string]string{"cpu": "9000m"}, nil),
					labelled("xas.dev/pod", "cache-0", "redis", map[string]string{"cpu": "500m", "memory": "256Mi"}, map[string]string{"cpu": "1000m"}),
					labelled("xas.dev/pod", "cache-1", "redis", map[string]string{"cpu": "200m"}, nil),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatalf("UpdateRecommenderState(cpu-ppv) error = %v", err)
		}

		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("mem-ppv"),
			Recommendation: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelled("xas.dev/pod", "cache-0", "redis", map[string]string{"cpu": "300m", "memory": "512Mi"}, map[string]string{"cpu": "800m", "memory": "1Gi"}),
					labelled("xas.dev/pod", "cache-0", "sidecar", map[string]string{"memory": "64Mi"}, nil),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatalf("UpdateRecommenderState(mem-ppv) error = %v", err)
		}

		s.CalculateAll()

		resp, ok := s.GetArbitratedRecommendation(id)
		if !ok || !resp.HasRecommendation() {
			t.Fatalf("GetArbitratedRecommendation() = %v, %v; want recommendation", resp, ok)
		}

		want := []*pb.LabelledContainerResource{
			labelled("xas.dev/pod", "cache-0", "redis", map[string]string{"cpu": "500m", "memory": "512Mi"}, map[string]string{"cpu": "1000m", "memory": "1Gi"}),
			labelled("xas.dev/pod", "cache-1", "redis", map[string]string{"cpu": "200m"}, map[string]string{}),
			labelled("xas.dev/pod", "cache-0", "sidecar", map[string]string{"memory": "64Mi"}, map[string]string{}),
		}
		got := resp.GetRecommendation().GetLabelledContainerResources()
		if len(got) != len(want) {
			t.Fatalf("got %d labelled resources, want %d: %v", len(got), len(want), got)
		}
		for i := range want {
			if !proto.Equal(got[i], want[i]) {
				t.Errorf("labelled resource[%d] = %v, want %v", i, got[i], want[i])
			}
		}
	})

	t.Run("dryrun_excluded_from_arbitration_kept_in_status", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
		s := NewMemoryStoreWithClock(clk)

		id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("default"), Name: new("cache-vpa")}.Build()
		policy := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("cpu-ppv"), Recommender: new("PerPodVertical"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("burst-ppv"), Recommender: new("PerPodVertical"), Mode: new("DryRun")}.Build(),
			},
			Workload: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
		}.Build()
		mustUpdatePolicy(t, s, "default", policy)

		activeLCR := labelled("xas.dev/pod", "cache-0", "redis", map[string]string{"cpu": "300m"}, nil)
		dryRunLCR := labelled("xas.dev/pod", "cache-0", "redis", map[string]string{"cpu": "900m"}, nil)

		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("cpu-ppv"),
			Recommendation:  pb.Recommendation_builder{LabelledContainerResources: []*pb.LabelledContainerResource{activeLCR}}.Build(),
		}.Build()); err != nil {
			t.Fatalf("UpdateRecommenderState(cpu-ppv) error = %v", err)
		}
		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("burst-ppv"),
			Recommendation:  pb.Recommendation_builder{LabelledContainerResources: []*pb.LabelledContainerResource{dryRunLCR}}.Build(),
		}.Build()); err != nil {
			t.Fatalf("UpdateRecommenderState(burst-ppv) error = %v", err)
		}

		s.CalculateAll()

		resp, ok := s.GetArbitratedRecommendation(id)
		if !ok || !resp.HasRecommendation() {
			t.Fatalf("GetArbitratedRecommendation() = %v, %v; want recommendation", resp, ok)
		}

		got := resp.GetRecommendation().GetLabelledContainerResources()
		if len(got) != 1 || !proto.Equal(got[0], activeLCR) {
			t.Fatalf("arbitrated labelled resources = %v, want [%v]", got, activeLCR)
		}

		var burstStatus *pb.RecommenderStatus
		for _, st := range resp.GetExplanation() {
			if st.GetName() == "burst-ppv" {
				burstStatus = st
				break
			}
		}
		if burstStatus == nil {
			t.Fatalf("burst-ppv missing from Explanation: %v", resp.GetExplanation())
		}
		if burstStatus.GetMode() != "DryRun" {
			t.Errorf("burst-ppv mode = %q, want DryRun", burstStatus.GetMode())
		}
		gotBurst := burstStatus.GetLabelledContainerResources()
		if len(gotBurst) != 1 || !proto.Equal(gotBurst[0], dryRunLCR) {
			t.Errorf("burst-ppv status labelled resources = %v, want [%v]", gotBurst, dryRunLCR)
		}
	})
}

// ingestOwned ingests a sample of a metric owned by a recommender.
func ingestOwned(s *MemoryStore, ts int64, ns, pol, pod, owner, metric string, val float64) {
	s.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("default"),
		Timestamp:   timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new(ns), Name: new(pol),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{
				PodName: new(pod),
				Samples: []*pb.MetricSample{pb.MetricSample_builder{
					Name:      new(metric),
					Owner:     new(owner),
					Gauge:     new(val),
					Timestamp: timestamppb.New(time.Unix(ts, 0)),
				}.Build()},
			}.Build()},
		}.Build()},
	}.Build())
}

// TestRecommenderOwnedMetrics checks that metrics owned by a recommender are
// aggregated like policy-wide ones, but reported apart, keyed by their owner.
// A metric is identified by the <name, owner> pair, so the same name can
// be used by several owners without them colliding.
func TestRecommenderOwnedMetrics(t *testing.T) {
	s := NewMemoryStore()
	ns, name := "default", "pol"
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(name)}.Build()

	pol := pb.Policy_builder{
		Id: id,
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{Name: new("cpu"), Aggregation: podAggregation("Avg")}.Build(),
		},
		// "other" owns no metric.
		Scaling: []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("vpa")}.Build(), pb.RecommenderDefinition_builder{Name: new("hpa")}.Build(), pb.RecommenderDefinition_builder{Name: new("other")}.Build()},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Owner: new("vpa"), Aggregation: podAggregation("Max")}.Build(),
				pb.MetricDefinition_builder{Name: new("memory"), Owner: new("vpa"), Aggregation: podAggregation("Avg")}.Build(),
			}}.Build(),
			"hpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Owner: new("hpa"), Aggregation: podAggregation("Avg")}.Build(),
			}}.Build(),
		},
	}.Build()
	s.UpdatePolicy("default", true, pol)
	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id:       id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(), pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	now := time.Now().Unix()
	ingest(s, now, ns, name, "p1", "cpu", 1)
	ingest(s, now, ns, name, "p2", "cpu", 3)
	ingestOwned(s, now, ns, name, "p1", "vpa", "cpu", 10)
	ingestOwned(s, now, ns, name, "p2", "vpa", "cpu", 30)
	ingestOwned(s, now, ns, name, "p1", "vpa", "memory", 100)
	ingestOwned(s, now, ns, name, "p1", "hpa", "cpu", 7)

	s.CalculateAll()

	res, ok := s.GetControlMetrics(id)
	if !ok {
		t.Fatal("GetControlMetrics() not found")
	}
	// The workload state is reported once, for all the owners.
	if res.GetReadyReplicas() != 2 {
		t.Errorf("GetControlMetrics() ready replicas = %d, want 2", res.GetReadyReplicas())
	}
	// Policy-wide metrics are unaffected by the owned ones: Avg(1, 3).
	if diff := cmp.Diff(map[string]float64{"cpu": 2}, res.GetControlMetrics().GetValues()); diff != "" {
		t.Errorf("GetControlMetrics() policy-wide values mismatch (-want +got):\n%s", diff)
	}

	// Each owner gets its metrics, aggregated its own way. A recommender
	// owning no metric has no entry.
	wantOwned := map[string]map[string]float64{
		// Max(10, 30), plus its own metric.
		"vpa": {"cpu": 30, "memory": 100},
		"hpa": {"cpu": 7},
	}
	rcm := res.GetRecommenderControlMetrics()
	gotOwned := make(map[string]map[string]float64, len(rcm))
	for owner, ocm := range rcm {
		gotOwned[owner] = ocm.GetValues()
	}
	if diff := cmp.Diff(wantOwned, gotOwned); diff != "" {
		t.Errorf("GetControlMetrics() owned values mismatch (-want +got):\n%s", diff)
	}
}

// TestRecommenderOwnedMetricsCleanup checks that the series of a metric are
// dropped once its owner stops declaring it.
func TestRecommenderOwnedMetricsCleanup(t *testing.T) {
	s := NewMemoryStore()
	ns, name := "default", "pol"
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(name)}.Build()

	pol := pb.Policy_builder{
		Id: id,
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{Name: new("cpu"), Aggregation: podAggregation("Avg")}.Build(),
		},
		Scaling: []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("vpa")}.Build()},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Owner: new("vpa"), Aggregation: podAggregation("Avg")}.Build(),
			}}.Build(),
		},
	}.Build()
	stored := mustUpdatePolicy(t, s, "default", pol)

	now := time.Now().Unix()
	reportReadyPods(t, s, ns, name, "p1")
	ingest(s, now, ns, name, "p1", "cpu", 1)
	ingestOwned(s, now, ns, name, "p1", "vpa", "cpu", 10)

	dump := s.Dump().(map[policy.ID]*PolicyState)
	if _, ok := dump[policy.ID{Cluster: "default", Namespace: "default", Name: "pol"}].Metrics.Series[metricID{name: "cpu", owner: "vpa"}]; !ok {
		t.Fatal("Owned metric series was not tracked under its metric key")
	}

	// The recommender no longer owns any metric.
	pol.SetRecommenderMetrics(nil)
	pol.SetEtag(stored.GetEtag())
	mustUpdatePolicy(t, s, "default", pol)
	s.CalculateAll()

	series := s.Dump().(map[policy.ID]*PolicyState)[policy.ID{Cluster: "default", Namespace: "default", Name: "pol"}].Metrics.Series
	if _, ok := series[metricID{name: "cpu", owner: "vpa"}]; ok {
		t.Error("Orphaned owned metric still exists in series map")
	}
	if _, ok := series[metricID{name: "cpu"}]; !ok {
		t.Error("Policy-wide metric was incorrectly deleted")
	}
}

// mustUpdatePolicy writes p to the store and fails the test on error. It
// returns the stored policy, which carries the new ETag.
// reportReadyPods reports the named pods of a policy as ready, so that their
// samples are ingested.
func reportReadyPods(t *testing.T, s *MemoryStore, ns, pol string, pods ...string) {
	t.Helper()
	states := make([]*pb.PodState, 0, len(pods))
	for _, name := range pods {
		states = append(states, pb.PodState_builder{Name: new(name), IsReady: new(true)}.Build())
	}
	if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id:       pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(pol)}.Build(),
		Workload: pb.Workload_builder{Pods: states}.Build(),
	}.Build()); err != nil {
		t.Fatalf("UpdateWorkload() = %v", err)
	}
}

func mustUpdatePolicy(t *testing.T, s *MemoryStore, clusterName string, p *pb.Policy) *pb.Policy {
	t.Helper()
	stored, err := s.UpdatePolicy(clusterName, true, p)
	if err != nil {
		t.Fatalf("UpdatePolicy(%s) error = %v", p.GetId().GetName(), err)
	}
	return stored
}

func TestCreatePolicy(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("pol")}.Build()
	newPolicy := func(maxReplicas int32, etag string) *pb.Policy {
		return pb.Policy_builder{Id: id, MinReplicas: new(int32(1)), MaxReplicas: new(maxReplicas), Etag: new(etag)}.Build()
	}

	tests := []struct {
		name     string
		existing bool
		etag     string
		wantErr  error
	}{
		{
			name: "new policy, empty etag: created",
		},
		{
			name:    "new policy, etag given: rejected",
			etag:    "some-etag",
			wantErr: ErrUnknownEtag,
		},
		{
			name:     "existing policy: rejected",
			existing: true,
			wantErr:  ErrPolicyAlreadyExists,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewMemoryStore()
			var before *pb.Policy
			if tt.existing {
				var err error
				before, err = s.CreatePolicy("default", newPolicy(10, ""))
				if err != nil {
					t.Fatalf("setup CreatePolicy() error = %v", err)
				}
			}

			got, err := s.CreatePolicy("default", newPolicy(20, tt.etag))
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("CreatePolicy() error = %v, want %v", err, tt.wantErr)
				}
				if got != nil {
					t.Errorf("CreatePolicy() returned %v on error, want nil", got)
				}
				after := s.GetPolicy(id)
				if (after != nil) != tt.existing || !proto.Equal(after, before) {
					t.Errorf("store changed on rejection: got %v, want %v", after, before)
				}
				return
			}

			if err != nil {
				t.Fatalf("CreatePolicy() error = %v", err)
			}
			if got.GetMaxReplicas() != 20 {
				t.Errorf("stored MaxReplicas = %d, want 20", got.GetMaxReplicas())
			}
			if got.GetEtag() == "" {
				t.Error("CreatePolicy() returned an empty ETag")
			}
		})
	}
}

func TestUpdatePolicyEtag(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("pol")}.Build()
	newPolicy := func(maxReplicas int32, etag string) *pb.Policy {
		return pb.Policy_builder{Id: id, MinReplicas: new(int32(1)), MaxReplicas: new(maxReplicas), Etag: new(etag)}.Build()
	}

	tests := []struct {
		name         string
		existing     bool // create the policy first
		allowMissing bool
		// etag returns the ETag to send, given the stored one ("" if none).
		etag    func(stored string) string
		wantErr error
	}{
		{
			name:         "new policy, allowMissing=false: rejected",
			allowMissing: false,
			etag:         func(string) string { return "" },
			wantErr:      ErrUnknownPolicy,
		},
		{
			name:         "new policy, allowMissing=true, empty etag: created",
			allowMissing: true,
			etag:         func(string) string { return "" },
		},
		{
			name:         "new policy, allowMissing=true, etag given: rejected",
			allowMissing: true,
			etag:         func(string) string { return "some-etag" },
			wantErr:      ErrUnknownEtag,
		},
		{
			name:     "existing policy, empty etag: overwritten",
			existing: true,
			etag:     func(string) string { return "" },
		},
		{
			name:     "existing policy, matching etag: updated",
			existing: true,
			etag:     func(stored string) string { return stored },
		},
		{
			name:     "existing policy, stale etag: rejected",
			existing: true,
			etag:     func(stored string) string { return stored + "-stale" },
			wantErr:  ErrStaleEtag,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewMemoryStore()
			var before *pb.Policy
			if tt.existing {
				before = mustUpdatePolicy(t, s, "default", newPolicy(10, ""))
			}

			got, err := s.UpdatePolicy("default", tt.allowMissing, newPolicy(20, tt.etag(before.GetEtag())))

			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("UpdatePolicy() error = %v, want %v", err, tt.wantErr)
				}
				if got != nil {
					t.Errorf("UpdatePolicy() returned %v on error, want nil", got)
				}
				// A rejected write must leave the store as it was.
				after := s.GetPolicy(id)
				if (after != nil) != tt.existing || !proto.Equal(after, before) {
					t.Errorf("store changed on rejection: got %v, want %v", after, before)
				}
				return
			}

			if err != nil {
				t.Fatalf("UpdatePolicy() error = %v", err)
			}
			if got.GetMaxReplicas() != 20 {
				t.Errorf("stored MaxReplicas = %d, want 20", got.GetMaxReplicas())
			}
			if got.GetEtag() == "" {
				t.Error("UpdatePolicy() returned an empty ETag")
			}
			if got.GetEtag() == before.GetEtag() {
				t.Errorf("ETag did not change after a content change: %q", got.GetEtag())
			}
		})
	}
}

func TestUpdatePolicyDoesNotAliasCaller(t *testing.T) {
	s := NewMemoryStore()
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("pol")}.Build()
	p := pb.Policy_builder{Id: id, MaxReplicas: new(int32(10))}.Build()

	mustUpdatePolicy(t, s, "default", p)

	if p.GetEtag() != "" {
		t.Errorf("UpdatePolicy() set the ETag on the caller's policy: %q", p.GetEtag())
	}
	// Changing the caller's object afterwards must not change the store.
	p.SetMaxReplicas(99)
	stored := s.GetPolicy(id)
	if stored.GetMaxReplicas() != 10 {
		t.Errorf("stored MaxReplicas = %d after caller mutation, want 10", stored.GetMaxReplicas())
	}
}

func TestListPoliciesReturnsEtag(t *testing.T) {
	s := NewMemoryStore()
	stored := mustUpdatePolicy(t, s, "default", pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("pol")}.Build(),
	}.Build())

	list := s.ListPolicies("default")
	if len(list) != 1 {
		t.Fatalf("ListPolicies() returned %d policies, want 1", len(list))
	}
	if got := list[0].GetEtag(); got == "" || got != stored.GetEtag() {
		t.Errorf("ListPolicies() ETag = %q, want %q", got, stored.GetEtag())
	}
}

func TestUpdatePolicyConcurrentSameEtag(t *testing.T) {
	s := NewMemoryStore()
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("pol")}.Build()
	initial := mustUpdatePolicy(t, s, "default", pb.Policy_builder{Id: id, MaxReplicas: new(int32(1))}.Build())

	// All writers read the same version, then race to write different content.
	const writers = 20
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		go func(i int) {
			_, err := s.UpdatePolicy("default", false, pb.Policy_builder{
				Id:          id,
				MaxReplicas: new(int32(100 + i)),
				Etag:        new(initial.GetEtag()),
			}.Build())
			errs <- err
		}(i)
	}

	wins := 0
	for i := 0; i < writers; i++ {
		err := <-errs
		switch {
		case err == nil:
			wins++
		case !errors.Is(err, ErrStaleEtag):
			t.Errorf("unexpected error: %v", err)
		}
	}
	if wins != 1 {
		t.Errorf("%d writers succeeded with the same ETag, want exactly 1", wins)
	}
}

// TestGetWorkload checks that the reported pods are returned sorted by name,
// as copies the caller can't use to change the store.
func TestGetWorkload(t *testing.T) {
	s := NewMemoryStore()
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	if _, ok := s.GetWorkload(id); ok {
		t.Fatal("GetWorkload(unknown policy) found, want not found")
	}
	if _, err := s.UpdatePolicy("default", true, pb.Policy_builder{Id: id}.Build()); err != nil {
		t.Fatalf("UpdatePolicy() error = %v", err)
	}
	if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{Id: id, Workload: pb.Workload_builder{Pods: []*pb.PodState{
		pb.PodState_builder{Name: new("b"), Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "200m"}}.Build()}}.Build(),
		pb.PodState_builder{Name: new("a"), Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m"}}.Build()}}.Build(),
	}}.Build()}.Build()); err != nil {
		t.Fatalf("UpdateWorkload() error = %v", err)
	}

	got, ok := s.GetWorkload(id)
	if !ok {
		t.Fatal("GetWorkload() not found")
	}
	var names []string
	for _, p := range got.GetPods() {
		names = append(names, p.GetName())
	}
	if diff := cmp.Diff([]string{"a", "b"}, names); diff != "" {
		t.Errorf("GetWorkload() pods mismatch (-want +got):\n%s", diff)
	}

	got.GetPods()[0].GetContainers()[0].GetRequests()["cpu"] = "1"
	again, _ := s.GetWorkload(id)
	if v := again.GetPods()[0].GetContainers()[0].GetRequests()["cpu"]; v != "100m" {
		t.Errorf("stored request changed through a returned workload: got %q, want 100m", v)
	}
}

// TestRemovedRecommenderOwnedMetricsGC checks that the metrics owned by a
// recommender removed from the policy are dropped, with their series, while
// those of the remaining recommenders are kept.
func TestRemovedRecommenderOwnedMetricsGC(t *testing.T) {
	s := NewMemoryStore()
	ns, name := "default", "pol"
	key := policy.ID{Cluster: "default", Namespace: ns, Name: name}
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(name)}.Build()
	owned := func(owner string) *pb.MetricDefinitionList {
		return pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{Name: new("cpu"), Owner: new(owner), Aggregation: podAggregation("Avg")}.Build(),
		}}.Build()
	}

	pol := pb.Policy_builder{
		Id: id,
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("vpa")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("other")}.Build(),
		},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"vpa":   owned("vpa"),
			"other": owned("other"),
		},
	}.Build()
	stored := mustUpdatePolicy(t, s, "default", pol)
	if got := slices.Sorted(maps.Keys(stored.GetRecommenderMetrics())); !slices.Equal(got, []string{"other", "vpa"}) {
		t.Fatalf("recommender_metrics = %v, want [other vpa]", got)
	}

	now := time.Now().Unix()
	reportReadyPods(t, s, ns, name, "p1")
	ingestOwned(s, now, ns, name, "p1", "vpa", "cpu", 10)
	ingestOwned(s, now, ns, name, "p1", "other", "cpu", 1)

	// The controller removes vpa, but still sends the entry it copied from
	// the server.
	pol = proto.Clone(stored).(*pb.Policy)
	pol.SetScaling([]*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("other")}.Build()})
	stored = mustUpdatePolicy(t, s, "default", pol)

	if got := slices.Sorted(maps.Keys(stored.GetRecommenderMetrics())); !slices.Equal(got, []string{"other"}) {
		t.Errorf("recommender_metrics after removing vpa = %v, want [other]", got)
	}
	series := s.Dump().(map[policy.ID]*PolicyState)[key].Metrics.Series
	if _, ok := series[metricID{name: "cpu", owner: "vpa"}]; ok {
		t.Error("series of the removed recommender's metric still exists")
	}
	if _, ok := series[metricID{name: "cpu", owner: "other"}]; !ok {
		t.Error("series of the remaining recommender's metric was deleted")
	}

	// The returned ETag matches the stored, cleaned-up policy.
	want, err := policy.CreateEtag(stored)
	if err != nil {
		t.Fatalf("CreateEtag() error = %v", err)
	}
	if stored.GetEtag() != want {
		t.Errorf("returned etag = %q, want the etag of the stored policy %q", stored.GetEtag(), want)
	}
	got := s.GetPolicy(id)
	if got.GetEtag() != stored.GetEtag() {
		t.Errorf("stored etag = %q, want the returned one %q", got.GetEtag(), stored.GetEtag())
	}
	// A follow-up update with the returned ETag succeeds.
	next := proto.Clone(stored).(*pb.Policy)
	next.SetMaxReplicas(7)
	if _, err := s.UpdatePolicy("default", false, next); err != nil {
		t.Errorf("UpdatePolicy() with the returned etag error = %v", err)
	}
}

// TestOwnedMetricStatuses checks that owned metrics are reported in the
// metric statuses as <recommender>/<metric>, after the policy-wide ones.
func TestOwnedMetricStatuses(t *testing.T) {
	s := NewMemoryStore()
	ns, name := "default", "pol"
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new(ns), Name: new(name)}.Build()
	pol := pb.Policy_builder{
		Id:      id,
		Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("cpu"), Aggregation: podAggregation("Avg")}.Build()},
		Scaling: []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("vpa")}.Build()},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu-target"), Owner: new("vpa"), Aggregation: podAggregation("Max")}.Build(),
				pb.MetricDefinition_builder{Name: new("memory-target"), Owner: new("vpa"), Aggregation: podAggregation("Max")}.Build(),
			}}.Build(),
		},
	}.Build()
	mustUpdatePolicy(t, s, "default", pol)
	s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id:       id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	now := time.Now().Unix()
	ingest(s, now, ns, name, "p1", "cpu", 2)
	ingestOwned(s, now, ns, name, "p1", "vpa", "cpu-target", 20)
	s.CalculateAll()

	resp, ok := s.GetArbitratedRecommendation(id)
	if !ok {
		t.Fatal("GetArbitratedRecommendation() not found")
	}
	type st struct {
		Name  string
		Value float64
		Error string
	}
	var got []st
	for _, ms := range resp.GetMetricStatuses() {
		got = append(got, st{ms.GetName(), ms.GetValue(), ms.GetError()})
	}
	want := []st{
		{Name: "cpu", Value: 2},
		{Name: "vpa/cpu-target", Value: 20},
		{Name: "vpa/memory-target", Error: "No data available"},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("MetricStatuses mismatch (-want +got):\n%s", diff)
	}
}

func TestArbitrateWorkloadOnlyWithLabelledAndPodRecommenders(t *testing.T) {
	t.Run("daemonset_plus_vpa_merges_workload_only_into_every_label_slice_without_contaminating_from_fallback", func(t *testing.T) {
		s := NewMemoryStore()
		id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("multi")}.Build()
		pol := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("ds_mem"), Type: new("DaemonSet"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("vpa_cpu"), Type: new("VPA"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("vpa_dry"), Type: new("VPA"), Mode: new("DryRun")}.Build(),
			},
		}.Build()
		mustUpdatePolicy(t, s, "default", pol)

		// DaemonSet emits per-node memory plus a max fallback (512Mi) in WorkloadResources.
		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("ds_mem"),
			Recommendation: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{ContainerName: new("agent"), Requests: map[string]string{"memory": "512Mi"}}.Build(),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					pb.LabelledContainerResource_builder{
						Label:              pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-a")}.Build(),
						ContainerResources: pb.ContainerResource_builder{ContainerName: new("agent"), Requests: map[string]string{"memory": "128Mi"}}.Build(),
					}.Build(),
					pb.LabelledContainerResource_builder{
						Label:              pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-b")}.Build(),
						ContainerResources: pb.ContainerResource_builder{ContainerName: new("agent"), Requests: map[string]string{"memory": "512Mi"}}.Build(),
					}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatalf("UpdateRecommenderState(ds_mem) error = %v", err)
		}

		// VPA emits workload-wide CPU (+ limit) and a memory floor (256Mi) on agent, plus sidecar CPU.
		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("vpa_cpu"),
			Recommendation: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{
						ContainerName: new("agent"),
						Requests:      map[string]string{"cpu": "1500m", "memory": "256Mi"},
						Limits:        map[string]string{"cpu": "3"},
					}.Build(),
					pb.ContainerResource_builder{
						ContainerName: new("sidecar"),
						Requests:      map[string]string{"cpu": "200m"},
					}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatalf("UpdateRecommenderState(vpa_cpu) error = %v", err)
		}

		// DryRun VPA must be ignored.
		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("vpa_dry"),
			Recommendation: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{
						ContainerName: new("agent"),
						Requests:      map[string]string{"cpu": "99", "memory": "99Gi"},
					}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatalf("UpdateRecommenderState(vpa_dry) error = %v", err)
		}

		arb, ok := s.GetArbitratedRecommendation(id)
		if !ok {
			t.Fatal("GetArbitratedRecommendation() = false, want true")
		}
		rec := arb.GetRecommendation()

		// Workload fallback keeps max across ds_mem fallback (512Mi) and vpa_cpu (1500m/3, sidecar 200m).
		wantWorkload := []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new("agent"),
				Requests:      map[string]string{"cpu": "1500m", "memory": "512Mi"},
				Limits:        map[string]string{"cpu": "3"},
			}.Build(),
			pb.ContainerResource_builder{
				ContainerName: new("sidecar"),
				Requests:      map[string]string{"cpu": "200m"},
			}.Build(),
		}
		if diff := cmp.Diff(wantWorkload, rec.GetWorkloadResources(), protocmp.Transform()); diff != "" {
			t.Errorf("WorkloadResources mismatch (-want +got):\n%s", diff)
		}

		// Labeled slices merge vpa_cpu (max(128Mi,256Mi)=256Mi on node-a, max(512Mi,256Mi)=512Mi on node-b)
		// plus sidecar, without pulling ds_mem's 512Mi fallback into node-a.
		wantLabelled := []*pb.LabelledContainerResource{
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-a")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("agent"),
					Requests:      map[string]string{"cpu": "1500m", "memory": "256Mi"},
					Limits:        map[string]string{"cpu": "3"},
				}.Build(),
			}.Build(),
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-b")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("agent"),
					Requests:      map[string]string{"cpu": "1500m", "memory": "512Mi"},
					Limits:        map[string]string{"cpu": "3"},
				}.Build(),
			}.Build(),
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-a")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("sidecar"),
					Requests:      map[string]string{"cpu": "200m"},
				}.Build(),
			}.Build(),
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-b")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("sidecar"),
					Requests:      map[string]string{"cpu": "200m"},
				}.Build(),
			}.Build(),
		}
		if diff := cmp.Diff(wantLabelled, rec.GetLabelledContainerResources(), protocmp.Transform()); diff != "" {
			t.Errorf("LabelledContainerResources mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("pod_level_daemonset_plus_container_vpa_keeps_both_targets_per_slice", func(t *testing.T) {
		s := NewMemoryStore()
		id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("pod-plus-ctr")}.Build()
		pol := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("ds_pod"), Type: new("DaemonSet"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("vpa_ctr"), Type: new("VPA"), Mode: new("Active")}.Build(),
			},
		}.Build()
		mustUpdatePolicy(t, s, "default", pol)

		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("ds_pod"),
			Recommendation: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					pb.LabelledContainerResource_builder{
						Label:              pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-a")}.Build(),
						ContainerResources: pb.ContainerResource_builder{ContainerName: new(""), Requests: map[string]string{"memory": "256Mi"}}.Build(),
					}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("vpa_ctr"),
			Recommendation: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{ContainerName: new("agent"), Requests: map[string]string{"cpu": "500m"}}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}

		arb, ok := s.GetArbitratedRecommendation(id)
		if !ok {
			t.Fatal("GetArbitratedRecommendation() = false")
		}
		want := []*pb.LabelledContainerResource{
			pb.LabelledContainerResource_builder{
				Label:              pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-a")}.Build(),
				ContainerResources: pb.ContainerResource_builder{ContainerName: new(""), Requests: map[string]string{"memory": "256Mi"}}.Build(),
			}.Build(),
			pb.LabelledContainerResource_builder{
				Label:              pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node-a")}.Build(),
				ContainerResources: pb.ContainerResource_builder{ContainerName: new("agent"), Requests: map[string]string{"cpu": "500m"}}.Build(),
			}.Build(),
		}
		if diff := cmp.Diff(want, arb.GetRecommendation().GetLabelledContainerResources(), protocmp.Transform()); diff != "" {
			t.Errorf("LabelledContainerResources mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("pod_resources_plus_workload_only_vpa_merges_into_every_pod", func(t *testing.T) {
		s := NewMemoryStore()
		id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("pod-vpa")}.Build()
		pol := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("per_pod"), Type: new("Custom"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA"), Mode: new("Active")}.Build(),
			},
		}.Build()
		mustUpdatePolicy(t, s, "default", pol)

		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("per_pod"),
			Recommendation: pb.Recommendation_builder{
				PodContainerResources: []*pb.PodContainerResource{
					pb.PodContainerResource_builder{
						PodName:            new("web-0"),
						ContainerResources: pb.ContainerResource_builder{ContainerName: new("app"), Requests: map[string]string{"memory": "128Mi"}}.Build(),
					}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
			Id:              id,
			RecommenderName: new("vpa"),
			Recommendation: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{ContainerName: new("app"), Requests: map[string]string{"cpu": "400m"}}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}

		arb, ok := s.GetArbitratedRecommendation(id)
		if !ok {
			t.Fatal("GetArbitratedRecommendation() = false")
		}
		want := []*pb.PodContainerResource{
			pb.PodContainerResource_builder{
				PodName:            new("web-0"),
				ContainerResources: pb.ContainerResource_builder{ContainerName: new("app"), Requests: map[string]string{"cpu": "400m", "memory": "128Mi"}}.Build(),
			}.Build(),
		}
		if diff := cmp.Diff(want, arb.GetRecommendation().GetPodContainerResources(), protocmp.Transform()); diff != "" {
			t.Errorf("PodContainerResources mismatch (-want +got):\n%s", diff)
		}
	})
}
