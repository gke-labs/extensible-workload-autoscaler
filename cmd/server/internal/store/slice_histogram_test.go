package store

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

func newDecayingTemporalPolicy(metricName, op string, halfLife time.Duration, dropLabels ...string) *pb.Policy {
	var lf *pb.LabelFiltering
	if len(dropLabels) > 0 {
		lf = pb.LabelFiltering_builder{Drop: dropLabels}.Build()
	}
	return pb.Policy_builder{
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:        new(metricName),
				Label:       lf,
				Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new(op),
						Window: durationpb.New(halfLife),
					}.Build(),
				}.Build(),
			}.Build(),
		},
	}.Build()
}

func gaugeSample(name string, val float64, ts time.Time, extraLabels map[string]string) *pb.MetricSample {
	return pb.MetricSample_builder{
		Name:      new(name),
		Gauge:     new(val),
		Timestamp: timestamppb.New(ts),
		Labels:    extraLabels,
	}.Build()
}

func labelledValue(t *testing.T, cm *pb.ControlMetrics, metricName string, wantLabels map[string]string) float64 {
	t.Helper()
	for _, lm := range cm.GetLabelledMetrics() {
		if lm.GetName() != metricName {
			continue
		}
		if len(lm.GetLabels()) != len(wantLabels) {
			continue
		}
		match := true
		for _, l := range lm.GetLabels() {
			if wantLabels[l.GetKey()] != l.GetValue() {
				match = false
				break
			}
		}
		if match {
			return lm.GetValue()
		}
	}
	t.Fatalf("metric %q with labels %v not found in %v", metricName, wantLabels, cm.GetLabelledMetrics())
	return 0
}

func TestDecayingDistributionRetainsWeightAfterOneHalfLife(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	policy := newDecayingTemporalPolicy("cpu", "DecayingDistribution(0.05,p90)", 24*time.Hour)
	workload := map[string]*pb.PodState{
		"cache-0": pb.PodState_builder{Name: new("cache-0"), Phase: new("Running")}.Build(),
	}
	ms := NewMetricStore()

	// Report 0.9 cores from 48h to 24h ago (hourly), then 0.2 cores for the last 24h.
	for h := 48; h > 24; h-- {
		ts := now.Add(-time.Duration(h) * time.Hour)
		batch := pb.MetricBatch_builder{
			PodName:       new("cache-0"),
			ContainerName: new("redis"),
			Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.9, ts, nil)},
		}.Build()
		if err := ms.IngestMetrics(policy, workload, []*pb.MetricBatch{batch}, now); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}
	}
	for h := 24; h >= 0; h-- {
		ts := now.Add(-time.Duration(h) * time.Hour)
		batch := pb.MetricBatch_builder{
			PodName:       new("cache-0"),
			ContainerName: new("redis"),
			Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.2, ts, nil)},
		}.Build()
		if err := ms.IngestMetrics(policy, workload, []*pb.MetricBatch{batch}, now); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}
	}

	cm := ms.calculate(policy.GetMetrics(), workload, now)
	got := labelledValue(t, cm, "cpu", map[string]string{
		label.Pod:       "cache-0",
		label.Container: "redis",
	})
	if got <= 0.8 {
		t.Errorf("p90 after 1 half-life = %v, want > 0.8", got)
	}
}

func TestDecayingDistributionDecaysAfterFourHalfLives(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	policy := newDecayingTemporalPolicy("cpu", "DecayingDistribution(0.05,p90)", 24*time.Hour)
	workload := map[string]*pb.PodState{
		"cache-0": pb.PodState_builder{Name: new("cache-0"), Phase: new("Running")}.Build(),
	}
	ms := NewMetricStore()

	// Report 0.9 cores from 120h to 96h ago (hourly), then 0.2 cores for the last 96h.
	for h := 120; h > 96; h-- {
		ts := now.Add(-time.Duration(h) * time.Hour)
		batch := pb.MetricBatch_builder{
			PodName:       new("cache-0"),
			ContainerName: new("redis"),
			Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.9, ts, nil)},
		}.Build()
		if err := ms.IngestMetrics(policy, workload, []*pb.MetricBatch{batch}, now); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}
	}
	for h := 96; h >= 0; h-- {
		ts := now.Add(-time.Duration(h) * time.Hour)
		batch := pb.MetricBatch_builder{
			PodName:       new("cache-0"),
			ContainerName: new("redis"),
			Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.2, ts, nil)},
		}.Build()
		if err := ms.IngestMetrics(policy, workload, []*pb.MetricBatch{batch}, now); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}
	}

	cm := ms.calculate(policy.GetMetrics(), workload, now)
	got := labelledValue(t, cm, "cpu", map[string]string{
		label.Pod:       "cache-0",
		label.Container: "redis",
	})
	if got >= 0.4 {
		t.Errorf("p90 after 4 half-lives = %v, want < 0.4", got)
	}
}

func TestDecayingDistributionDaemonSetSurvivesEviction(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	policy := newDecayingTemporalPolicy("cpu", "DecayingDistribution(0.05,p90)", 24*time.Hour, label.Pod)
	nodeLabels := map[string]string{label.Hostname: "worker-east"}
	ms := NewMetricStore()

	workloadBefore := map[string]*pb.PodState{
		"log-agent-7k2p9": pb.PodState_builder{Name: new("log-agent-7k2p9"), NodeName: new("worker-east"), Phase: new("Running")}.Build(),
	}
	// Original pod reports 0.8 cores for 1 hour (60 samples, 1 minute apart).
	for m := 62; m > 2; m-- {
		ts := now.Add(-time.Duration(m) * time.Minute)
		batch := pb.MetricBatch_builder{
			PodName:       new("log-agent-7k2p9"),
			ContainerName: new("fluentbit"),
			Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.8, ts, nodeLabels)},
		}.Build()
		if err := ms.IngestMetrics(policy, workloadBefore, []*pb.MetricBatch{batch}, ts); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}
	}

	// Replacement pod starts 2m after eviction and reports 0.15 cores for 1m.
	workloadAfter := map[string]*pb.PodState{
		"log-agent-4p8r2": pb.PodState_builder{Name: new("log-agent-4p8r2"), NodeName: new("worker-east"), Phase: new("Running")}.Build(),
	}
	batch := pb.MetricBatch_builder{
		PodName:       new("log-agent-4p8r2"),
		ContainerName: new("fluentbit"),
		Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.15, now, nodeLabels)},
	}.Build()
	if err := ms.IngestMetrics(policy, workloadAfter, []*pb.MetricBatch{batch}, now); err != nil {
		t.Fatalf("IngestMetrics() error = %v", err)
	}

	cm := ms.calculate(policy.GetMetrics(), workloadAfter, now)
	got := labelledValue(t, cm, "cpu", map[string]string{
		label.Hostname:  "worker-east",
		label.Container: "fluentbit",
	})
	if got < 0.8 {
		t.Errorf("DaemonSet p90 after pod replacement = %v, want >= 0.8", got)
	}
}

func TestDecayingDistributionStatefulSetSurvivesNodeMove(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	policy := newDecayingTemporalPolicy("cpu", "DecayingDistribution(0.05,p90)", 24*time.Hour)
	ms := NewMetricStore()

	// cache-0 runs on node-a for 1 hour at 0.8 cores.
	workloadA := map[string]*pb.PodState{
		"cache-0": pb.PodState_builder{Name: new("cache-0"), NodeName: new("node-a"), Phase: new("Running")}.Build(),
	}
	for m := 77; m > 17; m-- {
		ts := now.Add(-time.Duration(m) * time.Minute)
		batch := pb.MetricBatch_builder{
			PodName:       new("cache-0"),
			ContainerName: new("redis"),
			Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.8, ts, nil)},
		}.Build()
		if err := ms.IngestMetrics(policy, workloadA, []*pb.MetricBatch{batch}, ts); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}
	}

	// cache-0 moves to node-b 2m later and runs for 15m at 0.15 cores.
	workloadB := map[string]*pb.PodState{
		"cache-0": pb.PodState_builder{Name: new("cache-0"), NodeName: new("node-b"), Phase: new("Running")}.Build(),
	}
	for m := 15; m >= 0; m-- {
		ts := now.Add(-time.Duration(m) * time.Minute)
		batch := pb.MetricBatch_builder{
			PodName:       new("cache-0"),
			ContainerName: new("redis"),
			Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.15, ts, nil)},
		}.Build()
		if err := ms.IngestMetrics(policy, workloadB, []*pb.MetricBatch{batch}, ts); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}
	}

	cm := ms.calculate(policy.GetMetrics(), workloadB, now)
	got := labelledValue(t, cm, "cpu", map[string]string{
		label.Pod:       "cache-0",
		label.Container: "redis",
	})
	if got < 0.8 {
		t.Errorf("StatefulSet p90 after node move = %v, want >= 0.8", got)
	}
}
