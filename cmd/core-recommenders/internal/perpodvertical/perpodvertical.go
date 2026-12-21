package perpodvertical

import (
	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/vertical"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// Resource levels supported by the recommender, set with the "resourceLevel"
// param.
const (
	// LevelContainer sizes container resources per slice based on each
	// container's own slice decaying histogram.
	LevelContainer = vertical.LevelContainer
	// LevelPod sizes the pod-level resources (pod.spec.resources) of each pod,
	// based on the slice decaying histogram of the pod's combined containers.
	LevelPod = vertical.LevelPod
)

type PerPodVerticalRecommender struct{}

// resolveSliceLabel returns the configured slice label key, or xas.dev/pod
// when unset. DaemonSet node-anchored sizing is handled by the dedicated
// DaemonSet recommender.
func resolveSliceLabel(cfg *vertical.Config) string {
	if key := cfg.LabelKey(); key != "" {
		return key
	}
	return label.Pod
}

// OwnedMetrics returns the decaying distribution metrics this recommender owns:
// default CPU and memory decaying temporal aggregations (or only the controlled
// resources) when not configured by the user, or copies of user-provided
// DecayingDistribution temporal aggregation metrics when they need scope or
// label.drop adjustments for the target slice label.
func (r *PerPodVerticalRecommender) OwnedMetrics(def *pb.RecommenderDefinition, policyMetrics []*pb.MetricDefinition, _ *pb.WorkloadRef) ([]*pb.MetricDefinition, error) {
	cfg, err := vertical.ParseConfig(def, vertical.ParseOptions{AllowLabelKey: true, AllowCustomMetrics: true})
	if err != nil {
		return nil, err
	}
	return vertical.OwnedMetrics(cfg, policyMetrics, resolveSliceLabel(cfg))
}

// Recommend sizes each slice independently from slice-keyed decaying
// distribution percentiles, emitting label-keyed per-slice recommendations
// alongside a workload-wide fallback equal to the maximum per resource across
// slices.
func (r *PerPodVerticalRecommender) Recommend(def *pb.RecommenderDefinition, state, ownedMetrics *pb.ControlMetrics, readyReplicas int32, workload *pb.Workload, workloadRef *pb.WorkloadRef) *pb.Recommendation {
	return r.RecommendWithEvents(def, state, ownedMetrics, readyReplicas, workload, workloadRef, nil)
}

// RecommendWithEvents sizes each slice independently from slice-keyed decaying
// distribution percentiles and active pod lifecycle events (such as OOMKill
// memory bumps), emitting label-keyed per-slice recommendations alongside a
// workload-wide fallback.
func (r *PerPodVerticalRecommender) RecommendWithEvents(def *pb.RecommenderDefinition, state, ownedMetrics *pb.ControlMetrics, _ int32, workload *pb.Workload, _ *pb.WorkloadRef, events []*pb.PodEvent) *pb.Recommendation {
	cfg, err := vertical.ParseConfig(def, vertical.ParseOptions{AllowLabelKey: true, AllowCustomMetrics: true})
	if err != nil {
		return pb.Recommendation_builder{
			Message: new(err.Error()),
		}.Build()
	}
	return vertical.Recommend(cfg, state, ownedMetrics, workload, events, resolveSliceLabel(cfg))
}
