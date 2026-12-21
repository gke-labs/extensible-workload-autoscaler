// Package daemonset implements the dedicated vertical rightsizing recommender
// for Kubernetes DaemonSets. Recommendations, decaying usage histories, and
// OOM memory floors are anchored to the node (kubernetes.io/hostname) so sizing
// survives DaemonSet pod recreations.
package daemonset

import (
	"errors"
	"fmt"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/vertical"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// Resource levels supported by the DaemonSet recommender, set with the
// "resourceLevel" param.
const (
	LevelContainer = vertical.LevelContainer
	LevelPod       = vertical.LevelPod
)

// Recommender performs node-anchored vertical rightsizing for DaemonSets.
type Recommender struct{}

// OwnedMetrics returns the node-sliced decaying distribution metrics owned by
// the DaemonSet recommender. It validates that the policy targets an apps/v1
// DaemonSet and that configuration parameters are valid.
func (r *Recommender) OwnedMetrics(def *pb.RecommenderDefinition, _ []*pb.MetricDefinition, workloadRef *pb.WorkloadRef) ([]*pb.MetricDefinition, error) {
	if err := validateTarget(workloadRef); err != nil {
		return nil, err
	}
	cfg, err := vertical.ParseConfig(def, vertical.ParseOptions{})
	if err != nil {
		return nil, err
	}
	return vertical.OwnedMetrics(cfg, nil, label.Hostname)
}

// Recommend sizes each DaemonSet node independently from node-sliced decaying
// distribution percentiles, emitting label-keyed recommendations alongside a
// per-container workload-wide maximum fallback.
func (r *Recommender) Recommend(def *pb.RecommenderDefinition, state, ownedMetrics *pb.ControlMetrics, readyReplicas int32, workload *pb.Workload, workloadRef *pb.WorkloadRef) *pb.Recommendation {
	return r.RecommendWithEvents(def, state, ownedMetrics, readyReplicas, workload, workloadRef, nil)
}

// RecommendWithEvents sizes each DaemonSet node independently from node-sliced
// decaying distribution percentiles and active pod lifecycle events (such as
// OOMKills), attributing OOM memory floors by node hostname so they persist
// across DaemonSet pod recreations.
func (r *Recommender) RecommendWithEvents(def *pb.RecommenderDefinition, state, ownedMetrics *pb.ControlMetrics, _ int32, workload *pb.Workload, workloadRef *pb.WorkloadRef, events []*pb.PodEvent) *pb.Recommendation {
	if err := validateTarget(workloadRef); err != nil {
		return pb.Recommendation_builder{Message: new(err.Error())}.Build()
	}
	cfg, err := vertical.ParseConfig(def, vertical.ParseOptions{})
	if err != nil {
		return pb.Recommendation_builder{Message: new(err.Error())}.Build()
	}
	return vertical.Recommend(cfg, state, ownedMetrics, workload, events, label.Hostname)
}

func validateTarget(workloadRef *pb.WorkloadRef) error {
	if workloadRef == nil || workloadRef.GetKind() == "" {
		return errors.New("DaemonSet recommender requires a DaemonSet target")
	}
	if workloadRef.GetKind() != "DaemonSet" {
		return fmt.Errorf("DaemonSet recommender only supports DaemonSet targets, got %q", workloadRef.GetKind())
	}
	group, version := workloadRef.GetGroup(), workloadRef.GetVersion()
	if (group == "" && version == "") || (group == "apps" && version == "v1") {
		return nil
	}
	apiVersion := group
	if version != "" {
		if apiVersion != "" {
			apiVersion += "/"
		}
		apiVersion += version
	}
	return fmt.Errorf("DaemonSet recommender only supports apps/v1 DaemonSet targets, got apiVersion %q", apiVersion)
}
