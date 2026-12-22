package linear

import (
	"fmt"
	"math"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/recommender/params"
)

type LinearRecommender struct{}

type config struct {
	Metric string  `param:"metric"`
	Target float64 `param:"target,gt=0,allowpercent"`
}

func (r *LinearRecommender) Recommend(def *pb.RecommenderDefinition, state, _ *pb.ControlMetrics, readyReplicas int32, _ *pb.Workload, _ *pb.WorkloadRef) *pb.Recommendation {
	cfg, err := parseConfig(def)
	if err != nil {
		return pb.Recommendation_builder{
			Message: new(err.Error()),
		}.Build()
	}

	val, ok := state.GetValues()[cfg.Metric]
	if !ok {
		return pb.Recommendation_builder{
			Message: new(fmt.Sprintf("metric '%s' not found", cfg.Metric)),
		}.Build()
	}

	ratio := val / cfg.Target
	desired := int32(math.Ceil(float64(readyReplicas) * ratio))

	return pb.Recommendation_builder{
		Replicas: &desired,
	}.Build()
}

func parseConfig(def *pb.RecommenderDefinition) (*config, error) {
	var cfg config
	if err := params.Parse(&cfg, def.GetParams()); err != nil {
		return nil, err
	}
	return &cfg, nil
}
