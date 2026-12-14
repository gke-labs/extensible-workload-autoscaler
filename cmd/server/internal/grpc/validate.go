package grpc

import (
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/aggregation"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

func validateGetPolicyRequest(req *pb.GetPolicyRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validatePolicyId(req.GetId())
}

func validateCreatePolicyRequest(req *pb.CreatePolicyRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validateCreateUpdateRequest(req.GetPolicy())
}

func validateUpdatePolicyRequest(req *pb.UpdatePolicyRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validateCreateUpdateRequest(req.GetPolicy())
}

func validateCreateUpdateRequest(policy *pb.Policy) error {

	if policy == nil {
		return status.Errorf(codes.InvalidArgument, "policy is required")
	}
	if err := validatePolicyId(policy.GetId()); err != nil {
		return err
	}

	for _, m := range policy.GetMetrics() {
		if m.GetOwner() != "" {
			return status.Errorf(codes.InvalidArgument, "metric %s: owner must be empty for policy-wide metrics", m.GetName())
		}
		if err := validateMetricDefinition(m); err != nil {
			return err
		}
	}
	for owner, list := range policy.GetRecommenderMetrics() {
		if owner == "" {
			return status.Errorf(codes.InvalidArgument, "recommender_metrics: recommender name is required")
		}
		for _, m := range list.GetDefinitions() {
			if m.GetOwner() != owner {
				return status.Errorf(codes.InvalidArgument, "metric %s: owner %q must match %q", m.GetName(), m.GetOwner(), owner)
			}
			if err := validateMetricDefinition(m); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateMetricDefinition enforces that a metric definition is named and
// carries exactly one fully specified intent.
func validateMetricDefinition(m *pb.MetricDefinition) error {
	if m == nil {
		return status.Errorf(codes.InvalidArgument, "metric definition is required")
	}
	if m.GetName() == "" {
		return status.Errorf(codes.InvalidArgument, "metric name is required")
	}
	if e := m.GetEligibility(); e != nil {
		grace := e.GetStartupGracePeriod().AsDuration()
		if grace < 0 {
			return status.Errorf(codes.InvalidArgument, "metric %s: eligibility.startup_grace_period must not be negative", m.GetName())
		}
		if grace > 0 && e.GetStartupSamples() {
			return status.Errorf(codes.InvalidArgument, "metric %s: eligibility.startup_grace_period is incompatible with startup_samples", m.GetName())
		}
	}
	// INTENT VALIDATION
	intents := 0
	if m.HasGauge() {
		intents++
	}
	if m.HasRate() {
		intents++
		// A zero window is valid: it computes the instantaneous rate.
		if !m.GetRate().HasWindow() {
			return status.Errorf(codes.InvalidArgument, "metric %s: a window is required for rate intent", m.GetName())
		}
		if m.GetRate().GetWindow().AsDuration() < 0 {
			return status.Errorf(codes.InvalidArgument, "metric %s: the window of a rate intent must not be negative", m.GetName())
		}
	}
	if m.HasDistribution() {
		intents++
		if m.GetDistribution().GetPercentile() == "" {
			return status.Errorf(codes.InvalidArgument, "metric %s: percentile is required for distribution intent", m.GetName())
		}
	}
	if m.HasDeprecatedDecayingDistribution() {
		intents++
		if m.GetDeprecatedDecayingDistribution().GetHalfLife().AsDuration() <= 0 {
			return status.Errorf(codes.InvalidArgument, "metric %s: a positive half_life is required for deprecated_decaying_distribution intent", m.GetName())
		}
		if m.GetDeprecatedDecayingDistribution().GetBucketSize() == "" {
			return status.Errorf(codes.InvalidArgument, "metric %s: bucket_size is required for deprecated_decaying_distribution intent", m.GetName())
		}
		if m.GetDeprecatedDecayingDistribution().GetPercentile() == "" {
			return status.Errorf(codes.InvalidArgument, "metric %s: percentile is required for deprecated_decaying_distribution intent", m.GetName())
		}
		if m.GetDeprecatedDecayingDistribution().GetRate().AsDuration() < 0 {
			return status.Errorf(codes.InvalidArgument, "metric %s: the rate of a deprecated_decaying_distribution intent must not be negative", m.GetName())
		}
	}
	if m.HasAggregation() {
		intents++
		if m.GetScope() != "" {
			return status.Errorf(codes.InvalidArgument, "metric %s: scope is incompatible with aggregation", m.GetName())
		}
		if t := m.GetAggregation().GetTemporal(); t != nil {
			window := t.GetWindow().AsDuration()
			op := t.GetOp()

			if op == "Last" && window != 0 {
				return status.Errorf(codes.InvalidArgument, "metric %s: 'Last' operator requires empty window", m.GetName())
			}
			if op != "Last" && window <= 0 {
				return status.Errorf(codes.InvalidArgument, "metric %s: temporal aggregation window must not be negative", m.GetName())
			}
			isDecayingDistribution := strings.HasPrefix(op, "DecayingDistribution")
			if !slices.Contains([]string{"Avg", "Max", "Last"}, op) && !isDecayingDistribution {
				return status.Errorf(codes.InvalidArgument, "metric %s: unsupported temporal aggregation %q", m.GetName(), op)
			}
			if isDecayingDistribution {
				if _, err := aggregation.ParseDecayingDistribution(op); err != nil {
					return status.Errorf(codes.InvalidArgument, "metric %s: invalid temporal aggregation op %q: %v", m.GetName(), op, err)
				}
			}
		}
		removedLabels := make(map[string]bool, len(m.GetLabel().GetDrop()))
		for _, k := range m.GetLabel().GetDrop() {
			removedLabels[k] = true
		}
		removedAll := false
		for i, s := range m.GetAggregation().GetSeries() {
			op := s.GetOp()
			switch op {
			case "Min", "Max", "Sum", "Avg":
			case aggregation.OpCPUUtilization, aggregation.OpMemoryUtilization:
				if s.GetLabel() != label.Container {
					return status.Errorf(codes.InvalidArgument, "metric %s: series aggregation[%d]: %s requires label %q, got %q", m.GetName(), i, op, label.Container, s.GetLabel())
				}
				if removedAll || removedLabels[label.Pod] || removedLabels[label.Container] {
					return status.Errorf(codes.InvalidArgument, "metric %s: series aggregation[%d]: %s requires both %q and %q labels", m.GetName(), i, op, label.Pod, label.Container)
				}
			default:
				return status.Errorf(codes.InvalidArgument, "metric %s: series aggregation[%d]: unsupported op %q (supported: Min, Max, Sum, Avg, CPUUtilization, MemoryUtilization)", m.GetName(), i, op)
			}
			if s.GetLabel() == "" {
				removedAll = true
			} else {
				removedLabels[s.GetLabel()] = true
			}
		}
	}

	if intents == 0 {
		return status.Errorf(codes.InvalidArgument, "metric %s: exactly one intent must be specified", m.GetName())
	}
	if intents > 1 {
		return status.Errorf(codes.InvalidArgument, "metric %s: only one intent can be specified", m.GetName())
	}
	return nil
}

func validateDeletePolicyRequest(req *pb.DeletePolicyRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validatePolicyId(req.GetId())
}

func validateListPoliciesRequest(req *pb.ListPoliciesRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	if req.GetPageSize() < 0 {
		return status.Errorf(codes.InvalidArgument, "page size must not be negative, got %d", req.GetPageSize())
	}
	return validateClusterName(req.GetClusterName())
}

func validateUpdateWorkloadRequest(req *pb.UpdateWorkloadRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	if err := validatePolicyId(req.GetId()); err != nil {
		return err
	}
	if !req.HasWorkload() {
		return status.Errorf(codes.InvalidArgument, "workload is required")
	}
	for _, p := range req.GetWorkload().GetPods() {
		if p.GetName() == "" {
			return status.Errorf(codes.InvalidArgument, "pod name is required")
		}
	}
	return nil
}

func validateGetControlMetricsRequest(req *pb.GetControlMetricsRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validatePolicyId(req.GetId())
}

func validateWatchControlMetricsRequest(req *pb.WatchControlMetricsRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validateClusterName(req.GetClusterName())
}

func validateWatchArbitratedRecommendationsRequest(req *pb.WatchArbitratedRecommendationsRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validateClusterName(req.GetClusterName())
}

func validateGetWorkloadRequest(req *pb.GetWorkloadRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validatePolicyId(req.GetId())
}

func validateUpdateRecommenderStateRequest(req *pb.UpdateRecommenderStateRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validatePolicyId(req.GetId())
}

func validateGetArbitratedRecommendationRequest(req *pb.GetArbitratedRecommendationRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	return validatePolicyId(req.GetId())
}

func validateIngestMetricsRequest(req *pb.IngestMetricsRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	// The request timestamp is the default timestamp of the samples and the
	// freshness timestamp of the series, so it cannot be omitted.
	if !req.HasTimestamp() {
		return status.Errorf(codes.InvalidArgument, "timestamp is required")
	}
	for _, policyMetrics := range req.GetPolicyMetrics() {
		for _, batch := range policyMetrics.GetBatches() {
			for _, sample := range batch.GetSamples() {
				if !sample.HasData() {
					return status.Errorf(codes.InvalidArgument, "sample of metric %q has no data: one of gauge, counter or histogram is required", sample.GetName())
				}
			}
		}
	}
	return validateClusterName(req.GetClusterName())
}

func validatePolicyId(id *pb.PolicyId) error {
	if id == nil {
		return status.Errorf(codes.InvalidArgument, "policy id is required")
	}
	if id.GetClusterName() == "" {
		return status.Errorf(codes.InvalidArgument, "cluster_name is required")
	}
	if id.GetNamespace() == "" {
		return status.Errorf(codes.InvalidArgument, "namespace is required")
	}
	if id.GetName() == "" {
		return status.Errorf(codes.InvalidArgument, "name is required")
	}
	return nil
}

func validateClusterName(c string) error {
	if c == "" {
		return status.Errorf(codes.InvalidArgument, "cluster_name is required")
	}
	return nil
}
