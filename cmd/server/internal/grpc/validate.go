package grpc

import (
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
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

// validateMetricDefinition validates a metric definition's name, eligibility,
// and aggregation.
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
	if m.GetScope() != "" {
		return status.Errorf(codes.InvalidArgument, "metric %s: scope is incompatible with aggregation", m.GetName())
	}
	if m.HasAggregation() {
		if t := m.GetAggregation().GetTemporal(); t != nil {
			window := t.GetWindow().AsDuration()
			op := t.GetOp()

			if op == "Last" && window != 0 {
				return status.Errorf(codes.InvalidArgument, "metric %s: 'Last' operator requires empty window", m.GetName())
			}
			if op != "Last" && window <= 0 {
				return status.Errorf(codes.InvalidArgument, "metric %s: temporal aggregation window must be positive", m.GetName())
			}
			isDecayingDistribution := strings.HasPrefix(op, "DecayingDistribution")
			if !slices.Contains([]string{"Avg", "Max", "Last", "Rate"}, op) && !isDecayingDistribution {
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
			case aggregation.OpUtilization:
				if s.GetLabel() != label.Container {
					return status.Errorf(codes.InvalidArgument, "metric %s: series aggregation[%d]: %s requires label %q, got %q", m.GetName(), i, op, label.Container, s.GetLabel())
				}
				if removedAll || removedLabels[label.Pod] || removedLabels[label.Container] {
					return status.Errorf(codes.InvalidArgument, "metric %s: series aggregation[%d]: %s requires both %q and %q labels", m.GetName(), i, op, label.Pod, label.Container)
				}
			default:
				return status.Errorf(codes.InvalidArgument, "metric %s: series aggregation[%d]: unsupported op %q (supported: Min, Max, Sum, Avg, Utilization)", m.GetName(), i, op)
			}
			if s.GetLabel() == "" {
				removedAll = true
			} else {
				removedLabels[s.GetLabel()] = true
			}
		}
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

func validateIngestEventsRequest(req *pb.IngestEventsRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	if err := validateClusterName(req.GetClusterName()); err != nil {
		return err
	}
	for i, batch := range req.GetPolicyEvents() {
		if batch.GetNamespace() == "" {
			return status.Errorf(codes.InvalidArgument, "policy_events[%d]: namespace is required", i)
		}
		if batch.GetName() == "" {
			return status.Errorf(codes.InvalidArgument, "policy_events[%d]: name is required", i)
		}
		for j, evt := range batch.GetEvents() {
			if err := store.ValidatePodEvent(evt); err != nil {
				return status.Errorf(codes.InvalidArgument, "policy_events[%d].events[%d]: %v", i, j, err)
			}
		}
	}
	return nil
}

func validateListEventsRequest(req *pb.ListEventsRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
	}
	if req.GetPageSize() < 0 {
		return status.Errorf(codes.InvalidArgument, "page size must not be negative, got %d", req.GetPageSize())
	}
	return validatePolicyId(req.GetId())
}

func validateWatchEventsRequest(req *pb.WatchEventsRequest) error {
	if req == nil {
		return status.Errorf(codes.InvalidArgument, "request is nil")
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
