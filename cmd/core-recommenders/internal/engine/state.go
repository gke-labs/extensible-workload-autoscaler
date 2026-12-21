package engine

import (
	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// PolicyState holds a policy's state, i.e. the policy definition itself,
// the state of the workload it refers to, and any recommenders currently
// skipped due to OwnedMetrics configuration errors.
type PolicyState struct {
	policy              *pb.Policy
	workload            *pb.Workload
	invalidRecommenders map[string]bool
}

// State holds the whole engine state, i.e. policies and workloads.
type State map[policy.ID]*PolicyState
