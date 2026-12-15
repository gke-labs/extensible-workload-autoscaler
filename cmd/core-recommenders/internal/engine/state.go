package engine

import (
	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// PolicyState holds a policy's state, i.e. the policy definition itself and
// the state of the workload it refers to.
type PolicyState struct {
	policy   *pb.Policy
	workload *pb.Workload
}

// State holds the whole engine state, i.e. policies and workloads.
type State map[policy.ID]*PolicyState
