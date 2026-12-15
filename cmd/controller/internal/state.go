package internal

import (
	"slices"
	"sync"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// PolicyState holds the cached state of a policy's target workload.
type PolicyState struct {
	// selector is the label selector of the target workload's pods, as
	// reported by the /scale subresource (status.selector).
	selector       string
	parsedSelector labels.Selector
	recommendation *pb.Recommendation
}

// State holds the controller's cached state for all policies.
type State struct {
	mu           sync.RWMutex
	policyStates map[policy.ID]*PolicyState
}

// NewState creates a new State object.
func NewState() *State {
	return &State{
		policyStates: make(map[policy.ID]*PolicyState),
	}
}

func (s *State) getOrCreateLocked(id policy.ID) *PolicyState {
	ps, ok := s.policyStates[id]
	if !ok {
		ps = &PolicyState{}
		s.policyStates[id] = ps
	}
	return ps
}

// setSelector records the latest observed pod selector for the given policy's
// target workload, creating the PolicyState entry if it does not exist yet.
func (s *State) setSelector(id policy.ID, selector string) {
	var parsed labels.Selector
	if selector != "" {
		if sel, err := labels.Parse(selector); err == nil {
			parsed = sel
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ps := s.getOrCreateLocked(id)
	ps.selector = selector
	ps.parsedSelector = parsed
}

// setRecommendation caches the latest arbitrated recommendation for the policy.
func (s *State) setRecommendation(id policy.ID, rec *pb.Recommendation) {
	var cloned *pb.Recommendation
	if rec != nil {
		cloned = proto.Clone(rec).(*pb.Recommendation)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getOrCreateLocked(id).recommendation = cloned
}

// recommendationForPod finds the cached recommendation of the policy whose
// selector matches pod in the same namespace.
func (s *State) recommendationForPod(pod *corev1.Pod) *pb.Recommendation {
	if pod == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	podLabels := labels.Set(pod.Labels)
	ids := make([]policy.ID, 0, len(s.policyStates))
	for id := range s.policyStates {
		if id.Namespace == pod.Namespace {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b policy.ID) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	for _, id := range ids {
		ps := s.policyStates[id]
		if ps == nil || ps.parsedSelector == nil || ps.recommendation == nil {
			continue
		}
		if ps.parsedSelector.Matches(podLabels) {
			return ps.recommendation
		}
	}
	return nil
}

// getSelector returns the cached pod selector for the given policy's target
// workload. The second return value is false if no selector is cached.
func (s *State) getSelector(id policy.ID) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ps, ok := s.policyStates[id]
	if !ok {
		return "", false
	}
	return ps.selector, true
}

// delete removes all cached state for the given policy.
func (s *State) delete(id policy.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.policyStates, id)
}
