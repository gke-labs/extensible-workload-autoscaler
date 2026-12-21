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
	selector             string
	parsedSelector       labels.Selector
	recommendation       *pb.Recommendation
	recommendationSynced bool
}

type policyLock struct {
	mu   sync.Mutex
	refs int
}

// State holds the controller's cached state for all policies.
type State struct {
	mu           sync.RWMutex
	policyStates map[policy.ID]*PolicyState
	// locks holds refcounted per-policy mutexes independent of policyStates so
	// deleting a policy cannot cause concurrent goroutines to lock distinct
	// mutexes for the same policy.ID.
	locks map[policy.ID]*policyLock
}

// NewState creates a new State object.
func NewState() *State {
	return &State{
		policyStates: make(map[policy.ID]*PolicyState),
		locks:        make(map[policy.ID]*policyLock),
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

// setRecommendation caches the latest arbitrated recommendation for the policy
// and marks the policy's recommendation state as synced.
func (s *State) setRecommendation(id policy.ID, rec *pb.Recommendation) {
	var cloned *pb.Recommendation
	if rec != nil {
		cloned = proto.Clone(rec).(*pb.Recommendation)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ps := s.getOrCreateLocked(id)
	ps.recommendation = cloned
	ps.recommendationSynced = true
}

// lockPolicy acquires the per-policy mutex serializing state updates,
// actuation, status updates, and deletion for id. The returned unlock function
// releases the mutex and removes the lock entry once no goroutines hold or
// wait on it. Must always be called outside State.mu.
func (s *State) lockPolicy(id policy.ID) func() {
	s.mu.Lock()
	if s.locks == nil {
		s.locks = make(map[policy.ID]*policyLock)
	}
	entry, ok := s.locks[id]
	if !ok {
		entry = &policyLock{}
		s.locks[id] = entry
	}
	entry.refs++
	s.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.mu.Lock()
		entry.refs--
		if entry.refs == 0 && s.locks[id] == entry {
			delete(s.locks, id)
		}
		s.mu.Unlock()
	}
}

// isRecommendationSynced reports whether a recommendation (including nil) has
// been synced into the local cache for id.
func (s *State) isRecommendationSynced(id policy.ID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ps, ok := s.policyStates[id]
	return ok && ps.recommendationSynced
}

// cachedRecommendation returns a clone of the cached recommendation for id and
// whether a recommendation (including nil) has been synced into State.
func (s *State) cachedRecommendation(id policy.ID) (*pb.Recommendation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ps, ok := s.policyStates[id]
	if !ok || !ps.recommendationSynced {
		return nil, false
	}
	if ps.recommendation == nil {
		return nil, true
	}
	return proto.CloneOf(ps.recommendation), true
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

// delete removes all cached state for the given policy.
func (s *State) delete(id policy.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.policyStates, id)
}
