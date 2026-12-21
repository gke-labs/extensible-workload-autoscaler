package store

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/metrics"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

var (
	ErrStaleEtag           = errors.New("etag does not match the stored policy")
	ErrUnknownEtag         = errors.New("etag given for unknown policy")
	ErrPolicyAlreadyExists = errors.New("policy being created already exists")
	ErrUnknownPolicy       = errors.New("policy not found")
)

type ServerStore interface {
	AddBatch(req *pb.IngestMetricsRequest) error
	UpdateRecommenderState(req *pb.UpdateRecommenderStateRequest) error
	CreatePolicy(clusterName string, p *pb.Policy) (*pb.Policy, error)
	// UpdatePolicy replaces the stored policy with p and returns the stored
	// result with a new ETag. If the policy exists, a non-empty p.Etag must
	// match the stored one (ErrStaleEtag); an empty p.Etag overwrites it
	// unconditionally. If the policy does not exist and allowMissing is true,
	// p.Etag must be empty. (ErrUnknownEtag). On error the stored policy is left unchanged.
	UpdatePolicy(clusterName string, allowMissing bool, p *pb.Policy) (*pb.Policy, error)
	DeletePolicy(id *pb.PolicyId) error
	GetPolicy(id *pb.PolicyId) *pb.Policy
	ListPolicies(clusterName string) []*pb.Policy
	UpdateWorkload(req *pb.UpdateWorkloadRequest) error
	GetArbitratedRecommendation(id *pb.PolicyId) (*pb.ArbitratedRecommendation, bool)
	// GetControlMetrics returns the aggregated metrics of a policy: the
	// policy-wide ones and, keyed by recommender name, those owned by each
	// recommender, along with the state of the workload they were calculated
	// against (see calculatePolicyControlMetrics). false is returned if the policy is
	// unknown or has not been calculated yet.
	GetControlMetrics(id *pb.PolicyId) (*pb.GetControlMetricsResponse, bool)
	// GetWorkload returns the pods of a policy's workload, as last reported
	// with UpdateWorkload, sorted by name.
	GetWorkload(id *pb.PolicyId) (*pb.Workload, bool)
	CalculateAll()
	// WatchControlMetrics returns a channel delivering the control metrics
	// of the policies of a cluster each time they change. The returned
	// function unwatches.
	WatchControlMetrics(clusterName string) (<-chan ControlMetricEvent, func())
	// WatchArbitratedRecommendations returns a channel delivering the arbitrated
	// recommendation of the policies of a cluster each time it changes. The
	// returned function unwatches.
	WatchArbitratedRecommendations(clusterName string) (<-chan RecommendationEvent, func())
	Dump() interface{}
}

type PolicyState struct {
	Policy *pb.Policy
	// Workload maps a pod name to its state.
	Workload                 map[string]*pb.PodState
	Metrics                  *MetricStore
	ArbitratedRecommendation *pb.Recommendation
	Explanation              []*pb.RecommenderStatus
	RecommenderStatuses      map[string]*pb.RecommenderStatus
	// ControlMetrics holds the control metrics of the policy as of its last
	// calculation (see calculatePolicyControlMetrics), nil until then.
	ControlMetrics *pb.GetControlMetricsResponse
}

type MemoryStore struct {
	mu    sync.RWMutex
	clock clock.Clock

	// Storage: PolicyID -> PolicyState
	state map[policy.ID]*PolicyState

	// cmWatchers holds the control metric watchers of each cluster.
	cmWatchers map[string]*Watchers[ControlMetricEvent]
	// recWatchers holds the recommendation watchers of each cluster.
	recWatchers map[string]*Watchers[RecommendationEvent]
}

func NewMemoryStore() *MemoryStore {
	return NewMemoryStoreWithClock(clock.RealClock{})
}

func NewMemoryStoreWithClock(c clock.Clock) *MemoryStore {
	return &MemoryStore{
		clock:       c,
		state:       make(map[policy.ID]*PolicyState),
		cmWatchers:  make(map[string]*Watchers[ControlMetricEvent]),
		recWatchers: make(map[string]*Watchers[RecommendationEvent]),
	}
}

// WatchControlMetrics implements ServerStore.
func (s *MemoryStore) WatchControlMetrics(clusterName string) (<-chan ControlMetricEvent, func()) {
	s.mu.Lock()
	watchers, ok := s.cmWatchers[clusterName]
	if !ok {
		watchers = NewWatchers(clusterName, ControlMetricEvent.equal)
		s.cmWatchers[clusterName] = watchers
	}
	s.mu.Unlock()
	return watchers.Watch()
}

// WatchArbitratedRecommendations implements ServerStore.
func (s *MemoryStore) WatchArbitratedRecommendations(clusterName string) (<-chan RecommendationEvent, func()) {
	s.mu.Lock()
	watchers, ok := s.recWatchers[clusterName]
	if !ok {
		watchers = NewWatchers(clusterName, RecommendationEvent.equal)
		s.recWatchers[clusterName] = watchers
	}
	s.mu.Unlock()
	return watchers.Watch()
}

func (s *MemoryStore) CreatePolicy(clusterName string, p *pb.Policy) (*pb.Policy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, ps := s.getPolicyState(clusterName, p)
	if ps != nil {
		return nil, ErrPolicyAlreadyExists
	}
	if p.GetEtag() != "" {
		return nil, ErrUnknownEtag
	}
	return s.setPolicyState(p, ps, key)
}

func (s *MemoryStore) getPolicyState(clusterName string, p *pb.Policy) (policy.ID, *PolicyState) {
	key := policy.ID{Cluster: clusterName, Namespace: p.GetId().GetNamespace(), Name: p.GetId().GetName()}
	ps := s.state[key]
	return key, ps
}

func (s *MemoryStore) setPolicyState(p *pb.Policy, ps *PolicyState, key policy.ID) (*pb.Policy, error) {
	created := proto.Clone(p).(*pb.Policy)

	// Drop the metrics of removed recommenders before computing the ETag, so
	// the ETag matches the stored policy, and before CleanupOrphaned below, so
	// their series are freed in this update.
	dropOrphanedRecommenderMetrics(created)

	etag, err := policy.CreateEtag(created)
	if err != nil {
		return nil, fmt.Errorf("unable to create etag: %w", err)
	}
	created.SetEtag(etag)

	if ps == nil {
		ps = &PolicyState{
			Workload:            make(map[string]*pb.PodState),
			Metrics:             NewMetricStore(),
			RecommenderStatuses: make(map[string]*pb.RecommenderStatus),
		}
		s.state[key] = ps
	}
	ps.Policy = created
	ps.ArbitratedRecommendation = nil
	ps.Explanation = nil
	ps.ControlMetrics = nil

	ps.Metrics.CleanupOrphaned(ps.Policy)
	s.cleanupOrphanedRecommenderStatuses(ps)

	return created, nil
}

func (s *MemoryStore) UpdatePolicy(clusterName string, allowMissing bool, p *pb.Policy) (*pb.Policy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, ps := s.getPolicyState(clusterName, p)
	if ps != nil && ps.Policy != nil {
		// A sent ETag must match the stored one; an empty ETag overwrites.
		if p.GetEtag() != "" && p.GetEtag() != ps.Policy.GetEtag() {
			return nil, fmt.Errorf("%w: got %q, want %q", ErrStaleEtag, p.GetEtag(), ps.Policy.GetEtag())
		}
	} else {
		if !allowMissing {
			return nil, ErrUnknownPolicy
		}
		if p.GetEtag() != "" {
			// An ETag was sent for a policy that does not exist.
			return nil, ErrUnknownEtag
		}
	}

	return s.setPolicyState(p, ps, key)
}

func (s *MemoryStore) DeletePolicy(id *pb.PolicyId) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := policy.IDFromProto(id)
	delete(s.state, key)
	if watchers, ok := s.cmWatchers[key.Cluster]; ok {
		watchers.Forget(key)
	}
	if watchers, ok := s.recWatchers[key.Cluster]; ok {
		watchers.Forget(key)
	}
	return nil
}

func (s *MemoryStore) GetPolicy(id *pb.PolicyId) *pb.Policy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	key := policy.IDFromProto(id)
	ps, ok := s.state[key]
	if !ok || ps.Policy == nil {
		return nil
	}
	return ps.Policy
}

func (s *MemoryStore) ListPolicies(clusterName string) []*pb.Policy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var policies []*pb.Policy
	for key, ps := range s.state {
		if ps.Policy == nil {
			continue
		}
		if clusterName != "" && key.Cluster != clusterName {
			continue
		}
		policies = append(policies, ps.Policy)
	}
	return policies
}

func (s *MemoryStore) GetWorkload(id *pb.PolicyId) (*pb.Workload, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ps, ok := s.state[policy.IDFromProto(id)]
	if !ok || ps.Policy == nil {
		return nil, false
	}
	workload := pb.Workload_builder{Pods: make([]*pb.PodState, 0, len(ps.Workload))}.Build()
	for _, name := range slices.Sorted(maps.Keys(ps.Workload)) {
		workload.SetPods(append(workload.GetPods(), proto.Clone(ps.Workload[name]).(*pb.PodState)))
	}
	return workload, true
}

func (s *MemoryStore) UpdateWorkload(req *pb.UpdateWorkloadRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := policy.IDFromProto(req.GetId())
	ps, ok := s.state[key]
	if !ok || ps.Policy == nil {
		return ErrUnknownPolicy
	}

	newWorkload := make(map[string]*pb.PodState)
	for _, p := range req.GetWorkload().GetPods() {
		newWorkload[p.GetName()] = p
	}
	ps.Workload = newWorkload
	return nil
}

func (s *MemoryStore) AddBatch(req *pb.IngestMetricsRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, pBatch := range req.GetPolicyMetrics() {
		key := policy.ID{Cluster: req.GetClusterName(), Namespace: pBatch.GetNamespace(), Name: pBatch.GetName()}
		ps, ok := s.state[key]
		if !ok || ps.Policy == nil {
			return fmt.Errorf("%w: %v", ErrUnknownPolicy, key)
		}

		if err := ps.Metrics.IngestMetrics(ps.Policy, ps.Workload, pBatch.GetBatches(), req.GetTimestamp().AsTime()); err != nil {
			return err
		}
		ps.ControlMetrics = calculatePolicyControlMetrics(ps, s.clock.Now())

		watchers, watchersOk := s.cmWatchers[key.Cluster]
		if watchersOk && !watchers.Throttled(key) {
			res := ps.ControlMetrics
			watchers.Notify(key, ControlMetricEvent{
				ID:                        key.Proto(),
				ReadyReplicas:             res.GetReadyReplicas(),
				ControlMetrics:            res.GetControlMetrics(),
				RecommenderControlMetrics: res.GetRecommenderControlMetrics(),
			})
		}
	}
	return nil
}

func (s *MemoryStore) UpdateRecommenderState(req *pb.UpdateRecommenderStateRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := policy.IDFromProto(req.GetId())
	ps, ok := s.state[key]
	if !ok || ps.Policy == nil {
		return ErrUnknownPolicy
	}

	if !req.HasRecommendation() {
		delete(ps.RecommenderStatuses, req.GetRecommenderName())
		s.calculateArbitratedRecommendation(ps)
		s.notifyRecommendation(key, ps)
		return nil
	}

	// Validate that the recommender exists in the current policy
	var def *pb.RecommenderDefinition
	for _, r := range ps.Policy.GetScaling() {
		if r.GetName() == req.GetRecommenderName() {
			def = r
			break
		}
	}
	if def == nil {
		return fmt.Errorf("recommender %s not defined in policy", req.GetRecommenderName())
	}

	// Basic validation of recommendation
	if req.GetRecommendation().HasReplicas() && req.GetRecommendation().GetReplicas() < 0 {
		return fmt.Errorf("desired replicas cannot be negative")
	}

	// Create enriched status
	status := pb.RecommenderStatus_builder{
		Name:                       new(req.GetRecommenderName()),
		Type:                       new(def.GetType()),
		Mode:                       new(def.GetMode()),
		Replicas:                   proto.ValueOrNil(req.GetRecommendation().HasReplicas(), req.GetRecommendation().GetReplicas),
		Message:                    new(req.GetRecommendation().GetMessage()),
		LastUpdated:                timestamppb.New(s.clock.Now()),
		WorkloadResources:          req.GetRecommendation().GetWorkloadResources(),
		PodResources:               req.GetRecommendation().GetPodContainerResources(),
		LabelledContainerResources: req.GetRecommendation().GetLabelledContainerResources(),
	}.Build()

	if err := s.updateRecommenderStatus(ps, req.GetRecommenderName(), status); err != nil {
		return err
	}
	s.calculateArbitratedRecommendation(ps)
	s.notifyRecommendation(key, ps)
	return nil
}

func (s *MemoryStore) updateRecommenderStatus(ps *PolicyState, name string, status *pb.RecommenderStatus) error {
	if ps.RecommenderStatuses == nil {
		ps.RecommenderStatuses = make(map[string]*pb.RecommenderStatus)
	}
	ps.RecommenderStatuses[name] = status
	return nil
}

// notifyRecommendation notifies the recommendation watchers of a policy's
// cluster of its current arbitrated recommendation, unless the cluster has
// never been watched or the policy is throttled. The caller must hold mu.
func (s *MemoryStore) notifyRecommendation(key policy.ID, ps *PolicyState) {
	watchers, ok := s.recWatchers[key.Cluster]
	if !ok || watchers.Throttled(key) {
		return
	}
	watchers.Notify(key, recommendationEvent(key, ps))
}

// recommendationEvent returns the event reporting the current arbitrated
// recommendation of a policy: what GetArbitratedRecommendation returns. The caller must
// hold mu.
func recommendationEvent(key policy.ID, ps *PolicyState) RecommendationEvent {
	return RecommendationEvent{
		ID:             key.Proto(),
		Recommendation: ps.ArbitratedRecommendation,
		Explanation:    ps.Explanation,
		MetricStatuses: metricStatuses(ps),
	}
}

func (s *MemoryStore) GetArbitratedRecommendation(id *pb.PolicyId) (*pb.ArbitratedRecommendation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	key := policy.IDFromProto(id)
	ps, ok := s.state[key]
	if !ok || ps.Policy == nil {
		return nil, false
	}

	return pb.ArbitratedRecommendation_builder{
		Recommendation: ps.ArbitratedRecommendation,
		MetricStatuses: metricStatuses(ps),
		Explanation:    ps.Explanation,
	}.Build(), true
}

// metricStatuses returns the status of every metric of a policy as of its
// last calculation, none until then. The policy-wide metrics come first,
// followed by those owned by recommenders, listed as <recommender>/<metric>.
// The caller must hold mu.
func metricStatuses(ps *PolicyState) []*pb.MetricStatus {
	res := ps.ControlMetrics
	if res == nil {
		return nil
	}
	var statuses []*pb.MetricStatus
	for _, def := range ps.Policy.GetMetrics() {
		statuses = append(statuses, metricStatus(def.GetName(), "", res.GetControlMetrics(), res.GetTimestamp()))
	}
	for _, owner := range slices.Sorted(maps.Keys(ps.Policy.GetRecommenderMetrics())) {
		cm, ok := res.GetRecommenderControlMetrics()[owner]
		if !ok || cm == nil {
			continue
		}
		for _, def := range ps.Policy.GetRecommenderMetrics()[owner].GetDefinitions() {
			statuses = append(statuses, metricStatus(def.GetName(), owner, cm, res.GetTimestamp()))
		}
	}
	return statuses
}

// metricStatus returns the status of the metric name in cm, owned by owner
// (empty for policy-wide metrics) and calculated at ts. Owned metrics are
// displayed as "<owner>/<name>". Per-pod and per-container values are averaged.
func metricStatus(name, owner string, cm *pb.ControlMetrics, ts *timestamppb.Timestamp) *pb.MetricStatus {
	displayName := name
	if owner != "" {
		displayName = owner + "/" + name
	}
	status := pb.MetricStatus_builder{
		Name:      new(displayName),
		Timestamp: ts,
	}.Build()
	if val, ok := cm.GetValues()[name]; ok {
		status.SetValue(val)
		return status
	}
	var sum float64
	var count int
	for _, pcm := range cm.GetPodContainerMetrics() {
		for _, c := range pcm.GetContainerMetrics() {
			if v, ok := c.GetValues()[name]; ok {
				sum += v
				count++
			}
		}
	}
	if count == 0 {
		for _, pm := range cm.GetPodMetrics() {
			if v, ok := pm.GetValues()[name]; ok {
				sum += v
				count++
			}
		}
	}
	if count == 0 {
		for _, lm := range cm.GetLabelledMetrics() {
			if lm.GetName() == name {
				sum += lm.GetValue()
				count++
			}
		}
	}
	if count > 0 {
		status.SetValue(sum / float64(count))
	} else {
		status.SetError("No data available")
	}
	return status
}

// GetControlMetrics implements ServerStore. The recommender control metrics
// only have entries for the recommenders that own metrics.
func (s *MemoryStore) GetControlMetrics(id *pb.PolicyId) (*pb.GetControlMetricsResponse, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	key := policy.IDFromProto(id)
	ps, ok := s.state[key]
	if !ok || ps.ControlMetrics == nil {
		return nil, false
	}
	return ps.ControlMetrics, true
}

func (s *MemoryStore) CalculateAll() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, ps := range s.state {
		if ps.Policy == nil {
			continue
		}
		s.calculateArbitratedRecommendation(ps)
		s.notifyRecommendation(key, ps)
	}
}

// calculatePolicyControlMetrics aggregates the metrics of a policy as of now. It returns the
// policy-wide control metrics and, keyed by recommender name, the control
// metrics owned by each recommender (none if the policy defines none), along
// with the state of the workload they were calculated against: the
// calculation time and the number of ready replicas. The policy state is not
// modified. The caller must hold mu.
func calculatePolicyControlMetrics(ps *PolicyState, now time.Time) *pb.GetControlMetricsResponse {
	policy := ps.Policy
	workload := ps.Workload
	cm := ps.Metrics.calculate(policy.GetMetrics(), workload, now)

	// Process metrics owned by a recommender the same way.
	var rcm map[string]*pb.ControlMetrics
	if len(policy.GetRecommenderMetrics()) > 0 {
		rcm = make(map[string]*pb.ControlMetrics, len(policy.GetRecommenderMetrics()))
		for name, defs := range policy.GetRecommenderMetrics() {
			rcm[name] = ps.Metrics.calculate(defs.GetDefinitions(), workload, now)
		}
	}
	return pb.GetControlMetricsResponse_builder{
		Timestamp:                 timestamppb.New(now),
		ReadyReplicas:             new(readyReplicasCount(workload)),
		ControlMetrics:            cm,
		RecommenderControlMetrics: rcm,
	}.Build()
}

func (s *MemoryStore) cleanupOrphanedRecommenderStatuses(ps *PolicyState) {
	names := recommenderNames(ps.Policy)
	for rName := range ps.RecommenderStatuses {
		if !names[rName] {
			delete(ps.RecommenderStatuses, rName)
		}
	}
}

// dropOrphanedRecommenderMetrics removes the metrics owned by recommenders
// that are no longer in the policy. Only the server can do this: the component
// running a removed recommender never sees it again.
func dropOrphanedRecommenderMetrics(p *pb.Policy) {
	names := recommenderNames(p)
	for rName := range p.GetRecommenderMetrics() {
		if !names[rName] {
			delete(p.GetRecommenderMetrics(), rName)
		}
	}
}

// recommenderNames returns the names of the Scaling recommenders of the policy.
func recommenderNames(p *pb.Policy) map[string]bool {
	names := make(map[string]bool, len(p.GetScaling()))
	for _, r := range p.GetScaling() {
		names[r.GetName()] = true
	}
	return names
}

func (s *MemoryStore) calculateArbitratedRecommendation(ps *PolicyState) {
	policy := ps.Policy

	// Arbitrate the horizontal and vertical recommendations. replicas is nil
	// if no recommender has decided on a number of replicas yet.
	scalingStatuses := s.scalingRecommenderStatuses(ps)
	replicas := s.calculateArbitratedReplicas(ps, scalingStatuses)
	workloadRes, podRes, labelledRes := s.calculateArbitratedResources(ps)

	if replicas == nil && len(workloadRes) == 0 && len(podRes) == 0 && len(labelledRes) == 0 && len(scalingStatuses) == 0 {
		ps.ArbitratedRecommendation = nil
		ps.Explanation = nil
		return
	}

	ps.ArbitratedRecommendation = pb.Recommendation_builder{
		Replicas:                   replicas,
		WorkloadResources:          workloadRes,
		PodContainerResources:      podRes,
		LabelledContainerResources: labelledRes,
	}.Build()
	ps.Explanation = scalingStatuses

	if policy.HasWorkload() && replicas != nil {
		metrics.RecordRecommendation(policy.GetId().GetClusterName(), policy.GetId().GetNamespace(), policy.GetId().GetName(), policy.GetWorkload().GetGroup(), policy.GetWorkload().GetVersion(), policy.GetWorkload().GetKind(), policy.GetWorkload().GetName(), *replicas)
	}
}

type labelledSliceKey struct {
	labelKey   string
	labelValue string
}

type labelledResourceKey struct {
	labelKey      string
	labelValue    string
	containerName string
}

// calculateArbitratedResources combines workload-level, pod-level, and label-keyed
// vertical resource recommendations across all non-dry-run scaling recommenders.
//
// For workload-level recommendations (WorkloadResources):
//   - Recommendations are grouped by "containerName".
//
// For pod-level recommendations (PodResources):
//   - Recommendations are grouped by "podName|containerName".
//
// For label-keyed recommendations (LabelledContainerResources):
//   - Recommendations are grouped by "(labelKey, labelValue, containerName)".
//
// Workload-wide-only recommenders (emitting WorkloadResources without any
// PodResources or LabelledContainerResources, such as VPA) are also arbitrated
// into every pod and label slice so slice-keyed recommenders in the same policy
// do not shadow them.
//
// If multiple recommenders specify resources for the same group, their requests
// and limits are arbitrated by taking the maximum quantity for each resource.
// Recommenders running in "DryRun" mode are excluded from arbitration.
func (s *MemoryStore) calculateArbitratedResources(ps *PolicyState) ([]*pb.ContainerResource, []*pb.PodContainerResource, []*pb.LabelledContainerResource) {
	// Map key: "containerName" -> ContainerResource
	workloadMap := make(map[string]*pb.ContainerResource)
	workloadKeys := []string{}

	// Map key: "containerName" -> ContainerResource from workload-wide-only recommenders.
	workloadOnlyMap := make(map[string]*pb.ContainerResource)
	workloadOnlyKeys := []string{}

	// Map key: "podName|containerName" -> PodContainerResource
	podMap := make(map[string]*pb.PodContainerResource)
	podKeys := []string{} // Maintain insertion order for deterministic outputs
	seenPods := make(map[string]struct{})
	podOrder := []string{}

	// Map key: (labelKey, labelValue, containerName) -> LabelledContainerResource
	labelledMap := make(map[labelledResourceKey]*pb.LabelledContainerResource)
	labelledKeys := []labelledResourceKey{}
	seenSlices := make(map[labelledSliceKey]struct{})
	sliceOrder := []labelledSliceKey{}

	for _, recDef := range ps.Policy.GetScaling() {
		d, ok := ps.RecommenderStatuses[recDef.GetName()]
		if !ok || recDef.GetMode() == "DryRun" {
			continue
		}

		isWorkloadOnly := len(d.GetPodResources()) == 0 && len(d.GetLabelledContainerResources()) == 0

		for _, wr := range d.GetWorkloadResources() {
			if wr == nil {
				continue
			}
			cName := wr.GetContainerName()
			if existing, ok := workloadMap[cName]; !ok {
				workloadMap[cName] = mergeContainerResources(nil, wr)
				workloadKeys = append(workloadKeys, cName)
			} else {
				mergeContainerResources(existing, wr)
			}
			if isWorkloadOnly {
				if existing, ok := workloadOnlyMap[cName]; !ok {
					workloadOnlyMap[cName] = mergeContainerResources(nil, wr)
					workloadOnlyKeys = append(workloadOnlyKeys, cName)
				} else {
					mergeContainerResources(existing, wr)
				}
			}
		}

		for _, pr := range d.GetPodResources() {
			if pr == nil {
				continue
			}
			podName := pr.GetPodName()
			if _, seen := seenPods[podName]; !seen {
				seenPods[podName] = struct{}{}
				podOrder = append(podOrder, podName)
			}
			cName := pr.GetContainerResources().GetContainerName()
			key := fmt.Sprintf("%s|%s", podName, cName)
			if existing, ok := podMap[key]; !ok {
				podMap[key] = pb.PodContainerResource_builder{
					PodName:            new(podName),
					ContainerResources: mergeContainerResources(nil, pr.GetContainerResources()),
				}.Build()
				podKeys = append(podKeys, key)
			} else {
				mergeContainerResources(existing.GetContainerResources(), pr.GetContainerResources())
			}
		}

		for _, lcr := range d.GetLabelledContainerResources() {
			if lcr == nil || !lcr.HasLabel() || lcr.GetLabel().GetKey() == "" {
				continue
			}
			lblKey := lcr.GetLabel().GetKey()
			lblVal := lcr.GetLabel().GetValue()
			sliceKey := labelledSliceKey{labelKey: lblKey, labelValue: lblVal}
			if _, seen := seenSlices[sliceKey]; !seen {
				seenSlices[sliceKey] = struct{}{}
				sliceOrder = append(sliceOrder, sliceKey)
			}
			cName := lcr.GetContainerResources().GetContainerName()
			key := labelledResourceKey{labelKey: lblKey, labelValue: lblVal, containerName: cName}
			if existing, ok := labelledMap[key]; !ok {
				labelledMap[key] = pb.LabelledContainerResource_builder{
					Label: pb.MetricLabel_builder{
						Key:   new(lblKey),
						Value: new(lblVal),
					}.Build(),
					ContainerResources: mergeContainerResources(nil, lcr.GetContainerResources()),
				}.Build()
				labelledKeys = append(labelledKeys, key)
			} else {
				mergeContainerResources(existing.GetContainerResources(), lcr.GetContainerResources())
			}
		}
	}

	// Merge workload-wide-only recommendations into every pod and label slice
	// so controllers selecting slice recommendations still apply them.
	if len(workloadOnlyKeys) > 0 {
		for _, podName := range podOrder {
			for _, cName := range workloadOnlyKeys {
				wr := workloadOnlyMap[cName]
				key := fmt.Sprintf("%s|%s", podName, cName)
				if existing, ok := podMap[key]; !ok {
					podMap[key] = pb.PodContainerResource_builder{
						PodName:            new(podName),
						ContainerResources: mergeContainerResources(nil, wr),
					}.Build()
					podKeys = append(podKeys, key)
				} else {
					mergeContainerResources(existing.GetContainerResources(), wr)
				}
			}
		}
		for _, sliceKey := range sliceOrder {
			for _, cName := range workloadOnlyKeys {
				wr := workloadOnlyMap[cName]
				key := labelledResourceKey{labelKey: sliceKey.labelKey, labelValue: sliceKey.labelValue, containerName: cName}
				if existing, ok := labelledMap[key]; !ok {
					labelledMap[key] = pb.LabelledContainerResource_builder{
						Label: pb.MetricLabel_builder{
							Key:   new(sliceKey.labelKey),
							Value: new(sliceKey.labelValue),
						}.Build(),
						ContainerResources: mergeContainerResources(nil, wr),
					}.Build()
					labelledKeys = append(labelledKeys, key)
				} else {
					mergeContainerResources(existing.GetContainerResources(), wr)
				}
			}
		}
	}

	var arbitratedWorkload []*pb.ContainerResource
	for _, key := range workloadKeys {
		arbitratedWorkload = append(arbitratedWorkload, workloadMap[key])
	}

	var arbitratedPods []*pb.PodContainerResource
	for _, key := range podKeys {
		arbitratedPods = append(arbitratedPods, podMap[key])
	}

	var arbitratedLabelled []*pb.LabelledContainerResource
	for _, key := range labelledKeys {
		arbitratedLabelled = append(arbitratedLabelled, labelledMap[key])
	}

	return arbitratedWorkload, arbitratedPods, arbitratedLabelled
}

// mergeContainerResources merges src's requests and limits into existing
// (taking the maximum quantity per resource), or clones src into a new
// ContainerResource when existing is nil.
func mergeContainerResources(existing, src *pb.ContainerResource) *pb.ContainerResource {
	var cName string
	var reqs, lims map[string]string
	if src != nil {
		cName = src.GetContainerName()
		reqs = src.GetRequests()
		lims = src.GetLimits()
	}
	if existing == nil {
		newReqs := make(map[string]string, len(reqs))
		maps.Copy(newReqs, reqs)
		newLims := make(map[string]string, len(lims))
		maps.Copy(newLims, lims)
		return pb.ContainerResource_builder{
			ContainerName: new(cName),
			Requests:      newReqs,
			Limits:        newLims,
		}.Build()
	}
	if len(reqs) > 0 {
		dst := existing.GetRequests()
		if dst == nil {
			dst = make(map[string]string, len(reqs))
			existing.SetRequests(dst)
		}
		arbitrateResourceMap(dst, reqs)
	}
	if len(lims) > 0 {
		dst := existing.GetLimits()
		if dst == nil {
			dst = make(map[string]string, len(lims))
			existing.SetLimits(dst)
		}
		arbitrateResourceMap(dst, lims)
	}
	return existing
}

func arbitrateResourceMap(dest map[string]string, src map[string]string) {
	if dest == nil || src == nil {
		return
	}
	for resName, srcVal := range src {
		destVal, ok := dest[resName]
		if !ok || destVal == "" {
			dest[resName] = srcVal
			continue
		}

		destQ, err1 := resource.ParseQuantity(destVal)
		srcQ, err2 := resource.ParseQuantity(srcVal)
		if err1 == nil && err2 == nil {
			if destQ.Cmp(srcQ) < 0 {
				dest[resName] = srcVal
			}
		}
	}
}

// scalingRecommenderStatuses returns the status of every scaling recommender
// of the policy that has reported one, in policy order.
func (s *MemoryStore) scalingRecommenderStatuses(ps *PolicyState) []*pb.RecommenderStatus {
	var statuses []*pb.RecommenderStatus
	for _, recDef := range ps.Policy.GetScaling() {
		if d, ok := ps.RecommenderStatuses[recDef.GetName()]; ok {
			statuses = append(statuses, d)
		}
	}
	return statuses
}

// calculateArbitratedReplicas returns the number of replicas arbitrated from
// the given scaling recommender statuses: the highest non-dry-run
// recommendation clamped to the policy's [min, max] range, or nil if no
// recommender has decided yet.
func (s *MemoryStore) calculateArbitratedReplicas(ps *PolicyState, statuses []*pb.RecommenderStatus) *int32 {
	// Modes are defined on the policy, not on the status: index them by name.
	modes := make(map[string]string, len(ps.Policy.GetScaling()))
	for _, recDef := range ps.Policy.GetScaling() {
		modes[recDef.GetName()] = recDef.GetMode()
	}

	var targetReplicas *int32
	for _, d := range statuses {
		// If multiple (non-dry-run) recommendations exist, take the highest.
		if modes[d.GetName()] != "DryRun" && d.HasReplicas() && (targetReplicas == nil || d.GetReplicas() >= *targetReplicas) {
			r := d.GetReplicas()
			targetReplicas = &r
		}
	}

	if targetReplicas == nil {
		return nil
	}

	if ps.Policy.GetMaxReplicas() > 0 {
		*targetReplicas = min(*targetReplicas, ps.Policy.GetMaxReplicas())
	}
	*targetReplicas = max(*targetReplicas, ps.Policy.GetMinReplicas())
	return targetReplicas
}

func (s *MemoryStore) Dump() interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}
