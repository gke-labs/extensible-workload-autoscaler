package store

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/metrics"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podevent"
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
	AddEvents(req *pb.IngestEventsRequest) (int32, error)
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
	// CalculatePolicy recalculates the arbitrated recommendation for a single
	// policy and notifies watchers if changed.
	CalculatePolicy(id *pb.PolicyId)
	CalculateAll()
	// WatchControlMetrics returns a channel delivering the control metrics
	// of the policies of a cluster each time they change. The returned
	// function unwatches.
	WatchControlMetrics(clusterName string) (<-chan ControlMetricEvent, func())
	// WatchArbitratedRecommendations returns a channel delivering the arbitrated
	// recommendation of the policies of a cluster each time it changes. The
	// returned function unwatches.
	WatchArbitratedRecommendations(clusterName string) (<-chan RecommendationEvent, func())
	// ListEvents returns active (non-expired) pod lifecycle events for a policy
	// sorted by (timestamp, id), along with the server's active event retention
	// window. false is returned if the policy is unknown.
	ListEvents(id *pb.PolicyId) ([]*pb.PodEvent, time.Duration, bool)
	// WatchEvents registers a live diff watcher for pod lifecycle events in a
	// cluster and returns the initial chunked snapshot (ending with Synced),
	// the live delta channel, and an unwatch function.
	WatchEvents(clusterName string) ([]PodEventWatchMsg, <-chan PodEventWatchMsg, func())
	// DumpJSON returns a race-free JSON encoding of all policy states,
	// marshaled per shard under each shard's read lock.
	DumpJSON() ([]byte, error)
	// DumpPolicyJSON returns a race-free JSON encoding of a single policy's
	// state, acquiring only its owning shard's read lock.
	DumpPolicyJSON(id *pb.PolicyId) ([]byte, bool, error)
}

type PolicyState struct {
	Policy *pb.Policy
	// Workload maps a pod name to its state.
	Workload                 map[string]*pb.PodState
	Metrics                  *MetricStore
	Events                   *EventStore
	ArbitratedRecommendation *pb.Recommendation
	Explanation              []*pb.RecommenderStatus
	RecommenderStatuses      map[string]*pb.RecommenderStatus
	// ControlMetrics holds the control metrics of the policy as of its last
	// calculation (see calculatePolicyControlMetrics), nil until then.
	ControlMetrics *pb.GetControlMetricsResponse

	// workloadSynced is true once UpdateWorkload has been called at least once.
	workloadSynced bool
	// hydratedAt is when durable histograms were attached to this policy.
	hydratedAt time.Time
}

// hydratedPolicy holds durable state loaded from storage that has not yet been
// fully attached to a live PolicyState (either waiting for xas-controller to
// push the policy or for a recommender to register its owned metrics).
type hydratedPolicy struct {
	metrics       map[metricID]DurableMetricSnapshot
	events        *EventStore
	orphanedSince time.Time
}

type shard struct {
	mu                      sync.RWMutex
	state                   map[policy.ID]*PolicyState
	hydrated                map[policy.ID]*hydratedPolicy
	dirtyVersion            uint64
	lastCheckpointedVersion uint64
}

type MemoryStore struct {
	clock     clock.Clock
	numShards uint32
	shards    []*shard

	retention          RetentionConfig
	lastEventRetention atomic.Int64

	watchersMu    sync.RWMutex
	cmWatchers    map[string]*Watchers[ControlMetricEvent]
	recWatchers   map[string]*Watchers[RecommendationEvent]
	eventWatchers map[string]*EventWatchers
}

// StoreOption configures a MemoryStore at construction time.
type StoreOption func(*MemoryStore)

// WithNumShards sets the number of virtual shards (must be >= 1).
func WithNumShards(n uint32) StoreOption {
	return func(s *MemoryStore) {
		if n >= 1 {
			s.numShards = n
		}
	}
}

// WithRetentionConfig configures reloadable retention bounds.
func WithRetentionConfig(r RetentionConfig) StoreOption {
	return func(s *MemoryStore) {
		if r != nil {
			s.retention = r
		}
	}
}

func NewMemoryStore(opts ...StoreOption) *MemoryStore {
	return NewMemoryStoreWithClock(clock.RealClock{}, opts...)
}

func NewMemoryStoreWithClock(c clock.Clock, opts ...StoreOption) *MemoryStore {
	s := &MemoryStore{
		clock:         c,
		numShards:     DefaultNumShards,
		retention:     defaultRetentionConfig{},
		cmWatchers:    make(map[string]*Watchers[ControlMetricEvent]),
		recWatchers:   make(map[string]*Watchers[RecommendationEvent]),
		eventWatchers: make(map[string]*EventWatchers),
	}
	for _, opt := range opts {
		opt(s)
	}
	s.lastEventRetention.Store(int64(s.eventRetention()))
	s.shards = make([]*shard, s.numShards)
	for i := range s.numShards {
		s.shards[i] = &shard{
			state:    make(map[policy.ID]*PolicyState),
			hydrated: make(map[policy.ID]*hydratedPolicy),
		}
	}
	return s
}

// NumShards returns the number of virtual shards in s.
func (s *MemoryStore) NumShards() uint32 {
	return s.numShards
}

func (s *MemoryStore) shardFor(id policy.ID) *shard {
	return s.shards[VShard(id, s.numShards)]
}

func (s *MemoryStore) orphanRetention() time.Duration {
	if d := s.retention.OrphanRetention(); d > 0 {
		return d
	}
	return DefaultOrphanRetention
}

func (s *MemoryStore) histogramIdleRetention() time.Duration {
	if d := s.retention.HistogramIdleRetention(); d > 0 {
		return d
	}
	return DefaultHistogramIdleRetention
}

func (s *MemoryStore) eventRetention() time.Duration {
	if d := s.retention.EventRetention(); d > 0 {
		return d
	}
	return DefaultEventRetention
}

// WatchControlMetrics implements ServerStore.
func (s *MemoryStore) WatchControlMetrics(clusterName string) (<-chan ControlMetricEvent, func()) {
	s.watchersMu.Lock()
	watchers, ok := s.cmWatchers[clusterName]
	if !ok {
		watchers = NewWatchers(clusterName, ControlMetricEvent.equal)
		s.cmWatchers[clusterName] = watchers
	}
	s.watchersMu.Unlock()

	// Seed any existing calculated ControlMetrics (e.g. hydrated on startup
	// before the first watcher connected). Holding sh.mu.RLock() while calling
	// SeedIfAbsent preserves the shard.mu -> Watchers.mu lock order and
	// prevents racing with DeletePolicy/Forget.
	for _, sh := range s.shards {
		sh.mu.RLock()
		for key, ps := range sh.state {
			if key.Cluster == clusterName && ps.Policy != nil && ps.ControlMetrics != nil {
				watchers.SeedIfAbsent(key, controlMetricEvent(key, ps.ControlMetrics))
			}
		}
		sh.mu.RUnlock()
	}
	return watchers.Watch()
}

// WatchArbitratedRecommendations implements ServerStore.
func (s *MemoryStore) WatchArbitratedRecommendations(clusterName string) (<-chan RecommendationEvent, func()) {
	s.watchersMu.Lock()
	watchers, ok := s.recWatchers[clusterName]
	if !ok {
		watchers = NewWatchers(clusterName, RecommendationEvent.equal)
		s.recWatchers[clusterName] = watchers
	}
	s.watchersMu.Unlock()

	for _, sh := range s.shards {
		sh.mu.RLock()
		for key, ps := range sh.state {
			if key.Cluster == clusterName && ps.Policy != nil && (ps.ArbitratedRecommendation != nil || len(ps.Explanation) > 0) {
				watchers.SeedIfAbsent(key, recommendationEvent(key, ps))
			}
		}
		sh.mu.RUnlock()
	}
	return watchers.Watch()
}

func (s *MemoryStore) getCMWatchers(clusterName string) (*Watchers[ControlMetricEvent], bool) {
	s.watchersMu.RLock()
	w, ok := s.cmWatchers[clusterName]
	s.watchersMu.RUnlock()
	return w, ok
}

func (s *MemoryStore) getRecWatchers(clusterName string) (*Watchers[RecommendationEvent], bool) {
	s.watchersMu.RLock()
	w, ok := s.recWatchers[clusterName]
	s.watchersMu.RUnlock()
	return w, ok
}

func (s *MemoryStore) getEventWatchers(clusterName string) (*EventWatchers, bool) {
	s.watchersMu.RLock()
	w, ok := s.eventWatchers[clusterName]
	s.watchersMu.RUnlock()
	return w, ok
}

// ListEvents implements ServerStore.
func (s *MemoryStore) ListEvents(id *pb.PolicyId) ([]*pb.PodEvent, time.Duration, bool) {
	key := policy.IDFromProto(id)
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	ps, ok := sh.state[key]
	if !ok || ps.Policy == nil {
		return nil, 0, false
	}
	ret := s.eventRetention()
	return ps.Events.Snapshot(s.clock.Now(), ret), ret, true
}

// WatchEvents implements ServerStore.
func (s *MemoryStore) WatchEvents(clusterName string) ([]PodEventWatchMsg, <-chan PodEventWatchMsg, func()) {
	s.watchersMu.Lock()
	watchers, ok := s.eventWatchers[clusterName]
	if !ok {
		watchers = NewEventWatchers()
		s.eventWatchers[clusterName] = watchers
	}
	s.watchersMu.Unlock()

	// Subscribe before scanning shards so no concurrent AddEvents or
	// DeletePolicy can be missed between the initial snapshot and live deltas.
	live, unwatch := watchers.Subscribe()

	now := s.clock.Now()
	ret := s.eventRetention()
	var initial []PodEventWatchMsg
	for _, sh := range s.shards {
		sh.mu.RLock()
		keySet := make(map[policy.ID]struct{}, len(sh.state)+len(sh.hydrated))
		for key, ps := range sh.state {
			if ps.Policy != nil && key.Cluster == clusterName {
				keySet[key] = struct{}{}
			}
		}
		// Include staged hydrated events that have not yet attached to sh.state
		// so reconnecting watchers during server restart do not receive an
		// empty Synced that wipes persisted active OOM floors.
		for key, hp := range sh.hydrated {
			if hp != nil && hp.events.Len() > 0 && key.Cluster == clusterName {
				keySet[key] = struct{}{}
			}
		}
		keys := slices.Collect(maps.Keys(keySet))
		slices.SortFunc(keys, comparePolicyID)
		for _, key := range keys {
			var snap []*pb.PodEvent
			if ps, ok := sh.state[key]; ok && ps.Policy != nil {
				snap = ps.Events.Snapshot(now, ret)
			} else if hp, ok := sh.hydrated[key]; ok && hp != nil {
				snap = hp.events.Snapshot(now, ret)
			}
			if len(snap) > 0 {
				initial = append(initial, chunkPodEventMsgs(key.Proto(), snap, ret)...)
			}
		}
		sh.mu.RUnlock()
	}
	initial = append(initial, PodEventWatchMsg{
		Retention: ret,
		Synced:    true,
	})
	return initial, live, unwatch
}

func (s *MemoryStore) notifyEventsAddedLocked(key policy.ID, events []*pb.PodEvent, retention time.Duration) {
	watchers, ok := s.getEventWatchers(key.Cluster)
	if !ok || len(events) == 0 {
		return
	}
	for _, msg := range chunkPodEventMsgs(key.Proto(), events, retention) {
		watchers.Publish(msg)
	}
}

func (s *MemoryStore) notifyEventPolicyDeletedLocked(key policy.ID, retention time.Duration) {
	watchers, ok := s.getEventWatchers(key.Cluster)
	if !ok {
		return
	}
	watchers.Publish(PodEventWatchMsg{
		Retention:     retention,
		PolicyDeleted: key.Proto(),
	})
}

func (s *MemoryStore) publishEventRetentionIfChanged(eventRet time.Duration) {
	if time.Duration(s.lastEventRetention.Swap(int64(eventRet))) == eventRet {
		return
	}
	s.watchersMu.RLock()
	watchers := slices.Collect(maps.Values(s.eventWatchers))
	s.watchersMu.RUnlock()
	msg := PodEventWatchMsg{Retention: eventRet}
	for _, w := range watchers {
		w.Publish(msg)
	}
}

func (s *MemoryStore) CreatePolicy(clusterName string, p *pb.Policy) (*pb.Policy, error) {
	key := policy.ID{Cluster: clusterName, Namespace: p.GetId().GetNamespace(), Name: p.GetId().GetName()}
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	ps := sh.state[key]
	if ps != nil {
		return nil, ErrPolicyAlreadyExists
	}
	if p.GetEtag() != "" {
		return nil, ErrUnknownEtag
	}
	return s.setPolicyStateLocked(sh, p, ps, key)
}

func (s *MemoryStore) setPolicyStateLocked(sh *shard, p *pb.Policy, ps *PolicyState, key policy.ID) (*pb.Policy, error) {
	created := proto.CloneOf(p)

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
			Events:              NewEventStore(),
			RecommenderStatuses: make(map[string]*pb.RecommenderStatus),
		}
		sh.state[key] = ps
	}
	if ps.Events == nil {
		ps.Events = NewEventStore()
	}
	ps.Policy = created
	ps.ArbitratedRecommendation = nil
	ps.Explanation = nil
	ps.ControlMetrics = nil

	// Attach matching hydrated metrics and events BEFORE CleanupOrphaned so
	// both policy-wide and asynchronously-registered recommender-owned metrics
	// (plus lifecycle events) are preserved across restarts.
	now := s.clock.Now()
	maxIdle := s.histogramIdleRetention()
	eventRet := s.eventRetention()
	hydratedChanged, attachedEvents := s.attachHydratedLocked(sh, key, ps, now, maxIdle, eventRet)

	durableOrphaned := ps.Metrics.CleanupOrphaned(ps.Policy)
	s.cleanupOrphanedRecommenderStatuses(ps)
	if hydratedChanged || durableOrphaned {
		sh.dirtyVersion++
	}
	// Publish attached hydrated events BEFORE ControlMetrics so watchers
	// receive active OOM floors prior to metric recalculation notifications.
	if len(attachedEvents) > 0 {
		s.notifyEventsAddedLocked(key, attachedEvents, eventRet)
	}
	if ps.Metrics.hasData() {
		cm, durableDeleted := calculatePolicyControlMetrics(ps, now, maxIdle, eventRet)
		if ps.Metrics.hasData() {
			ps.ControlMetrics = cm
			s.notifyControlMetricsLocked(key, cm)
		}
		if durableDeleted {
			sh.dirtyVersion++
		}
	}
	if ps.ControlMetrics == nil {
		if watchers, ok := s.getCMWatchers(key.Cluster); ok {
			watchers.Forget(key)
		}
	}

	return created, nil
}

// attachHydratedLocked incrementally attaches staged hydrated metrics and
// events for key into ps and reports whether durable checkpoint state changed
// (e.g. a staged metric was discarded, expired events were dropped, or an
// orphaned_since stamp was cleared), along with any newly attached events.
// Metrics belonging to a recommender in Policy.Scaling whose RecommenderMetrics
// have not yet been registered remain staged in sh.hydrated[key] until the
// recommender pushes its UpdatePolicy or orphan_retention expires.
func (s *MemoryStore) attachHydratedLocked(sh *shard, key policy.ID, ps *PolicyState, now time.Time, maxIdle, eventRet time.Duration) (bool, []*pb.PodEvent) {
	hp, ok := sh.hydrated[key]
	if !ok {
		return false, nil
	}

	changed := !hp.orphanedSince.IsZero()
	hp.orphanedSince = time.Time{}

	var attachedEvents []*pb.PodEvent
	if hp.events != nil {
		for _, evt := range hp.events.Snapshot(now, 0) {
			if ps.Events.Add(evt, now, eventRet) {
				attachedEvents = append(attachedEvents, evt)
			} else {
				changed = true
			}
		}
		hp.events = nil
	}

	recNames := recommenderNames(ps.Policy)
	defs := definedMetrics(ps.Policy)
	registeredOwners := ps.Policy.GetRecommenderMetrics()
	restoredAny := false

	for mid, mSnap := range hp.metrics {
		if mid.owner != "" && !recNames[mid.owner] {
			delete(hp.metrics, mid)
			changed = true
			continue
		}
		if def, ok := defs[mid]; ok {
			if !mSnap.OrphanedSince.IsZero() {
				changed = true
			}
			if proto.Equal(def, mSnap.Definition) {
				if _, alreadyLive := ps.Metrics.Series[mid]; !alreadyLive {
					restored, err := ps.Metrics.RestoreMetric(mSnap, def, now, maxIdle)
					if err != nil {
						slog.Warn("Failed to restore hydrated metric", "policy", key, "metric", mid.name, "owner", mid.owner, "error", err)
						changed = true
					} else {
						if restored > 0 {
							restoredAny = true
							if !ps.workloadSynced {
								ps.hydratedAt = now
							}
						}
						if restored < len(mSnap.Series) {
							changed = true
						}
					}
				} else {
					changed = true
				}
			} else {
				changed = true
			}
			delete(hp.metrics, mid)
			continue
		}
		if mid.owner == "" {
			// Policy-wide metric is no longer defined in this policy.
			delete(hp.metrics, mid)
			changed = true
			continue
		}
		if _, ownerRegistered := registeredOwners[mid.owner]; ownerRegistered {
			// Recommender already registered its metrics and dropped this one.
			delete(hp.metrics, mid)
			changed = true
		}
		// Otherwise keep staged until recommender registers RecommenderMetrics[owner].
	}

	if restoredAny && ps.workloadSynced && ps.Metrics.gcSeriesWithContext(now, ps.Workload, true /* workloadSynced */, ps.hydratedAt, maxIdle) {
		changed = true
	}

	if len(hp.metrics) == 0 {
		delete(sh.hydrated, key)
	}
	return changed, attachedEvents
}

func (s *MemoryStore) UpdatePolicy(clusterName string, allowMissing bool, p *pb.Policy) (*pb.Policy, error) {
	key := policy.ID{Cluster: clusterName, Namespace: p.GetId().GetNamespace(), Name: p.GetId().GetName()}
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	ps := sh.state[key]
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

	return s.setPolicyStateLocked(sh, p, ps, key)
}

func (s *MemoryStore) DeletePolicy(id *pb.PolicyId) error {
	key := policy.IDFromProto(id)
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	ps := sh.state[key]
	hadDurable := ps != nil && (ps.Metrics.HasDurable() || ps.Events.Len() > 0)
	hp, hadHydrated := sh.hydrated[key]
	hadHydratedEvents := hp != nil && hp.events.Len() > 0
	delete(sh.state, key)
	delete(sh.hydrated, key)
	if hadDurable || hadHydrated {
		sh.dirtyVersion++
	}
	if watchers, ok := s.getCMWatchers(key.Cluster); ok {
		watchers.Forget(key)
	}
	if watchers, ok := s.getRecWatchers(key.Cluster); ok {
		watchers.Forget(key)
	}
	if ps != nil || hadHydratedEvents {
		s.notifyEventPolicyDeletedLocked(key, s.eventRetention())
	}
	return nil
}

func (s *MemoryStore) GetPolicy(id *pb.PolicyId) *pb.Policy {
	key := policy.IDFromProto(id)
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	ps, ok := sh.state[key]
	if !ok || ps.Policy == nil {
		return nil
	}
	return ps.Policy
}

func (s *MemoryStore) ListPolicies(clusterName string) []*pb.Policy {
	var policies []*pb.Policy
	for _, sh := range s.shards {
		sh.mu.RLock()
		for key, ps := range sh.state {
			if ps.Policy == nil {
				continue
			}
			if clusterName != "" && key.Cluster != clusterName {
				continue
			}
			policies = append(policies, ps.Policy)
		}
		sh.mu.RUnlock()
	}
	return policies
}

func (s *MemoryStore) GetWorkload(id *pb.PolicyId) (*pb.Workload, bool) {
	key := policy.IDFromProto(id)
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	ps, ok := sh.state[key]
	if !ok || ps.Policy == nil {
		return nil, false
	}
	workload := pb.Workload_builder{Pods: make([]*pb.PodState, 0, len(ps.Workload))}.Build()
	for _, name := range slices.Sorted(maps.Keys(ps.Workload)) {
		workload.SetPods(append(workload.GetPods(), proto.CloneOf(ps.Workload[name])))
	}
	return workload, true
}

func (s *MemoryStore) UpdateWorkload(req *pb.UpdateWorkloadRequest) error {
	key := policy.IDFromProto(req.GetId())
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	ps, ok := sh.state[key]
	if !ok || ps.Policy == nil {
		return ErrUnknownPolicy
	}

	newWorkload := make(map[string]*pb.PodState)
	for _, p := range req.GetWorkload().GetPods() {
		newWorkload[p.GetName()] = p
	}
	ps.Workload = newWorkload
	wasSynced := ps.workloadSynced
	ps.workloadSynced = true
	now := s.clock.Now()
	maxIdle := s.histogramIdleRetention()
	if !wasSynced && ps.Metrics.hasData() {
		cm, durableDeleted := calculatePolicyControlMetrics(ps, now, maxIdle, s.eventRetention())
		if ps.Metrics.hasData() || ps.ControlMetrics != nil {
			ps.ControlMetrics = cm
			s.notifyControlMetricsLocked(key, cm)
		}
		if durableDeleted {
			sh.dirtyVersion++
		}
		return nil
	}
	anyDeleted, durableDeleted := ps.Metrics.gcSeriesDetailed(now, ps.Workload, ps.workloadSynced, ps.hydratedAt, maxIdle)
	if durableDeleted {
		sh.dirtyVersion++
	}
	if anyDeleted && ps.ControlMetrics != nil {
		cm := computePolicyControlMetrics(ps, now)
		ps.ControlMetrics = cm
		s.notifyControlMetricsLocked(key, cm)
	}
	return nil
}

func (s *MemoryStore) AddBatch(req *pb.IngestMetricsRequest) error {
	now := s.clock.Now()
	maxIdle := s.histogramIdleRetention()
	eventRet := s.eventRetention()

	for _, pBatch := range req.GetPolicyMetrics() {
		key := policy.ID{Cluster: req.GetClusterName(), Namespace: pBatch.GetNamespace(), Name: pBatch.GetName()}
		sh := s.shardFor(key)
		if err := s.addPolicyBatch(sh, key, pBatch, req.GetTimestamp().AsTime(), now, maxIdle, eventRet); err != nil {
			return err
		}
	}
	return nil
}

func (s *MemoryStore) addPolicyBatch(sh *shard, key policy.ID, pBatch *pb.PolicyMetricBatch, ingestTime, now time.Time, maxIdle, eventRet time.Duration) error {
	sh.mu.Lock()
	defer sh.mu.Unlock()

	ps, ok := sh.state[key]
	if !ok || ps.Policy == nil {
		return fmt.Errorf("%w: %v", ErrUnknownPolicy, key)
	}

	durableDirty, err := ps.Metrics.ingestMetricsTrackDurable(ps.Policy, ps.Workload, pBatch.GetBatches(), ingestTime)
	if err != nil {
		if durableDirty {
			sh.dirtyVersion++
		}
		return err
	}
	cm, durableDeleted := calculatePolicyControlMetrics(ps, now, maxIdle, eventRet)
	ps.ControlMetrics = cm
	if durableDirty || durableDeleted {
		sh.dirtyVersion++
	}

	s.notifyControlMetricsLocked(key, cm)
	return nil
}

// AddEvents records pod lifecycle events for each policy batch, coalescing to
// the latest event per (pod_name, container_name, event_type), bumping
// dirtyVersion when stored events change, and publishing newly accepted deltas
// to WatchEvents subscribers.
//
// All events are validated before mutating any shard. If one policy in a
// multi-policy batch is unknown, remaining live policies are still processed
// and ErrUnknownPolicy is returned alongside the accepted count.
func (s *MemoryStore) AddEvents(req *pb.IngestEventsRequest) (int32, error) {
	for _, pBatch := range req.GetPolicyEvents() {
		for _, evt := range pBatch.GetEvents() {
			if err := ValidatePodEvent(evt); err != nil {
				return 0, err
			}
		}
	}

	now := s.clock.Now()
	eventRet := s.eventRetention()

	var totalAccepted int32
	var errs []error
	for _, pBatch := range req.GetPolicyEvents() {
		key := policy.ID{Cluster: req.GetClusterName(), Namespace: pBatch.GetNamespace(), Name: pBatch.GetName()}
		sh := s.shardFor(key)
		accepted, err := s.addPolicyEvents(sh, key, pBatch.GetEvents(), now, eventRet)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		totalAccepted += accepted
	}
	return totalAccepted, errors.Join(errs...)
}

func (s *MemoryStore) addPolicyEvents(sh *shard, key policy.ID, events []*pb.PodEvent, now time.Time, eventRet time.Duration) (int32, error) {
	sh.mu.Lock()
	defer sh.mu.Unlock()

	ps, ok := sh.state[key]
	if !ok || ps.Policy == nil {
		return 0, fmt.Errorf("%w: %v", ErrUnknownPolicy, key)
	}
	if ps.Events == nil {
		ps.Events = NewEventStore()
	}

	// Prune expired events upfront so incoming additions never pay overflow
	// scans against expired entries.
	eventsExpired := ps.Events.GC(now, eventRet)

	var acceptedBySlot map[podevent.SlotKey]*pb.PodEvent
	for _, evt := range events {
		if ps.Events.Add(evt, now, eventRet) {
			if acceptedBySlot == nil {
				acceptedBySlot = make(map[podevent.SlotKey]*pb.PodEvent)
			}
			acceptedBySlot[podevent.SlotKeyFor(evt)] = proto.CloneOf(evt)
		}
	}
	if len(acceptedBySlot) == 0 && !eventsExpired {
		return 0, nil
	}

	sh.dirtyVersion++
	// Filter out any event accepted early in the batch that was later evicted
	// by overflow within the same batch so accepted count and watchers match store state.
	var liveAccepted []*pb.PodEvent
	for slot, evt := range acceptedBySlot {
		if stored := ps.Events.get(slot); stored != nil && stored.GetId() == evt.GetId() {
			liveAccepted = append(liveAccepted, evt)
		}
	}
	if len(liveAccepted) > 0 {
		podevent.Sort(liveAccepted)
		s.notifyEventsAddedLocked(key, liveAccepted, eventRet)
	}
	return int32(len(liveAccepted)), nil
}

func controlMetricEvent(key policy.ID, res *pb.GetControlMetricsResponse) ControlMetricEvent {
	return ControlMetricEvent{
		ID:                        key.Proto(),
		ReadyReplicas:             res.GetReadyReplicas(),
		ControlMetrics:            res.GetControlMetrics(),
		RecommenderControlMetrics: res.GetRecommenderControlMetrics(),
	}
}

func (s *MemoryStore) notifyControlMetricsLocked(key policy.ID, res *pb.GetControlMetricsResponse) {
	watchers, watchersOk := s.getCMWatchers(key.Cluster)
	if !watchersOk || watchers.Throttled(key) {
		return
	}
	watchers.Notify(key, controlMetricEvent(key, res))
}

func (s *MemoryStore) UpdateRecommenderState(req *pb.UpdateRecommenderStateRequest) error {
	key := policy.IDFromProto(req.GetId())
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	ps, ok := sh.state[key]
	if !ok || ps.Policy == nil {
		return ErrUnknownPolicy
	}

	if !req.HasRecommendation() {
		delete(ps.RecommenderStatuses, req.GetRecommenderName())
		s.calculateArbitratedRecommendation(ps)
		s.notifyRecommendationLocked(key, ps)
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
	s.notifyRecommendationLocked(key, ps)
	return nil
}

func (s *MemoryStore) updateRecommenderStatus(ps *PolicyState, name string, status *pb.RecommenderStatus) error {
	if ps.RecommenderStatuses == nil {
		ps.RecommenderStatuses = make(map[string]*pb.RecommenderStatus)
	}
	ps.RecommenderStatuses[name] = status
	return nil
}

// notifyRecommendationLocked notifies the recommendation watchers of a policy's
// cluster of its current arbitrated recommendation, unless the cluster has
// never been watched or the policy is throttled. The caller must hold the
// owning shard lock.
func (s *MemoryStore) notifyRecommendationLocked(key policy.ID, ps *PolicyState) {
	watchers, ok := s.getRecWatchers(key.Cluster)
	if !ok || watchers.Throttled(key) {
		return
	}
	watchers.Notify(key, recommendationEvent(key, ps))
}

// recommendationEvent returns the event reporting the current arbitrated
// recommendation of a policy: what GetArbitratedRecommendation returns. The caller must
// hold the owning shard lock.
func recommendationEvent(key policy.ID, ps *PolicyState) RecommendationEvent {
	return RecommendationEvent{
		ID:             key.Proto(),
		Recommendation: ps.ArbitratedRecommendation,
		Explanation:    ps.Explanation,
		MetricStatuses: metricStatuses(ps),
	}
}

func (s *MemoryStore) GetArbitratedRecommendation(id *pb.PolicyId) (*pb.ArbitratedRecommendation, bool) {
	key := policy.IDFromProto(id)
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	ps, ok := sh.state[key]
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
// The caller must hold the owning shard lock.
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
	key := policy.IDFromProto(id)
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	ps, ok := sh.state[key]
	if !ok || ps.ControlMetrics == nil {
		return nil, false
	}
	return ps.ControlMetrics, true
}

func (s *MemoryStore) CalculatePolicy(id *pb.PolicyId) {
	key := policy.IDFromProto(id)
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	ps, ok := sh.state[key]
	if !ok || ps.Policy == nil {
		return
	}
	s.calculateArbitratedRecommendation(ps)
	s.notifyRecommendationLocked(key, ps)
}

func (s *MemoryStore) CalculateAll() {
	now := s.clock.Now()
	maxIdle := s.histogramIdleRetention()
	eventRet := s.eventRetention()
	s.publishEventRetentionIfChanged(eventRet)
	for _, sh := range s.shards {
		sh.mu.Lock()
		for key, ps := range sh.state {
			if ps.Policy == nil {
				continue
			}
			if ps.Events.GC(now, eventRet) {
				sh.dirtyVersion++
			}
			anyDeleted, durableDeleted := ps.Metrics.gcSeriesDetailed(now, ps.Workload, ps.workloadSynced, ps.hydratedAt, maxIdle)
			if durableDeleted {
				sh.dirtyVersion++
			}
			if anyDeleted && ps.ControlMetrics != nil {
				cm := computePolicyControlMetrics(ps, now)
				ps.ControlMetrics = cm
				s.notifyControlMetricsLocked(key, cm)
			}
			s.calculateArbitratedRecommendation(ps)
			s.notifyRecommendationLocked(key, ps)
		}
		sh.mu.Unlock()
	}
}

// calculatePolicyControlMetrics garbage-collects expired series and events in
// ps and aggregates the policy's metrics as of now. It returns the policy-wide
// control metrics, per-recommender control metrics (none if the policy defines
// none), workload state (calculation time and ready replicas), and whether any
// durable decaying histogram or event was deleted during GC. The caller must
// hold the owning shard's write lock.
func calculatePolicyControlMetrics(ps *PolicyState, now time.Time, maxHistogramIdle, eventRetention time.Duration) (*pb.GetControlMetricsResponse, bool) {
	durableDeleted := ps.Metrics.gcSeriesWithContext(now, ps.Workload, ps.workloadSynced, ps.hydratedAt, maxHistogramIdle)
	if ps.Events.GC(now, eventRetention) {
		durableDeleted = true
	}
	return computePolicyControlMetrics(ps, now), durableDeleted
}

func computePolicyControlMetrics(ps *PolicyState, now time.Time) *pb.GetControlMetricsResponse {
	policy := ps.Policy
	workload := ps.Workload
	cm := ps.Metrics.calculateMetrics(policy.GetMetrics(), workload, now)

	// Process metrics owned by a recommender the same way.
	var rcm map[string]*pb.ControlMetrics
	if len(policy.GetRecommenderMetrics()) > 0 {
		rcm = make(map[string]*pb.ControlMetrics, len(policy.GetRecommenderMetrics()))
		for name, defs := range policy.GetRecommenderMetrics() {
			rcm[name] = ps.Metrics.calculateMetrics(defs.GetDefinitions(), workload, now)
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
	out := make(map[policy.ID]*PolicyState)
	for _, sh := range s.shards {
		sh.mu.RLock()
		maps.Copy(out, sh.state)
		sh.mu.RUnlock()
	}
	return out
}

// DumpJSON returns a race-free indented JSON rendering of all policy states by
// marshaling each PolicyState while holding its owning shard's read lock.
func (s *MemoryStore) DumpJSON() ([]byte, error) {
	raw := make(map[policy.ID]json.RawMessage)
	for _, sh := range s.shards {
		sh.mu.RLock()
		for key, ps := range sh.state {
			b, err := json.Marshal(ps)
			if err != nil {
				sh.mu.RUnlock()
				return nil, fmt.Errorf("marshaling policy %s: %w", key, err)
			}
			raw[key] = json.RawMessage(b)
		}
		sh.mu.RUnlock()
	}
	return json.MarshalIndent(raw, "", "  ")
}

// DumpPolicyJSON returns a race-free indented JSON rendering of a single
// policy's state, acquiring only its owning virtual shard's read lock.
func (s *MemoryStore) DumpPolicyJSON(id *pb.PolicyId) ([]byte, bool, error) {
	key := policy.IDFromProto(id)
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	ps, ok := sh.state[key]
	if !ok || ps == nil || ps.Policy == nil {
		return nil, false, nil
	}
	b, err := json.MarshalIndent(ps, "", "  ")
	if err != nil {
		return nil, false, fmt.Errorf("marshaling policy %s: %w", key, err)
	}
	return b, true, nil
}

func durableMetricExpired(m DurableMetricSnapshot, now time.Time, maxIdle time.Duration) bool {
	for _, ss := range m.Series {
		if ss.Histogram != nil && !ss.Histogram.IsExpired(now, maxIdle) {
			return false
		}
	}
	return true
}

func shardNeedsMaintenanceLocked(sh *shard, now time.Time, orphanRetention, maxHistogramIdle, eventRetention time.Duration) bool {
	for _, ps := range sh.state {
		if ps != nil && ps.Events.HasExpired(now, eventRetention) {
			return true
		}
	}
	for key, hp := range sh.hydrated {
		if _, isLive := sh.state[key]; !isLive {
			if hp.orphanedSince.IsZero() || now.Sub(hp.orphanedSince) > orphanRetention {
				return true
			}
		}
		hasEvents := hp.events.Len() > 0
		if len(hp.metrics) == 0 && !hasEvents {
			return true
		}
		if hp.events.HasExpired(now, eventRetention) {
			return true
		}
		for _, mSnap := range hp.metrics {
			if mSnap.OrphanedSince.IsZero() || now.Sub(mSnap.OrphanedSince) > orphanRetention || durableMetricExpired(mSnap, now, maxHistogramIdle) {
				return true
			}
		}
	}
	return false
}

func (s *MemoryStore) maintainShardLocked(sh *shard, now time.Time, orphanRetention, maxHistogramIdle, eventRetention time.Duration) {
	for _, ps := range sh.state {
		if ps != nil && ps.Events.GC(now, eventRetention) {
			sh.dirtyVersion++
		}
	}
	for key, hp := range sh.hydrated {
		if _, isLive := sh.state[key]; !isLive {
			if hp.orphanedSince.IsZero() {
				hp.orphanedSince = now
				sh.dirtyVersion++
			} else if now.Sub(hp.orphanedSince) > orphanRetention {
				hadEvents := hp.events.Len() > 0
				delete(sh.hydrated, key)
				sh.dirtyVersion++
				if hadEvents {
					s.notifyEventPolicyDeletedLocked(key, eventRetention)
				}
				continue
			}
		}
		if hp.events != nil && hp.events.GC(now, eventRetention) {
			sh.dirtyVersion++
		}
		for mid, mSnap := range hp.metrics {
			if (!mSnap.OrphanedSince.IsZero() && now.Sub(mSnap.OrphanedSince) > orphanRetention) || durableMetricExpired(mSnap, now, maxHistogramIdle) {
				delete(hp.metrics, mid)
				sh.dirtyVersion++
				continue
			}
			if mSnap.OrphanedSince.IsZero() {
				mSnap.OrphanedSince = now
				hp.metrics[mid] = mSnap
				sh.dirtyVersion++
			}
		}
		if len(hp.metrics) == 0 && hp.events.Len() == 0 {
			delete(sh.hydrated, key)
			sh.dirtyVersion++
		}
	}
}

// ShouldCheckpoint reports whether vshardID has uncheckpointed durable
// mutations, expired live events, or unattached hydrated entries needing
// orphan stamping or expiry pruning.
func (s *MemoryStore) ShouldCheckpoint(vshardID uint32) bool {
	sh := s.shards[vshardID]
	now := s.clock.Now()
	orphanRetention := s.orphanRetention()
	maxHistogramIdle := s.histogramIdleRetention()
	eventRetention := s.eventRetention()

	sh.mu.RLock()
	defer sh.mu.RUnlock()
	if sh.dirtyVersion > sh.lastCheckpointedVersion {
		return true
	}
	return shardNeedsMaintenanceLocked(sh, now, orphanRetention, maxHistogramIdle, eventRetention)
}

// SnapshotShard produces a deep-copied durable snapshot of vshardID for
// off-lock serialization and upload. It prunes expired live/hydrated events
// and stamps orphanedSince on unattached hydrated entries atomically under the
// shard write lock only when maintenance is needed; steady-state snapshots run
// purely under the read lock.
func (s *MemoryStore) SnapshotShard(vshardID uint32) *DurableVShardSnapshot {
	sh := s.shards[vshardID]
	now := s.clock.Now()
	orphanRetention := s.orphanRetention()
	maxHistogramIdle := s.histogramIdleRetention()
	eventRetention := s.eventRetention()

	sh.mu.RLock()
	if !shardNeedsMaintenanceLocked(sh, now, orphanRetention, maxHistogramIdle, eventRetention) {
		snap := snapshotShardLocked(sh, vshardID, now, maxHistogramIdle, eventRetention)
		sh.mu.RUnlock()
		return snap
	}
	sh.mu.RUnlock()

	sh.mu.Lock()
	defer sh.mu.Unlock()
	now = s.clock.Now()
	s.maintainShardLocked(sh, now, orphanRetention, maxHistogramIdle, eventRetention)
	return snapshotShardLocked(sh, vshardID, now, maxHistogramIdle, eventRetention)
}

func snapshotShardLocked(sh *shard, vshardID uint32, now time.Time, maxHistogramIdle, eventRetention time.Duration) *DurableVShardSnapshot {
	snap := &DurableVShardSnapshot{
		VShardID:     vshardID,
		DirtyVersion: sh.dirtyVersion,
		CreatedAt:    now,
	}

	// Collect all keys from live state and unattached hydrated state in sorted order.
	keySet := make(map[policy.ID]struct{}, len(sh.state)+len(sh.hydrated))
	for k := range sh.state {
		keySet[k] = struct{}{}
	}
	for k := range sh.hydrated {
		keySet[k] = struct{}{}
	}
	keys := slices.Collect(maps.Keys(keySet))
	slices.SortFunc(keys, comparePolicyID)

	for _, key := range keys {
		ps, isLive := sh.state[key]
		hp, hasHP := sh.hydrated[key]

		var polSnap DurablePolicySnapshot
		polSnap.ID = key

		if isLive && ps != nil {
			polSnap.Metrics = ps.Metrics.SnapshotDurable(now, ps.Workload, ps.workloadSynced, ps.hydratedAt, maxHistogramIdle)
			polSnap.Events = ps.Events.Snapshot(now, eventRetention)
			if hasHP {
				// Merge still-staged recommender-owned metrics so a double
				// restart before recommenders reconnect preserves them.
				polSnap.Metrics = append(polSnap.Metrics, cloneHydratedMetrics(hp.metrics, now, maxHistogramIdle)...)
				slices.SortFunc(polSnap.Metrics, func(a, b DurableMetricSnapshot) int {
					if c := cmp.Compare(a.Owner, b.Owner); c != 0 {
						return c
					}
					return cmp.Compare(a.Name, b.Name)
				})
			}
		} else if hasHP {
			polSnap.OrphanedSince = hp.orphanedSince
			polSnap.Metrics = cloneHydratedMetrics(hp.metrics, now, maxHistogramIdle)
			polSnap.Events = hp.events.Snapshot(now, eventRetention)
		}

		if len(polSnap.Metrics) > 0 || len(polSnap.Events) > 0 {
			snap.Policies = append(snap.Policies, polSnap)
		}
	}
	return snap
}

func cloneHydratedMetrics(m map[metricID]DurableMetricSnapshot, now time.Time, maxIdle time.Duration) []DurableMetricSnapshot {
	if len(m) == 0 {
		return nil
	}
	ids := slices.Collect(maps.Keys(m))
	slices.SortFunc(ids, func(a, b metricID) int {
		if c := cmp.Compare(a.owner, b.owner); c != 0 {
			return c
		}
		return cmp.Compare(a.name, b.name)
	})
	var out []DurableMetricSnapshot
	for _, id := range ids {
		orig := m[id]
		cp := DurableMetricSnapshot{
			Name:          orig.Name,
			Owner:         orig.Owner,
			Definition:    proto.CloneOf(orig.Definition),
			ResourceName:  orig.ResourceName,
			SampleType:    orig.SampleType,
			OrphanedSince: orig.OrphanedSince,
		}
		for _, ss := range orig.Series {
			if ss.Histogram == nil || ss.Histogram.IsExpired(now, maxIdle) {
				continue
			}
			cp.Series = append(cp.Series, DurableSeriesSnapshot{
				Labels:           maps.Clone(ss.Labels),
				LastRawTimestamp: ss.LastRawTimestamp,
				LastRawWindow:    ss.LastRawWindow,
				LastIngested:     ss.LastIngested,
				Histogram:        ss.Histogram.Clone(),
			})
		}
		if len(cp.Series) > 0 {
			out = append(out, cp)
		}
	}
	return out
}

// MarkCheckpointed advances vshardID's checkpoint watermark after a checkpoint
// write succeeds.
func (s *MemoryStore) MarkCheckpointed(vshardID uint32, dirtyVersion uint64) {
	sh := s.shards[vshardID]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if dirtyVersion > sh.lastCheckpointedVersion {
		sh.lastCheckpointedVersion = dirtyVersion
	}
}

// RestoreShard stages recovered durable state into vshardID before serving
// traffic. Any expired or misplaced entries are dropped and mark the shard
// dirty so the next checkpoint rewrites storage cleanly.
func (s *MemoryStore) RestoreShard(vshardID uint32, policies []DurablePolicySnapshot) RestoreStats {
	sh := s.shards[vshardID]
	now := s.clock.Now()
	orphanRetention := s.orphanRetention()
	maxIdle := s.histogramIdleRetention()
	eventRet := s.eventRetention()

	sh.mu.Lock()
	defer sh.mu.Unlock()

	var stats RestoreStats
	dropped := false
	for _, pol := range policies {
		if got := VShard(pol.ID, s.numShards); got != vshardID {
			slog.Warn("Ignoring hydrated policy belonging to another vshard", "policy", pol.ID, "gotVShard", got, "wantVShard", vshardID)
			dropped = true
			continue
		}
		if !pol.OrphanedSince.IsZero() && now.Sub(pol.OrphanedSince) > orphanRetention {
			dropped = true
			continue
		}
		hp := &hydratedPolicy{
			metrics:       make(map[metricID]DurableMetricSnapshot),
			orphanedSince: pol.OrphanedSince,
		}
		for _, m := range pol.Metrics {
			if !m.OrphanedSince.IsZero() && now.Sub(m.OrphanedSince) > orphanRetention {
				dropped = true
				continue
			}
			mid := metricID{name: m.Name, owner: m.Owner}
			if len(m.Series) > 0 {
				var valid []DurableSeriesSnapshot
				for _, ss := range m.Series {
					if ss.Histogram != nil && !ss.Histogram.IsExpired(now, maxIdle) {
						valid = append(valid, ss)
					} else {
						dropped = true
					}
				}
				if len(valid) > 0 {
					m.Series = valid
					hp.metrics[mid] = m
					stats.Histograms += len(valid)
				}
			} else {
				dropped = true
			}
		}
		if len(pol.Events) > 0 {
			es := NewEventStore()
			restored, evDropped := es.Restore(pol.Events, now, eventRet)
			if evDropped {
				dropped = true
			}
			if restored > 0 {
				hp.events = es
				stats.Events += restored
			}
		}

		if len(hp.metrics) > 0 || hp.events.Len() > 0 {
			sh.hydrated[pol.ID] = hp
			stats.Policies++
		} else {
			dropped = true
		}
	}
	if dropped {
		sh.dirtyVersion++
	}
	return stats
}

func comparePolicyID(a, b policy.ID) int {
	if c := cmp.Compare(a.Cluster, b.Cluster); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Namespace, b.Namespace); c != 0 {
		return c
	}
	return cmp.Compare(a.Name, b.Name)
}
