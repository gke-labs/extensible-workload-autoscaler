package engine

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/cron"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/daemonset"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/engine/watchclient"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/linear"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/perpodvertical"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/vpa"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	xasgrpc "github.com/gke-labs/extensible-workload-autoscaler/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
	listers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

type Recommender interface {
	// Recommend returns the recommendation of a recommender, given the
	// policy-wide metrics, the metrics it owns (nil if it owns none), the
	// number of ready replicas the metrics were calculated against, the
	// workload's pods with their current requests (e.g. to only resize the
	// pods that need it), and the policy's target workload reference (may be
	// nil). Returns nil if the recommender has no recommendation.
	Recommend(def *pb.RecommenderDefinition, metrics, ownedMetrics *pb.ControlMetrics, readyReplicas int32, workload *pb.Workload, workloadRef *pb.WorkloadRef) *pb.Recommendation
}

// EventRecommender is an optional interface for recommenders that consume pod
// lifecycle events (e.g. OOMKills) in addition to control metrics.
// Recommenders that do not implement it are unaffected by WatchEvents updates.
type EventRecommender interface {
	RecommendWithEvents(def *pb.RecommenderDefinition, metrics, ownedMetrics *pb.ControlMetrics, readyReplicas int32, workload *pb.Workload, workloadRef *pb.WorkloadRef, events []*pb.PodEvent) *pb.Recommendation
}

// PeriodicRecommender as an interface for recommenders that need to periodically
// provide recommendations, even in the absence of new control metrics.
type PeriodicRecommender interface {
	// PeriodicRecommend returns a recommendation without a need for any
	// control metric. Returns nil if the recommender has no recommendation.
	PeriodicRecommend(def *pb.RecommenderDefinition) *pb.Recommendation
}

// VPA, PerPodVertical, and DaemonSet own the metrics the user doesn't configure.
var _ MetricsOwner = (*vpa.VPARecommender)(nil)
var _ MetricsOwner = (*perpodvertical.PerPodVerticalRecommender)(nil)
var _ MetricsOwner = (*daemonset.Recommender)(nil)

// PerPodVertical and DaemonSet consume pod lifecycle events (OOMKills).
var _ EventRecommender = (*perpodvertical.PerPodVerticalRecommender)(nil)
var _ EventRecommender = (*daemonset.Recommender)(nil)

// The Cron recommender runs periodically without needing control metrics.
var _ PeriodicRecommender = (*cron.Recommender)(nil)

// Config is the configuration the engine reads on each use, so that it picks
// up reloads.
type Config interface {
	// TickInterval is how often the engine re-lists the policies and runs the
	// periodic recommenders.
	TickInterval() time.Duration
}

type clearReason uint8

const (
	clearReasonPolicyEdit clearReason = iota + 1
	clearReasonError
)

type Engine struct {
	cfg                 Config
	clock               clock.Clock
	grpcConn            *grpc.ClientConn
	client              pb.XASServerClient
	state               State
	lastMetrics         map[policy.ID]*pb.ControlMetricsEvent
	events              *eventCache
	eventsWatching      bool
	pendingEventSync    map[policy.ID]struct{}
	pendingEventReeval  map[policy.ID]struct{}
	pendingMetricReeval map[policy.ID]struct{}
	// lastPolicies remembers the last synced Policy per listed ID across
	// transient fetchWorkload failures so policy/metric edits are never lost.
	lastPolicies map[policy.ID]*pb.Policy
	// pendingStatusClears tracks recommenders whose previous RecommenderStatus
	// on xas-server must be cleared (Recommendation: nil) if no fresh
	// recommendation replaces it — covering both recovered OwnedMetrics
	// validation errors and policy/metric edits that wipe ControlMetrics.
	pendingStatusClears    map[policy.ID]map[string]clearReason
	recommenderClassLister listers.RecommenderClassLister
	// recommenders holds the implementation backing each RecommenderClass type
	// this binary supports, keyed by type (e.g. "Linear").
	recommenders map[string]Recommender

	clusterName string
}

func NewEngine(cfg Config, recommenderClassLister listers.RecommenderClassLister, serverAddress, clusterName string) *Engine {
	conn, err := grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		slog.Error("did not connect", "error", err)
		os.Exit(1)
	}
	client := pb.NewXASServerClient(conn)

	return &Engine{
		cfg:                    cfg,
		clock:                  clock.RealClock{},
		grpcConn:               conn,
		client:                 client,
		state:                  make(State),
		lastMetrics:            make(map[policy.ID]*pb.ControlMetricsEvent),
		events:                 newEventCache(),
		recommenderClassLister: recommenderClassLister,
		recommenders: map[string]Recommender{
			"Linear":         &linear.LinearRecommender{},
			"Cron":           &cron.Recommender{},
			"VPA":            &vpa.VPARecommender{},
			"PerPodVertical": &perpodvertical.PerPodVerticalRecommender{},
			"DaemonSet":      &daemonset.Recommender{},
		},
		clusterName: clusterName,
	}
}

func (e *Engine) now() time.Time {
	if e.clock != nil {
		return e.clock.Now()
	}
	return time.Now()
}

func (e *Engine) eventCache() *eventCache {
	if e.events == nil {
		e.events = newEventCache()
	}
	return e.events
}

func (e *Engine) hasEventRecommenders() bool {
	for _, rec := range e.recommenders {
		if _, ok := rec.(EventRecommender); ok {
			return true
		}
	}
	return false
}

func (e *Engine) Run(ctx context.Context) {
	defer e.grpcConn.Close()
	// A timer re-armed after each tick, rather than a ticker, so that a
	// reloaded interval takes effect.
	timer := time.NewTimer(e.cfg.TickInterval())
	defer timer.Stop()

	// Mark eventsWatching before the initial Tick so hydrated metrics fetched
	// during startup defer EventRecommenders until WatchEvents Synced arrives.
	watchingEvents := e.hasEventRecommenders()
	if watchingEvents {
		e.eventsWatching = true
	}

	// Learn the policies before watching their metrics and events.
	e.Tick(ctx)

	ch := make(chan *pb.ControlMetricsEvent, 100)
	cmc := watchclient.NewControlMetricsClient(e.grpcConn, e.clusterName)
	go cmc.Run(ctx, ch)

	var evCh chan watchclient.EventWatchMessage
	if watchingEvents {
		evCh = make(chan watchclient.EventWatchMessage, 100)
		ec := watchclient.NewEventsClient(e.grpcConn, e.clusterName)
		go ec.Run(ctx, evCh)
	}

	for {
		select {
		case metric := <-ch:
			e.handleControlMetricsUpdate(ctx, metric)
		case evMsg := <-evCh:
			e.handleEventsUpdate(ctx, evMsg)
		case <-timer.C:
			e.Tick(ctx)
			timer.Reset(e.cfg.TickInterval())
		case <-ctx.Done():
			return
		}
	}
}

// handleControlMetricsUpdate runs the recommenders of a policy on its new
// control metrics and pushes their recommendations. Updates for policies the
// engine does not know about (see Tick) are dropped.
func (e *Engine) handleControlMetricsUpdate(ctx context.Context, metric *pb.ControlMetricsEvent) {
	id := policy.IDFromProto(metric.GetId())
	if id.Cluster != e.clusterName {
		slog.Error("Received metrics from another cluster", "unexpected_cluster_name", id.Cluster)
		return
	}
	ps, ok := e.state[id]
	if !ok {
		slog.Debug("Ignoring the metrics of an unknown policy", "policy", metric.GetId().GetName())
		return
	}
	if e.lastMetrics == nil {
		e.lastMetrics = make(map[policy.ID]*pb.ControlMetricsEvent)
	}
	e.lastMetrics[id] = metric

	pol, workload := ps.policy, ps.workload
	var events []*pb.PodEvent
	eventsLoaded := false

	// Call each recommender to get their recommendation.
	var recommendations []namedRecommendation
	for _, def := range pol.GetScaling() {
		recName := def.GetName()
		if ps.invalidRecommenders[recName] {
			continue
		}
		rec, err := e.recommenderFor(def.GetRecommender())
		if err != nil {
			slog.Warn("RecommenderClass not found for policy", "recommender", def.GetRecommender(), "policy", pol.GetId().GetName(), "error", err)
			continue
		}
		// Recommenders that own no metric have no entry: ownedMetrics is nil.
		ownedMetrics := metric.GetRecommenderControlMetrics()[recName]
		var v *pb.Recommendation
		if er, ok := rec.(EventRecommender); ok {
			if e.eventsWatching && !e.eventCache().SyncedOnce() {
				// Defer EventRecommenders until initial WatchEvents Synced
				// completes so startup metrics cannot overwrite persisted OOM
				// floors before active events arrive.
				if e.pendingEventSync == nil {
					e.pendingEventSync = make(map[policy.ID]struct{})
				}
				e.pendingEventSync[id] = struct{}{}
				continue
			}
			if !eventsLoaded {
				events = e.eventCache().ActiveEvents(id, e.now())
				eventsLoaded = true
			}
			v = er.RecommendWithEvents(def, metric.GetControlMetrics(), ownedMetrics, metric.GetReadyReplicas(), workload, pol.GetWorkload(), events)
		} else {
			v = rec.Recommend(def, metric.GetControlMetrics(), ownedMetrics, metric.GetReadyReplicas(), workload, pol.GetWorkload())
		}
		if v != nil {
			recommendations = append(recommendations, namedRecommendation{name: recName, recommendation: v})
		}
	}

	slog.Debug("Recommendations generated", "policy", pol.GetId().GetName(), "count", len(recommendations))
	okPush := true
	if len(recommendations) > 0 {
		okPush = e.pushRecommendations(ctx, pol, recommendations)
		if okPush {
			delete(e.pendingMetricReeval, id)
		} else if ctx.Err() == nil {
			e.markPendingMetricReeval(id)
		}
	} else {
		delete(e.pendingMetricReeval, id)
	}
	if eventsLoaded {
		if okPush {
			delete(e.pendingEventReeval, id)
		} else if ctx.Err() == nil {
			e.markPendingEventReeval(id)
		}
	}
}

func (e *Engine) markPendingEventReeval(id policy.ID) {
	if e.pendingEventReeval == nil {
		e.pendingEventReeval = make(map[policy.ID]struct{})
	}
	e.pendingEventReeval[id] = struct{}{}
}

func (e *Engine) markPendingMetricReeval(id policy.ID) {
	if e.pendingMetricReeval == nil {
		e.pendingMetricReeval = make(map[policy.ID]struct{})
	}
	e.pendingMetricReeval[id] = struct{}{}
}

// handleEventsUpdate applies a WatchEvents message to the local cache and
// re-runs only EventRecommenders for policies whose active events changed (or
// whose startup metric evaluation was deferred pending initial Synced).
func (e *Engine) handleEventsUpdate(ctx context.Context, msg watchclient.EventWatchMessage) {
	changed := e.eventCache().Apply(e.clusterName, msg, e.now())
	if e.eventCache().SyncedOnce() && len(e.pendingEventSync) > 0 {
		merged := make(map[policy.ID]struct{}, len(changed)+len(e.pendingEventSync))
		for _, id := range changed {
			merged[id] = struct{}{}
		}
		for id := range e.pendingEventSync {
			merged[id] = struct{}{}
		}
		e.pendingEventSync = nil
		changed = slices.Collect(maps.Keys(merged))
		slices.SortFunc(changed, comparePolicyID)
	}
	for _, id := range changed {
		if _, ok := e.state[id]; !ok {
			e.markPendingEventReeval(id)
			continue
		}
		e.recommendEventsForPolicy(ctx, id)
	}
}

func (e *Engine) recommendEventsForPolicy(ctx context.Context, id policy.ID) {
	ps, ok := e.state[id]
	if !ok {
		return
	}
	pol, workload := ps.policy, ps.workload

	type eventRecEntry struct {
		def *pb.RecommenderDefinition
		rec EventRecommender
	}
	var eventRecs []eventRecEntry
	for _, def := range pol.GetScaling() {
		if ps.invalidRecommenders[def.GetName()] {
			continue
		}
		rec, err := e.recommenderFor(def.GetRecommender())
		if err != nil {
			slog.Warn("RecommenderClass not found for policy", "recommender", def.GetRecommender(), "policy", pol.GetId().GetName(), "error", err)
			continue
		}
		if er, ok := rec.(EventRecommender); ok {
			eventRecs = append(eventRecs, eventRecEntry{def: def, rec: er})
		}
	}
	if len(eventRecs) == 0 {
		delete(e.pendingEventReeval, id)
		return
	}

	lastMetric := e.lastMetrics[id]
	if lastMetric == nil && e.client != nil {
		// Fetch existing ControlMetrics if WatchControlMetrics has not yet
		// delivered this policy (e.g. WatchEvents Synced won the startup race).
		cmResp, err := e.fetchControlMetrics(ctx, id)
		if err == nil {
			lastMetric = pb.ControlMetricsEvent_builder{
				Id:                        id.Proto(),
				ControlMetrics:            cmResp.GetControlMetrics(),
				RecommenderControlMetrics: cmResp.GetRecommenderControlMetrics(),
				ReadyReplicas:             new(cmResp.GetReadyReplicas()),
			}.Build()
			if e.lastMetrics == nil {
				e.lastMetrics = make(map[policy.ID]*pb.ControlMetricsEvent)
			}
			e.lastMetrics[id] = lastMetric
		} else if status.Code(err) != codes.NotFound {
			if ctx.Err() == nil {
				slog.Error("Failed to fetch control metrics for event evaluation", "policy", pol.GetId().GetName(), "error", err)
				e.markPendingEventReeval(id)
			}
			return
		}
	}

	events := e.eventCache().ActiveEvents(id, e.now())
	var recommendations []namedRecommendation
	for _, entry := range eventRecs {
		recName := entry.def.GetName()
		ownedMetrics := lastMetric.GetRecommenderControlMetrics()[recName]
		if v := entry.rec.RecommendWithEvents(entry.def, lastMetric.GetControlMetrics(), ownedMetrics, lastMetric.GetReadyReplicas(), workload, pol.GetWorkload(), events); v != nil {
			recommendations = append(recommendations, namedRecommendation{name: recName, recommendation: v})
		}
	}

	if len(recommendations) > 0 {
		slog.Debug("Event-triggered recommendations generated", "policy", pol.GetId().GetName(), "count", len(recommendations))
		if !e.pushRecommendations(ctx, pol, recommendations) {
			if ctx.Err() == nil {
				e.markPendingEventReeval(id)
			}
			return
		}
	}
	delete(e.pendingEventReeval, id)
}

func (e *Engine) fetchControlMetrics(ctx context.Context, id policy.ID) (*pb.GetControlMetricsResponse, error) {
	rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	return e.client.GetControlMetrics(rpcCtx, pb.GetControlMetricsRequest_builder{
		Id: id.Proto(),
	}.Build())
}

// Tick refreshes the engine's state from the policies the Server lists and calls
// [PeriodicRecommender.PeriodicRecommend]. Policies that are no longer listed,
// or that can't be processed, are dropped from the state.
func (e *Engine) Tick(ctx context.Context) {
	policies, err := e.fetchPolicies()
	if err != nil {
		slog.Error("Error fetching policies", "error", err)
		return
	}
	prevState := e.state
	state := make(State, len(policies))
	listedPolicies := make(map[policy.ID]*pb.Policy, len(policies))
	currentInvalid := make(map[policy.ID]map[string]bool)
	for _, p := range policies {
		id := policy.IDFromProto(p.GetId())
		if id.Cluster != e.clusterName {
			slog.Error("Received a policy from another cluster", "unexpected_cluster_name", id.Cluster)
			continue
		}
		syncedPol, ps, invalidRecs := e.processPolicyWithInvalid(ctx, p)
		listedPolicies[id] = syncedPol
		if len(invalidRecs) > 0 {
			currentInvalid[id] = invalidRecs
		}
		if ps != nil {
			state[id] = ps
		}
	}
	e.state = state
	// Prune cached metrics, policies, deferred syncs, and pending clears only
	// for policies actually removed from ListPolicies (not transient
	// processPolicy errors).
	for id := range e.lastMetrics {
		if _, ok := listedPolicies[id]; !ok {
			delete(e.lastMetrics, id)
		}
	}
	for id := range e.lastPolicies {
		if _, ok := listedPolicies[id]; !ok {
			delete(e.lastPolicies, id)
		}
	}
	for id := range e.pendingEventSync {
		if _, ok := listedPolicies[id]; !ok {
			delete(e.pendingEventSync, id)
		}
	}
	for id := range e.pendingEventReeval {
		if _, ok := listedPolicies[id]; !ok {
			delete(e.pendingEventReeval, id)
		}
	}
	for id := range e.pendingMetricReeval {
		if _, ok := listedPolicies[id]; !ok {
			delete(e.pendingMetricReeval, id)
		}
	}
	for id := range e.pendingStatusClears {
		if _, ok := listedPolicies[id]; !ok {
			delete(e.pendingStatusClears, id)
		}
	}

	// Detect policy/metric definition edits across ALL listed policies (even
	// when fetchWorkload transiently failed on this Tick) so changed
	// recommenders are queued for status clear and wiped lastMetrics are never
	// resurrected on recovery.
	if e.lastPolicies == nil {
		e.lastPolicies = make(map[policy.ID]*pb.Policy, len(listedPolicies))
	}
	for id, curPol := range listedPolicies {
		prevPol, hadPrev := e.lastPolicies[id]
		if !hadPrev {
			if prev, ok := prevState[id]; ok {
				prevPol, hadPrev = prev.policy, true
			}
		}
		if hadPrev && !proto.Equal(prevPol, curPol) {
			e.markChangedRecommendersForClear(id, prevPol, curPol, currentInvalid[id])
			if policyMetricDefsChanged(prevPol, curPol) {
				delete(e.lastMetrics, id)
				delete(e.pendingMetricReeval, id)
			}
		}
		e.lastPolicies[id] = curPol
	}

	now := e.now()
	evaluatedMetrics := make(map[policy.ID]struct{})
	stateIDs := slices.Collect(maps.Keys(e.state))
	slices.SortFunc(stateIDs, comparePolicyID)
	for _, id := range stateIDs {
		ps := e.state[id]
		prev, existed := prevState[id]
		_, needsMetricRetry := e.pendingMetricReeval[id]
		switch {
		case !existed:
			// Seed newly discovered policies (or policies recovering after a
			// transient processPolicy error) from the latest ControlMetrics on
			// xas-server, falling back to cached lastMetrics if unavailable.
			var cm *pb.ControlMetricsEvent
			retryable := false
			if e.client != nil {
				cm, retryable = e.fetchControlMetricsEvent(ctx, id)
			}
			if cm == nil {
				cm = e.lastMetrics[id]
			}
			if cm != nil {
				e.handleControlMetricsUpdate(ctx, cm)
				evaluatedMetrics[id] = struct{}{}
			} else if retryable {
				e.markPendingMetricReeval(id)
			} else {
				delete(e.pendingMetricReeval, id)
			}
		case !proto.Equal(prev.policy, ps.policy):
			if policyMetricDefsChanged(prev.policy, ps.policy) || (e.lastMetrics[id] == nil && needsMetricRetry) {
				if e.fetchAndHandleControlMetrics(ctx, id) {
					evaluatedMetrics[id] = struct{}{}
				}
			} else if cm := e.lastMetrics[id]; cm != nil {
				e.handleControlMetricsUpdate(ctx, cm)
				evaluatedMetrics[id] = struct{}{}
			}
		case !proto.Equal(prev.workload, ps.workload) || needsMetricRetry:
			if cm := e.lastMetrics[id]; cm != nil {
				e.handleControlMetricsUpdate(ctx, cm)
				evaluatedMetrics[id] = struct{}{}
			} else if needsMetricRetry {
				if e.fetchAndHandleControlMetrics(ctx, id) {
					evaluatedMetrics[id] = struct{}{}
				}
			}
		}
	}

	reeval := make(map[policy.ID]struct{})
	for _, id := range e.eventCache().PruneExpired(now) {
		if _, ok := e.state[id]; ok {
			reeval[id] = struct{}{}
		} else if _, listed := listedPolicies[id]; listed {
			e.markPendingEventReeval(id)
		}
	}
	if !e.eventsWatching || e.eventCache().SyncedOnce() {
		for id := range e.pendingEventReeval {
			if _, ok := e.state[id]; ok {
				reeval[id] = struct{}{}
			}
		}
	}
	for id, ps := range e.state {
		if _, already := evaluatedMetrics[id]; already {
			continue
		}
		prev, existed := prevState[id]
		if e.eventCache().HasActive(id, now) && (!existed || !proto.Equal(prev.policy, ps.policy) || !proto.Equal(prev.workload, ps.workload)) {
			reeval[id] = struct{}{}
		}
	}
	reevalIDs := slices.Collect(maps.Keys(reeval))
	slices.SortFunc(reevalIDs, comparePolicyID)
	for _, id := range reevalIDs {
		e.recommendEventsForPolicy(ctx, id)
	}

	e.periodicRun(ctx)
	e.clearPendingStatuses(ctx, listedPolicies, currentInvalid)
}

func (e *Engine) markPendingStatusClear(id policy.ID, recName string, reason clearReason) {
	if e.pendingStatusClears == nil {
		e.pendingStatusClears = make(map[policy.ID]map[string]clearReason)
	}
	if e.pendingStatusClears[id] == nil {
		e.pendingStatusClears[id] = make(map[string]clearReason)
	}
	// Preserve clearReasonError over clearReasonPolicyEdit since xas-server
	// only holds our validation error (not a persisted OOM floor).
	if e.pendingStatusClears[id][recName] == clearReasonError {
		return
	}
	e.pendingStatusClears[id][recName] = reason
}

func (e *Engine) deletePendingStatusClear(id policy.ID, recName string) {
	pending := e.pendingStatusClears[id]
	if pending == nil {
		return
	}
	delete(pending, recName)
	if len(pending) == 0 {
		delete(e.pendingStatusClears, id)
	}
}

// markChangedRecommendersForClear marks managed non-periodic recommenders
// whose definition, owned metrics, or policy-wide metrics changed so that any
// obsolete RecommenderStatus on xas-server is cleared if no fresh
// recommendation replaces it (for example when ControlMetrics were wiped by
// CleanupOrphaned and GetControlMetrics returns NotFound).
func (e *Engine) markChangedRecommendersForClear(id policy.ID, prevPol, curPol *pb.Policy, invalidRecs map[string]bool) {
	policyWideChanged := !slices.EqualFunc(prevPol.GetMetrics(), curPol.GetMetrics(), func(a, b *pb.MetricDefinition) bool {
		return proto.Equal(a, b)
	})
	prevDefs := make(map[string]*pb.RecommenderDefinition, len(prevPol.GetScaling()))
	for _, def := range prevPol.GetScaling() {
		prevDefs[def.GetName()] = def
	}
	for _, def := range curPol.GetScaling() {
		name := def.GetName()
		if invalidRecs[name] {
			continue
		}
		rec, err := e.recommenderFor(def.GetRecommender())
		if err != nil {
			continue
		}
		if _, isPeriodic := rec.(PeriodicRecommender); isPeriodic {
			continue
		}
		ownedChanged := !proto.Equal(prevPol.GetRecommenderMetrics()[name], curPol.GetRecommenderMetrics()[name])
		defChanged := !proto.Equal(prevDefs[name], def)
		if policyWideChanged || ownedChanged || defChanged {
			e.markPendingStatusClear(id, name, clearReasonPolicyEdit)
		}
	}
}

// clearPendingStatuses removes stale RecommenderStatuses from xas-server for
// recommenders that recovered from OwnedMetrics errors or had their policy or
// metric definitions changed, whenever no fresh recommendation has already
// replaced their status and no metric/event evaluation or fetchWorkload retry
// is pending for the policy.
func (e *Engine) clearPendingStatuses(ctx context.Context, listedPolicies map[policy.ID]*pb.Policy, currentInvalid map[policy.ID]map[string]bool) {
	if len(e.pendingStatusClears) == 0 {
		return
	}
	ids := slices.Collect(maps.Keys(e.pendingStatusClears))
	slices.SortFunc(ids, comparePolicyID)
	for _, id := range ids {
		pol := listedPolicies[id]
		if pol == nil {
			delete(e.pendingStatusClears, id)
			continue
		}
		defByName := make(map[string]*pb.RecommenderDefinition, len(pol.GetScaling()))
		for _, def := range pol.GetScaling() {
			defByName[def.GetName()] = def
		}
		recNames := slices.Collect(maps.Keys(e.pendingStatusClears[id]))
		slices.Sort(recNames)
		// Prune local entries for removed or unmanaged recommenders first.
		var activeNames []string
		for _, recName := range recNames {
			if currentInvalid[id][recName] {
				continue
			}
			def, ok := defByName[recName]
			if !ok {
				e.deletePendingStatusClear(id, recName)
				continue
			}
			if _, err := e.recommenderFor(def.GetRecommender()); err != nil {
				// No longer managed by this engine (e.g. switched to an
				// external RecommenderClass); do not overwrite its status.
				e.deletePendingStatusClear(id, recName)
				continue
			}
			activeNames = append(activeNames, recName)
		}
		if len(activeNames) == 0 {
			continue
		}
		// Never push Recommendation: nil while fetchWorkload transiently failed
		// or while a metric/event fetch or recommendation push retry is pending
		// for id: doing so could wipe active OOM floors or still-valid metrics.
		if _, inState := e.state[id]; !inState {
			continue
		}
		if _, metricRetrying := e.pendingMetricReeval[id]; metricRetrying {
			continue
		}
		if _, eventRetrying := e.pendingEventReeval[id]; eventRetrying {
			continue
		}
		for _, recName := range activeNames {
			def := defByName[recName]
			rec, err := e.recommenderFor(def.GetRecommender())
			if err != nil {
				e.deletePendingStatusClear(id, recName)
				continue
			}
			reason := e.pendingStatusClears[id][recName]
			if _, isER := rec.(EventRecommender); isER && reason == clearReasonPolicyEdit && e.eventsWatching && !e.eventCache().SyncedOnce() {
				// Respect WatchEvents initial sync deferral so policy edits
				// before initial Synced cannot wipe persisted OOM floors.
				continue
			}
			e.pushRecommendations(ctx, pol, []namedRecommendation{{name: recName}})
		}
	}
}

func (e *Engine) fetchAndHandleControlMetrics(ctx context.Context, id policy.ID) bool {
	if e.client == nil {
		delete(e.pendingMetricReeval, id)
		return false
	}
	cm, retryable := e.fetchControlMetricsEvent(ctx, id)
	if retryable {
		e.markPendingMetricReeval(id)
		return false
	}
	if cm == nil {
		delete(e.pendingMetricReeval, id)
		return false
	}
	e.handleControlMetricsUpdate(ctx, cm)
	return true
}

func (e *Engine) fetchControlMetricsEvent(ctx context.Context, id policy.ID) (*pb.ControlMetricsEvent, bool) {
	cmResp, err := e.fetchControlMetrics(ctx, id)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, false
		}
		if ctx.Err() == nil {
			slog.Debug("Failed to fetch initial control metrics", "policy", id.Name, "error", err)
		}
		return nil, ctx.Err() == nil
	}
	return pb.ControlMetricsEvent_builder{
		Id:                        id.Proto(),
		ControlMetrics:            cmResp.GetControlMetrics(),
		RecommenderControlMetrics: cmResp.GetRecommenderControlMetrics(),
		ReadyReplicas:             new(cmResp.GetReadyReplicas()),
	}.Build(), false
}

func policyMetricDefsChanged(prev, cur *pb.Policy) bool {
	if !slices.EqualFunc(prev.GetMetrics(), cur.GetMetrics(), func(a, b *pb.MetricDefinition) bool { return proto.Equal(a, b) }) {
		return true
	}
	return !maps.EqualFunc(prev.GetRecommenderMetrics(), cur.GetRecommenderMetrics(), func(a, b *pb.MetricDefinitionList) bool { return proto.Equal(a, b) })
}

// periodicRun calls [PeriodicRecommender.PeriodicRecommend] on every
// recommender that implements [PeriodicRecommender].
func (e *Engine) periodicRun(ctx context.Context) {
	for _, ps := range e.state {
		policy := ps.policy
		var recommendations []namedRecommendation
		for _, def := range policy.GetScaling() {
			if ps.invalidRecommenders[def.GetName()] {
				continue
			}
			rec, err := e.recommenderFor(def.GetRecommender())
			if err != nil {
				continue
			}
			periodicRec, ok := rec.(PeriodicRecommender)
			if !ok {
				continue
			}
			if v := periodicRec.PeriodicRecommend(def); v != nil {
				recommendations = append(recommendations, namedRecommendation{name: def.GetName(), recommendation: v})
			}
		}
		if len(recommendations) > 0 {
			slog.Debug("Periodic recommendations generated", "policy", policy.GetId().GetName(), "count", len(recommendations))
			e.pushRecommendations(ctx, policy, recommendations)
		}
	}
}

// processPolicy prepares a policy for its recommenders: it registers the
// metrics they own on the policy and reads the policy's workload. Misconfigured
// recommenders have their owned metrics dropped, their error status pushed, and
// are skipped individually; the whole policy is skipped only when no valid
// managed recommender remains or the workload cannot be read.
func (e *Engine) processPolicy(ctx context.Context, pol *pb.Policy) *PolicyState {
	_, ps, _ := e.processPolicyWithInvalid(ctx, pol)
	return ps
}

func (e *Engine) processPolicyWithInvalid(ctx context.Context, pol *pb.Policy) (*pb.Policy, *PolicyState, map[string]bool) {
	// Make sure the metrics owned by our recommenders are registered on the
	// policy, so the providers collect them before we read them back.
	id := policy.IDFromProto(pol.GetId())
	pol, errRecs, err := e.syncRecommenderMetricsWithErrors(pol)
	var invalidRecs map[string]bool
	if err != nil {
		slog.Error("Failed to sync recommender metrics", "policy", pol.GetId().String(), "error", err)
		if len(errRecs) > 0 {
			// Clear any stale recommendation left from before the recommender
			// became invalid and surface the validation error in RecommenderStatus.
			e.pushRecommendations(ctx, pol, errRecs)
			invalidRecs = make(map[string]bool, len(errRecs))
			for _, r := range errRecs {
				invalidRecs[r.name] = true
				e.markPendingStatusClear(id, r.name, clearReasonError)
			}
		}
		if !e.hasValidManagedRecommender(pol, invalidRecs) {
			delete(e.lastMetrics, id)
			return pol, nil, invalidRecs
		}
	}

	workload, err := e.fetchWorkload(pol.GetId().GetNamespace(), pol.GetId().GetName())
	if err != nil {
		slog.Error("Failed to fetch the workload", "policy", pol.GetId().GetName(), "error", err)
		return pol, nil, invalidRecs
	}
	return pol, &PolicyState{policy: pol, workload: workload, invalidRecommenders: invalidRecs}, invalidRecs
}

func (e *Engine) hasValidManagedRecommender(pol *pb.Policy, invalidRecs map[string]bool) bool {
	for _, def := range pol.GetScaling() {
		if invalidRecs[def.GetName()] {
			continue
		}
		if _, err := e.recommenderFor(def.GetRecommender()); err == nil {
			return true
		}
	}
	return false
}

func (e *Engine) fetchPolicies() ([]*pb.Policy, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := pb.ListPoliciesRequest_builder{ClusterName: new(e.clusterName)}.Build()
	return xasgrpc.ListAllPages(ctx, req, e.client.ListPolicies, (*pb.ListPoliciesResponse).GetPolicies)
}

// fetchWorkload reads the workload of a policy: its pods and their current
// requests, as last reported by the controller.
func (e *Engine) fetchWorkload(ns, name string) (*pb.Workload, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return e.client.GetWorkload(ctx, pb.GetWorkloadRequest_builder{
		Id: pb.PolicyId_builder{ClusterName: new(e.clusterName), Namespace: new(ns), Name: new(name)}.Build(),
	}.Build())
}

type namedRecommendation struct {
	name           string
	recommendation *pb.Recommendation
}

// pushRecommendations pushes every recommendation for policy and reports
// whether all pushes succeeded (treating NotFound as non-retryable).
func (e *Engine) pushRecommendations(ctx context.Context, pol *pb.Policy, recommendations []namedRecommendation) bool {
	rpcCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	id := policy.IDFromProto(pol.GetId())
	allOK := true
	for _, r := range recommendations {
		req := pb.UpdateRecommenderStateRequest_builder{
			Id:              pb.PolicyId_builder{ClusterName: new(e.clusterName), Namespace: new(pol.GetId().GetNamespace()), Name: new(pol.GetId().GetName())}.Build(),
			RecommenderName: new(r.name),
			Recommendation:  r.recommendation,
		}.Build()
		if r.recommendation != nil && r.recommendation.HasReplicas() {
			slog.Debug("Pushing workload replicas recommendation", "policy", pol.GetId().GetName(), "recommender", r.name, "desired", r.recommendation.GetReplicas())
		}
		_, err := e.client.UpdateRecommenderState(rpcCtx, req)
		if err != nil {
			if ctx.Err() == nil {
				slog.Error("Failed to push recommendation", "policy", pol.GetId().GetName(), "recommender", r.name, "error", err)
			}
			if status.Code(err) != codes.NotFound {
				allOK = false
				continue
			}
		}
		e.deletePendingStatusClear(id, r.name)
	}
	return allOK
}

// recommenderFor returns the implementation backing a RecommenderClass, or an
// error if the class is unknown to this engine.
func (e *Engine) recommenderFor(recommenderClass string) (Recommender, error) {
	class, err := e.recommenderClassLister.Get(recommenderClass)
	if err != nil {
		return nil, err
	}
	rec, ok := e.recommenders[class.Spec.Type]
	if !ok {
		return nil, fmt.Errorf("unknown recommender type %q", class.Spec.Type)
	}
	return rec, nil
}
