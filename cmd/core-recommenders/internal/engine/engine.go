package engine

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/cron"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/engine/watchclient"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/linear"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/perpodvertical"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/vpa"
	xasgrpc "github.com/gke-labs/extensible-workload-autoscaler/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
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

// PeriodicRecommender as an interface for recommenders that need to periodically
// provide recommendations, even in the absence of new control metrics.
type PeriodicRecommender interface {
	// PeriodicRecommend returns a recommendation without a need for any
	// control metric. Returns nil if the recommender has no recommendation.
	PeriodicRecommend(def *pb.RecommenderDefinition) *pb.Recommendation
}

// Both VPA and PerPodVertical own the metrics the user doesn't configure.
var _ MetricsOwner = (*vpa.VPARecommender)(nil)
var _ MetricsOwner = (*perpodvertical.PerPodVerticalRecommender)(nil)

// The Cron recommender runs periodically without needing control metrics.
var _ PeriodicRecommender = (*cron.Recommender)(nil)

// Config is the configuration the engine reads on each use, so that it picks
// up reloads.
type Config interface {
	// TickInterval is how often the engine re-lists the policies and runs the
	// periodic recommenders.
	TickInterval() time.Duration
}

type Engine struct {
	cfg                    Config
	grpcConn               *grpc.ClientConn
	client                 pb.XASServerClient
	state                  State
	recommenderClassLister listers.RecommenderClassLister
	// recommenders holds the implementation backing each RecommenderClass type
	// this binary supports, keyed by type (e.g. "Linear").
	recommenders map[string]Recommender

	clusterName string
}

func NewEngine(cfg Config, recommenderClassLister listers.RecommenderClassLister, serverAddress, clusterName string) *Engine {
	conn, err := grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		slog.Error("Failed to connect to xAS Server", log.ErrAttr(err))
		os.Exit(1)
	}
	client := pb.NewXASServerClient(conn)

	return &Engine{
		cfg:                    cfg,
		grpcConn:               conn,
		client:                 client,
		state:                  make(State),
		recommenderClassLister: recommenderClassLister,
		recommenders: map[string]Recommender{
			"Linear":         &linear.LinearRecommender{},
			"Cron":           &cron.Recommender{},
			"VPA":            &vpa.VPARecommender{},
			"PerPodVertical": &perpodvertical.PerPodVerticalRecommender{},
		},
		clusterName: clusterName,
	}
}

func (e *Engine) Run(ctx context.Context) {
	defer e.grpcConn.Close()
	ctx = log.CtxWithAttrs(ctx, log.ClusterAttr(e.clusterName))
	// A timer re-armed after each tick, rather than a ticker, so that a
	// reloaded interval takes effect.
	timer := time.NewTimer(e.cfg.TickInterval())
	defer timer.Stop()

	// Learn the policies before watching their metrics.
	e.Tick(ctx)

	ch := make(chan *pb.ControlMetricsEvent, 100)
	cmc := watchclient.NewControlMetricsClient(e.grpcConn, e.clusterName)
	go cmc.Run(ctx, ch)

	for {
		select {
		case metric := <-ch:
			e.handleControlMetricsUpdate(ctx, metric)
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
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs("unexpectedCluster")).
			ErrorContext(ctx, "Received metrics from another cluster", "unexpectedCluster", id.Cluster)
		return
	}
	policyCtx := log.CtxWithAttrs(ctx, policy.LogAttr(id))
	ps, ok := e.state[id]
	if !ok {
		slog.DebugContext(policyCtx, "Ignoring metrics of an unknown policy")
		return
	}
	policy, workload := ps.policy, ps.workload

	// Call each recommender to get their recommendation.
	var recommendations []namedRecommendation
	for _, def := range policy.GetScaling() {
		recName := def.GetName()
		rec, err := e.recommenderFor(def.GetRecommender())
		if err != nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, "recommender", "recommenderClass")).
				WarnContext(policyCtx, "RecommenderClass not found for policy", "recommender", recName, "recommenderClass", def.GetRecommender(), log.ErrAttr(err))
			continue
		}
		// Recommenders that own no metric have no entry: ownedMetrics is nil.
		ownedMetrics := metric.GetRecommenderControlMetrics()[recName]
		if v := rec.Recommend(def, metric.GetControlMetrics(), ownedMetrics, metric.GetReadyReplicas(), workload, policy.GetWorkload()); v != nil {
			recommendations = append(recommendations, namedRecommendation{name: recName, recommendation: v})
		}
	}

	slog.DebugContext(policyCtx, "Recommendations generated", "count", len(recommendations))
	if len(recommendations) > 0 {
		e.pushRecommendations(policyCtx, policy, recommendations)
	}
}

// Tick refreshes the engine's state from the policies the Server lists and calls
// [PeriodicRecommender.PeriodicRecommend]. Policies that are no longer listed,
// or that can't be processed, are dropped from the state.
func (e *Engine) Tick(ctx context.Context) {
	policies, err := e.fetchPolicies(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey)).
				ErrorContext(ctx, "Failed to fetch policies", log.ErrAttr(err))
		}
		return
	}
	state := make(State, len(policies))
	for _, p := range policies {
		id := policy.IDFromProto(p.GetId())
		if id.Cluster != e.clusterName {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs("unexpectedCluster")).
				ErrorContext(ctx, "Received policy from another cluster", "unexpectedCluster", id.Cluster)
			continue
		}
		policyCtx := log.CtxWithAttrs(ctx, policy.LogAttr(id))
		if ps := e.processPolicy(policyCtx, p); ps != nil {
			state[id] = ps
		}
	}
	e.state = state
	e.periodicRun(ctx)
}

// periodicRun calls [PeriodicRecommender.PeriodicRecommend] on every
// recommender that implements [PeriodicRecommender].
func (e *Engine) periodicRun(ctx context.Context) {
	for id, ps := range e.state {
		pol := ps.policy
		policyCtx := log.CtxWithAttrs(ctx, policy.LogAttr(id))
		var recommendations []namedRecommendation
		for _, def := range pol.GetScaling() {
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
			slog.DebugContext(policyCtx, "Periodic recommendations generated", "count", len(recommendations))
			e.pushRecommendations(policyCtx, pol, recommendations)
		}
	}
}

// processPolicy prepares a policy for its recommenders: it registers the
// metrics they own on the policy and reads the policy's workload. It returns
// nil if the policy is to be skipped: a recommender is misconfigured (see
// MetricsOwner) or the workload can't be read.
func (e *Engine) processPolicy(ctx context.Context, policy *pb.Policy) *PolicyState {
	// Make sure the metrics owned by our recommenders are registered on the
	// policy, so the providers collect them before we read them back.
	policy, err := e.syncRecommenderMetrics(ctx, policy)
	if err != nil {
		if ctx.Err() == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
				ErrorContext(ctx, "Failed to sync recommender metrics", log.ErrAttr(err))
		}
		return nil
	}

	workload, err := e.fetchWorkload(ctx, policy.GetId().GetNamespace(), policy.GetId().GetName())
	if err != nil {
		if ctx.Err() == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
				ErrorContext(ctx, "Failed to fetch workload", log.ErrAttr(err))
		}
		return nil
	}
	return &PolicyState{policy: policy, workload: workload}
}

func (e *Engine) fetchPolicies(ctx context.Context) ([]*pb.Policy, error) {
	fetchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req := pb.ListPoliciesRequest_builder{ClusterName: new(e.clusterName)}.Build()
	return xasgrpc.ListAllPages(fetchCtx, req, e.client.ListPolicies, (*pb.ListPoliciesResponse).GetPolicies)
}

// fetchWorkload reads the workload of a policy: its pods and their current
// requests, as last reported by the controller.
func (e *Engine) fetchWorkload(ctx context.Context, ns, name string) (*pb.Workload, error) {
	fetchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	return e.client.GetWorkload(fetchCtx, pb.GetWorkloadRequest_builder{
		Id: pb.PolicyId_builder{ClusterName: new(e.clusterName), Namespace: new(ns), Name: new(name)}.Build(),
	}.Build())
}

type namedRecommendation struct {
	name           string
	recommendation *pb.Recommendation
}

func (e *Engine) pushRecommendations(ctx context.Context, policy *pb.Policy, recommendations []namedRecommendation) {
	pushCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	for _, r := range recommendations {
		req := pb.UpdateRecommenderStateRequest_builder{
			Id:              pb.PolicyId_builder{ClusterName: new(e.clusterName), Namespace: new(policy.GetId().GetNamespace()), Name: new(policy.GetId().GetName())}.Build(),
			RecommenderName: new(r.name),
			Recommendation:  r.recommendation,
		}.Build()
		if r.recommendation != nil && r.recommendation.HasReplicas() {
			slog.DebugContext(ctx, "Pushing workload replicas recommendation", "recommender", r.name, "desired", r.recommendation.GetReplicas())
		}
		_, err := e.client.UpdateRecommenderState(pushCtx, req)
		if err != nil && ctx.Err() == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, "recommender")).
				ErrorContext(ctx, "Failed to push recommendation", "recommender", r.name, log.ErrAttr(err))
		}
	}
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
