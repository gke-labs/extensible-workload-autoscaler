package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/cron"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// recommendClient serves what Tick and processPolicy read, echoes policy
// updates back like the Server does, and records the recommendations
// handleControlMetricsUpdate pushes. Other methods panic.
type recommendClient struct {
	pb.XASServerClient
	policies          []*pb.Policy
	policiesErr       error
	workload          *pb.Workload
	workloadErr       error
	controlMetrics    *pb.GetControlMetricsResponse
	controlMetricsErr error
	pushErr           error
	pushed            []*pb.UpdateRecommenderStateRequest
}

func (c *recommendClient) GetControlMetrics(context.Context, *pb.GetControlMetricsRequest, ...grpc.CallOption) (*pb.GetControlMetricsResponse, error) {
	if c.controlMetricsErr != nil {
		return nil, c.controlMetricsErr
	}
	if c.controlMetrics == nil {
		return nil, status.Error(codes.NotFound, "policy not calculated yet")
	}
	return c.controlMetrics, nil
}

func (c *recommendClient) ListPolicies(context.Context, *pb.ListPoliciesRequest, ...grpc.CallOption) (*pb.ListPoliciesResponse, error) {
	if c.policiesErr != nil {
		return nil, c.policiesErr
	}
	return pb.ListPoliciesResponse_builder{Policies: c.policies}.Build(), nil
}

func (c *recommendClient) UpdatePolicy(_ context.Context, req *pb.UpdatePolicyRequest, _ ...grpc.CallOption) (*pb.Policy, error) {
	return req.GetPolicy(), nil
}

func (c *recommendClient) GetWorkload(context.Context, *pb.GetWorkloadRequest, ...grpc.CallOption) (*pb.Workload, error) {
	return c.workload, c.workloadErr
}

func (c *recommendClient) UpdateRecommenderState(_ context.Context, req *pb.UpdateRecommenderStateRequest, _ ...grpc.CallOption) (*pb.RecommenderState, error) {
	if c.pushErr != nil {
		return nil, c.pushErr
	}
	c.pushed = append(c.pushed, req)
	return &pb.RecommenderState{}, nil
}

// recommenderInput is what a recommender instance was given to recommend.
type recommenderInput struct {
	metrics, ownedMetrics *pb.ControlMetrics
	readyReplicas         int32
	workload              *pb.Workload
	workloadRef           *pb.WorkloadRef
}

// recordingRecommender records what each recommender instance is given, keyed
// by instance name, and emits a fixed recommendation.
type recordingRecommender struct {
	got map[string]recommenderInput
}

func (r *recordingRecommender) Recommend(def *pb.RecommenderDefinition, metrics, ownedMetrics *pb.ControlMetrics, readyReplicas int32, workload *pb.Workload, workloadRef *pb.WorkloadRef) *pb.Recommendation {
	if r.got == nil {
		r.got = make(map[string]recommenderInput)
	}
	r.got[def.GetName()] = recommenderInput{metrics: metrics, ownedMetrics: ownedMetrics, readyReplicas: readyReplicas, workload: workload, workloadRef: workloadRef}
	return pb.Recommendation_builder{Replicas: new(int32(1))}.Build()
}

// recordingPeriodicRecommender returns nil on control metric updates and
// records each PeriodicRecommend invocation by instance name, returning a
// fixed recommendation (or nil).
type recordingPeriodicRecommender struct {
	got []string
	rec *pb.Recommendation
}

func (r *recordingPeriodicRecommender) Recommend(*pb.RecommenderDefinition, *pb.ControlMetrics, *pb.ControlMetrics, int32, *pb.Workload, *pb.WorkloadRef) *pb.Recommendation {
	return nil
}

func (r *recordingPeriodicRecommender) PeriodicRecommend(def *pb.RecommenderDefinition) *pb.Recommendation {
	r.got = append(r.got, def.GetName())
	return r.rec
}

func policyID(cluster, ns, name string) *pb.PolicyId {
	return pb.PolicyId_builder{ClusterName: new(cluster), Namespace: new(ns), Name: new(name)}.Build()
}

// testPolicy returns a policy with two scaling recommenders "lin" and "vpa",
// both backed by the "rec-class" RecommenderClass.
func testPolicy(id *pb.PolicyId) *pb.Policy {
	return pb.Policy_builder{
		Id:       id,
		Workload: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("web")}.Build(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("lin"), Recommender: new("rec-class")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("vpa"), Recommender: new("rec-class")}.Build(),
		},
	}.Build()
}

func testWorkload(pod string) *pb.Workload {
	return pb.Workload_builder{Pods: []*pb.PodState{
		pb.PodState_builder{Name: new(pod), Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m"}}.Build()}}.Build(),
	}}.Build()
}

// stateCmpOpts compares States, whose keys and values have unexported fields
// and hold protos.
var stateCmpOpts = []cmp.Option{cmp.AllowUnexported(PolicyState{}), protocmp.Transform(), protocmp.IgnoreDefaultScalars()}

func TestProcessPolicy(t *testing.T) {
	pol := testPolicy(policyID("default", "prod", "web"))
	workload := testWorkload("web-1")

	t.Run("returns the policy and its workload", func(t *testing.T) {
		client := &recommendClient{workload: workload}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Plain"}, map[string]Recommender{"Plain": plainRecommender{}})

		got := e.processPolicy(t.Context(), pol)

		want := &PolicyState{policy: pol, workload: workload}
		if diff := cmp.Diff(want, got, stateCmpOpts...); diff != "" {
			t.Errorf("processPolicy() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("returns the policy with the owned metrics registered", func(t *testing.T) {
		client := &recommendClient{workload: workload}
		rec := &owningRecommender{metrics: map[string][]*pb.MetricDefinition{"vpa": {cpuMetric("vpa")}}}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Owning"}, map[string]Recommender{"Owning": rec})

		got := e.processPolicy(t.Context(), pol)

		want := map[string]*pb.MetricDefinitionList{"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build()}
		if diff := cmp.Diff(want, got.policy.GetRecommenderMetrics(), protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
			t.Errorf("processPolicy() RecommenderMetrics mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("skips the policy when the workload can't be read", func(t *testing.T) {
		client := &recommendClient{workloadErr: context.DeadlineExceeded}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Plain"}, map[string]Recommender{"Plain": plainRecommender{}})

		if got := e.processPolicy(t.Context(), pol); got != nil {
			t.Errorf("processPolicy() = %+v, want nil", got)
		}
	})

	t.Run("skips the policy and publishes error status when all managed recommenders are misconfigured", func(t *testing.T) {
		client := &recommendClient{workload: workload}
		const wantErr = `cpu-metric "gauge" is not a decaying distribution`
		rec := &owningRecommender{errs: map[string]error{
			"lin": errors.New("bad lin config"),
			"vpa": errors.New(wantErr),
		}}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Owning"}, map[string]Recommender{"Owning": rec})
		id := policyID("default", "prod", "web")
		e.lastMetrics = map[policy.ID]*pb.ControlMetricsEvent{
			policy.IDFromProto(id): pb.ControlMetricsEvent_builder{Id: id}.Build(),
		}

		if got := e.processPolicy(t.Context(), pol); got != nil {
			t.Errorf("processPolicy() = %+v, want nil", got)
		}
		if len(client.pushed) != 2 {
			t.Fatalf("Pushed recommendations = %d, want 2 error status updates", len(client.pushed))
		}
		pushed := client.pushed[1]
		if pushed.GetRecommenderName() != "vpa" {
			t.Errorf("Pushed recommender = %q, want %q", pushed.GetRecommenderName(), "vpa")
		}
		if gotMsg := pushed.GetRecommendation().GetMessage(); gotMsg != wantErr {
			t.Errorf("Pushed error message = %q, want %q", gotMsg, wantErr)
		}
		if pushed.GetRecommendation().HasReplicas() ||
			len(pushed.GetRecommendation().GetWorkloadResources()) > 0 ||
			len(pushed.GetRecommendation().GetPodContainerResources()) > 0 ||
			len(pushed.GetRecommendation().GetLabelledContainerResources()) > 0 {
			t.Errorf("Pushed error recommendation should clear all resource/replica targets, got %v", pushed.GetRecommendation())
		}
		if _, ok := e.lastMetrics[policy.IDFromProto(id)]; ok {
			t.Errorf("lastMetrics was not cleared after all recommenders failed config validation")
		}
	})

	t.Run("keeps healthy recommenders active when another recommender is misconfigured", func(t *testing.T) {
		client := &recommendClient{workload: workload}
		const wantErr = `cpu-metric "gauge" is not a decaying distribution`
		rec := &owningRecommender{errs: map[string]error{"vpa": errors.New(wantErr)}}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Owning"}, map[string]Recommender{"Owning": rec})

		got := e.processPolicy(t.Context(), pol)
		if got == nil {
			t.Fatalf("processPolicy() = nil, want active PolicyState for healthy recommender")
		}
		if !got.invalidRecommenders["vpa"] || got.invalidRecommenders["lin"] {
			t.Errorf("invalidRecommenders = %v, want only vpa invalid", got.invalidRecommenders)
		}
		if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "vpa" || client.pushed[0].GetRecommendation().GetMessage() != wantErr {
			t.Fatalf("Pushed error status = %+v, want single vpa error %q", client.pushed, wantErr)
		}
	})
}

func TestTick(t *testing.T) {
	web := testPolicy(policyID("default", "prod", "web"))
	api := testPolicy(policyID("default", "prod", "api"))
	gone := testPolicy(policyID("default", "prod", "gone"))
	workload := testWorkload("pod-1")
	webID := policy.IDFromProto(web.GetId())
	apiID := policy.IDFromProto(api.GetId())
	goneID := policy.IDFromProto(gone.GetId())

	t.Run("replaces the state with the policies the Server lists", func(t *testing.T) {
		client := &recommendClient{policies: []*pb.Policy{web, api}, workload: workload}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Plain"}, map[string]Recommender{"Plain": plainRecommender{}})
		e.state[goneID] = &PolicyState{policy: gone, workload: workload}

		e.Tick(context.Background())

		want := State{
			webID: {policy: web, workload: workload},
			apiID: {policy: api, workload: workload},
		}
		if diff := cmp.Diff(want, e.state, stateCmpOpts...); diff != "" {
			t.Errorf("state after Tick() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("drops the policies that can't be processed", func(t *testing.T) {
		client := &recommendClient{policies: []*pb.Policy{web}, workloadErr: context.DeadlineExceeded}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Plain"}, map[string]Recommender{"Plain": plainRecommender{}})
		e.state[webID] = &PolicyState{policy: web, workload: workload}

		e.Tick(context.Background())

		if diff := cmp.Diff(State{}, e.state, stateCmpOpts...); diff != "" {
			t.Errorf("state after Tick() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("skips the policies of another cluster", func(t *testing.T) {
		other := testPolicy(policyID("other", "prod", "web"))
		client := &recommendClient{policies: []*pb.Policy{other, api}, workload: workload}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Plain"}, map[string]Recommender{"Plain": plainRecommender{}})

		e.Tick(context.Background())

		want := State{apiID: {policy: api, workload: workload}}
		if diff := cmp.Diff(want, e.state, stateCmpOpts...); diff != "" {
			t.Errorf("state after Tick() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("keeps the state when the policies can't be listed", func(t *testing.T) {
		client := &recommendClient{policiesErr: context.DeadlineExceeded}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Plain"}, map[string]Recommender{"Plain": plainRecommender{}})
		e.state[webID] = &PolicyState{policy: web, workload: workload}

		e.Tick(context.Background())

		want := State{webID: {policy: web, workload: workload}}
		if diff := cmp.Diff(want, e.state, stateCmpOpts...); diff != "" {
			t.Errorf("state after Tick() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("runs_cron_recommender_without_control_metrics", func(t *testing.T) {
		cronID := policyID("default", "sample-cron", "cron-policy")
		cronPolicy := pb.Policy_builder{
			Id: cronID,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("schedule-gate"),
					Recommender: new("cron"),
					Params: map[string]string{
						"start":    "*/2 * * * *",
						"end":      "1-59/2 * * * *",
						"timezone": "UTC",
						"replicas": "2",
					},
				}.Build(),
			},
		}.Build()

		clk := &clock.FakeClock{CurrentTime: time.Date(2024, 1, 1, 10, 0, 5, 0, time.UTC)}
		client := &recommendClient{policies: []*pb.Policy{cronPolicy}, workload: workload}
		e := newTestEngine(t, client, map[string]string{"cron": "Cron"}, map[string]Recommender{
			"Cron": &cron.Recommender{Clock: clk},
		})

		e.Tick(context.Background())
		clk.CurrentTime = time.Date(2024, 1, 1, 10, 1, 5, 0, time.UTC)
		e.Tick(context.Background())

		want := []*pb.UpdateRecommenderStateRequest{
			pb.UpdateRecommenderStateRequest_builder{
				Id:              cronID,
				RecommenderName: new("schedule-gate"),
				Recommendation:  pb.Recommendation_builder{Replicas: new(int32(2))}.Build(),
			}.Build(),
			pb.UpdateRecommenderStateRequest_builder{
				Id:              cronID,
				RecommenderName: new("schedule-gate"),
				Recommendation:  pb.Recommendation_builder{Replicas: new(int32(0))}.Build(),
			}.Build(),
		}
		if diff := cmp.Diff(want, client.pushed, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
			t.Errorf("Pushed recommendations mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestHandleControlMetricsUpdate(t *testing.T) {
	id := policyID("default", "prod", "web")
	webID := policy.IDFromProto(id)
	policy := testPolicy(id)
	workload := testWorkload("web-1")
	policyWide := pb.ControlMetrics_builder{Values: map[string]float64{"cpu": 2}}.Build()
	vpaOwned := pb.ControlMetrics_builder{Values: map[string]float64{"cpu": 30}}.Build()
	update := pb.ControlMetricsEvent_builder{
		Id:                        id,
		ControlMetrics:            policyWide,
		RecommenderControlMetrics: map[string]*pb.ControlMetrics{"vpa": vpaOwned},
		ReadyReplicas:             new(int32(3)),
	}.Build()

	// newEngine builds an engine that knows the policy, backed by rec.
	newEngine := func(t *testing.T, client *recommendClient, rec Recommender) *Engine {
		t.Helper()
		e := newTestEngine(t, client, map[string]string{"rec-class": "Rec"}, map[string]Recommender{"Rec": rec})
		e.state[webID] = &PolicyState{policy: policy, workload: workload}
		return e
	}

	// A single update feeds every recommender: all get the policy-wide
	// metrics, the ready replicas, the stored workload, and the target
	// workload reference, and each gets the metrics it owns, or nil if it owns
	// none.
	t.Run("feeds every recommender", func(t *testing.T) {
		rec := &recordingRecommender{}
		e := newEngine(t, &recommendClient{}, rec)

		e.handleControlMetricsUpdate(context.Background(), update)

		want := map[string]recommenderInput{
			"lin": {metrics: policyWide, ownedMetrics: nil, readyReplicas: 3, workload: workload, workloadRef: policy.GetWorkload()},
			"vpa": {metrics: policyWide, ownedMetrics: vpaOwned, readyReplicas: 3, workload: workload, workloadRef: policy.GetWorkload()},
		}
		if diff := cmp.Diff(want, rec.got, cmp.AllowUnexported(recommenderInput{}), protocmp.Transform()); diff != "" {
			t.Errorf("inputs given to Recommend mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("pushes the recommendations", func(t *testing.T) {
		client := &recommendClient{}
		e := newEngine(t, client, &recordingRecommender{})

		e.handleControlMetricsUpdate(context.Background(), update)

		rec := pb.Recommendation_builder{Replicas: new(int32(1))}.Build()
		want := []*pb.UpdateRecommenderStateRequest{
			pb.UpdateRecommenderStateRequest_builder{Id: id, RecommenderName: new("lin"), Recommendation: rec}.Build(),
			pb.UpdateRecommenderStateRequest_builder{Id: id, RecommenderName: new("vpa"), Recommendation: rec}.Build(),
		}
		if diff := cmp.Diff(want, client.pushed, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
			t.Errorf("pushed recommendations mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("pushes nothing when the recommenders have no recommendation", func(t *testing.T) {
		client := &recommendClient{}
		e := newEngine(t, client, plainRecommender{})

		e.handleControlMetricsUpdate(context.Background(), update)

		if len(client.pushed) != 0 {
			t.Errorf("pushed %d recommendations, want none", len(client.pushed))
		}
	})

	t.Run("drops the metrics of a policy it does not know", func(t *testing.T) {
		client := &recommendClient{}
		rec := &recordingRecommender{}
		e := newTestEngine(t, client, map[string]string{"rec-class": "Rec"}, map[string]Recommender{"Rec": rec})

		e.handleControlMetricsUpdate(context.Background(), update)

		if len(rec.got) != 0 || len(client.pushed) != 0 {
			t.Errorf("Recommend called %d times and %d recommendations pushed, want none", len(rec.got), len(client.pushed))
		}
		if len(e.state) != 0 {
			t.Errorf("state has %d entries after an update for an unknown policy, want none", len(e.state))
		}
	})

	t.Run("drops the metrics of another cluster", func(t *testing.T) {
		client := &recommendClient{}
		rec := &recordingRecommender{}
		e := newEngine(t, client, rec)
		foreign := proto.Clone(update).(*pb.ControlMetricsEvent)
		foreign.SetId(policyID("other", "prod", "web"))

		e.handleControlMetricsUpdate(context.Background(), foreign)

		if len(rec.got) != 0 || len(client.pushed) != 0 {
			t.Errorf("Recommend called %d times and %d recommendations pushed, want none", len(rec.got), len(client.pushed))
		}
	})

	t.Run("skips unknown recommenders without aborting the policy", func(t *testing.T) {
		mixedPolicy := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("unknown-type"),
					Recommender: new("third-party-class"),
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("lin"),
					Recommender: new("rec-class"),
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("vpa"),
					Recommender: new("rec-class"),
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("missing-class"),
					Recommender: new("nonexistent-class"),
				}.Build(),
			},
		}.Build()

		client := &recommendClient{}
		rec := &recordingRecommender{}
		classes := map[string]string{
			"rec-class":         "Rec",
			"third-party-class": "ThirdParty",
		}
		e := newTestEngine(t, client, classes, map[string]Recommender{"Rec": rec})
		e.state[webID] = &PolicyState{policy: mixedPolicy, workload: workload}

		e.handleControlMetricsUpdate(context.Background(), update)

		if len(rec.got) != 2 {
			t.Errorf("Recommend called %d times, want 2", len(rec.got))
		}
		if len(client.pushed) != 2 {
			t.Errorf("pushed %d recommendations, want 2", len(client.pushed))
		}
	})

	t.Run("skips_periodic_recommenders", func(t *testing.T) {
		mixedPolicy := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("lin"),
					Recommender: new("rec-class"),
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("schedule-gate"),
					Recommender: new("cron-class"),
				}.Build(),
			},
		}.Build()

		client := &recommendClient{}
		metricRec := &recordingRecommender{}
		periodicRec := &recordingPeriodicRecommender{rec: pb.Recommendation_builder{Replicas: new(int32(5))}.Build()}
		classes := map[string]string{
			"rec-class":  "Rec",
			"cron-class": "Cron",
		}
		e := newTestEngine(t, client, classes, map[string]Recommender{"Rec": metricRec, "Cron": periodicRec})
		e.state[webID] = &PolicyState{policy: mixedPolicy, workload: workload}

		e.handleControlMetricsUpdate(context.Background(), update)

		if len(periodicRec.got) != 0 {
			t.Errorf("Periodic recommender called %d times on control metrics update, want 0", len(periodicRec.got))
		}
		want := []*pb.UpdateRecommenderStateRequest{
			pb.UpdateRecommenderStateRequest_builder{
				Id:              id,
				RecommenderName: new("lin"),
				Recommendation:  pb.Recommendation_builder{Replicas: new(int32(1))}.Build(),
			}.Build(),
		}
		if diff := cmp.Diff(want, client.pushed, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
			t.Errorf("Pushed recommendations mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestRunPeriodicRecommenders(t *testing.T) {
	id := policyID("default", "prod", "web")
	webID := policy.IDFromProto(id)
	workload := testWorkload("web-1")

	t.Run("runs_only_periodic_recommenders_and_skips_others", func(t *testing.T) {
		mixedPolicy := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("lin"),
					Recommender: new("rec-class"),
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("unknown-type"),
					Recommender: new("third-party-class"),
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("missing-class"),
					Recommender: new("nonexistent-class"),
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("schedule-gate"),
					Recommender: new("cron-class"),
				}.Build(),
			},
		}.Build()

		client := &recommendClient{}
		metricRec := &recordingRecommender{}
		periodicRec := &recordingPeriodicRecommender{rec: pb.Recommendation_builder{Replicas: new(int32(3))}.Build()}
		classes := map[string]string{
			"rec-class":         "Rec",
			"third-party-class": "ThirdParty",
			"cron-class":        "Cron",
		}
		e := newTestEngine(t, client, classes, map[string]Recommender{"Rec": metricRec, "Cron": periodicRec})
		e.state[webID] = &PolicyState{policy: mixedPolicy, workload: workload}

		e.periodicRun(context.Background())

		if len(metricRec.got) != 0 {
			t.Errorf("Metric recommender called %d times, want 0", len(metricRec.got))
		}
		want := []*pb.UpdateRecommenderStateRequest{
			pb.UpdateRecommenderStateRequest_builder{
				Id:              id,
				RecommenderName: new("schedule-gate"),
				Recommendation:  pb.Recommendation_builder{Replicas: new(int32(3))}.Build(),
			}.Build(),
		}
		if diff := cmp.Diff(want, client.pushed, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
			t.Errorf("Pushed recommendations mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("pushes_nothing_when_periodic_recommender_returns_nil", func(t *testing.T) {
		policy := pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("schedule-gate"),
					Recommender: new("cron-class"),
				}.Build(),
			},
		}.Build()

		client := &recommendClient{}
		periodicRec := &recordingPeriodicRecommender{rec: nil}
		e := newTestEngine(t, client, map[string]string{"cron-class": "Cron"}, map[string]Recommender{"Cron": periodicRec})
		e.state[webID] = &PolicyState{policy: policy, workload: workload}

		e.periodicRun(context.Background())

		if len(periodicRec.got) != 1 {
			t.Errorf("Periodic recommender called %d times, want 1", len(periodicRec.got))
		}
		if len(client.pushed) != 0 {
			t.Errorf("Pushed %d recommendations, want 0", len(client.pushed))
		}
	})
}
