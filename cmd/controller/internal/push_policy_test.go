package internal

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
	"google.golang.org/protobuf/types/known/durationpb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	listers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

// fakePolicyClient serves GetPolicy from a fixed list and records the
// UpdatePolicy requests. The embedded interface makes any other method panic.
type fakePolicyClient struct {
	pb.XASServerClient
	policies  []*pb.Policy
	getErr    error
	updateErr error
	requests  []*pb.UpdatePolicyRequest
}

func (f *fakePolicyClient) GetPolicy(_ context.Context, req *pb.GetPolicyRequest, _ ...grpc.CallOption) (*pb.Policy, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	for _, p := range f.policies {
		if proto.Equal(p.GetId(), req.GetId()) {
			return proto.Clone(p).(*pb.Policy), nil
		}
	}
	return nil, status.Error(codes.NotFound, "policy not found")
}

func (f *fakePolicyClient) UpdatePolicy(_ context.Context, req *pb.UpdatePolicyRequest, _ ...grpc.CallOption) (*pb.Policy, error) {
	f.requests = append(f.requests, proto.Clone(req).(*pb.UpdatePolicyRequest))
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return req.GetPolicy(), nil
}

// newPushPolicyController builds a Controller with just what pushPolicy needs.
func newPushPolicyController(t *testing.T, client pb.XASServerClient) *Controller {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	if err := indexer.Add(&xasv1.RecommenderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "linear-class"},
		Spec:       xasv1.RecommenderClassSpec{Type: "Linear"},
	}); err != nil {
		t.Fatalf("Failed to seed the RecommenderClass: %v", err)
	}
	return &Controller{
		grpcClient:        client,
		recommenderLister: listers.NewRecommenderClassLister(indexer),
		clusterName:       "default",
	}
}

func TestPushPolicy(t *testing.T) {
	minReplicas := int32(2)
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "web"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
			Horizontal: &xasv1.HorizontalScaling{
				MinReplicas: &minReplicas,
				MaxReplicas: 10,
			},
			Scaling: []xasv1.RecommenderDefinition{{Name: "linear", Recommender: "linear-class"}},
		},
	}
	selector := "app=web"

	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	// fromCRD is what pushPolicy builds from sp alone.
	fromCRD := func() *pb.Policy {
		return pb.Policy_builder{
			Id:          id,
			Workload:    pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("Deployment"), Name: new("web"), Namespace: new("prod")}.Build(),
			MinReplicas: new(int32(2)),
			MaxReplicas: new(int32(10)),
			Scaling:     []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("linear"), Recommender: new("linear-class"), Mode: new(""), Type: new("Linear")}.Build()},
			Selector:    new("app=web"),
		}.Build()
	}
	engineMetrics := map[string]*pb.MetricDefinitionList{
		"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("cpu"), Owner: new("vpa")}.Build()}}.Build(),
	}

	tests := []struct {
		name         string
		serverHas    []*pb.Policy
		getErr       error
		updateErr    error
		wantErr      bool
		wantRequests []*pb.UpdatePolicyRequest
	}{
		{
			name: "Creates the policy with an empty ETag when the Server does not have it",
			serverHas: []*pb.Policy{
				pb.Policy_builder{Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("other")}.Build(), Etag: new("other-etag")}.Build(),
			},
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{Policy: fromCRD(), AllowMissing: new(true)}.Build()},
		},
		{
			name: "Sends the stored ETag and keeps the engine's metrics when the policy exists",
			serverHas: []*pb.Policy{
				pb.Policy_builder{Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("other")}.Build(), Etag: new("other-etag")}.Build(),
				pb.Policy_builder{
					Id: id,
					// Outdated CRD fields: overwritten by the ScalingPolicy.
					MaxReplicas:        new(int32(3)),
					Selector:           new("app=old"),
					RecommenderMetrics: engineMetrics,
					Etag:               new("v1"),
				}.Build(),
			},
			wantRequests: func() []*pb.UpdatePolicyRequest {
				want := fromCRD()
				want.SetRecommenderMetrics(engineMetrics)
				want.SetEtag("v1")
				return []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{Policy: want, AllowMissing: new(true)}.Build()}
			}(),
		},
		{
			name: "Skips UpdatePolicy when the server already has the identical policy",
			serverHas: func() []*pb.Policy {
				stored := fromCRD()
				stored.SetRecommenderMetrics(engineMetrics)
				stored.SetEtag("v1")
				return []*pb.Policy{stored}
			}(),
			wantRequests: nil,
		},
		{
			name:    "Does not write when the policy cannot be read",
			getErr:  errors.New("server unavailable"),
			wantErr: true,
		},
		{
			name:         "Returns the error of a rejected write so the policy is requeued",
			updateErr:    errors.New("etag mismatch"),
			wantErr:      true,
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{Policy: fromCRD(), AllowMissing: new(true)}.Build()},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakePolicyClient{policies: tc.serverHas, getErr: tc.getErr, updateErr: tc.updateErr}
			c := newPushPolicyController(t, client)

			err := c.pushPolicy(t.Context(), sp, selector)

			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Fatalf("pushPolicy() error = %v, wantErr %v", err, tc.wantErr)
			}
			if diff := cmp.Diff(tc.wantRequests, client.requests, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
				t.Errorf("UpdatePolicy requests mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// storeClient serves the policy calls of pushPolicy from a single stored
// policy, mimicking the Server's behavior of dropping the metrics owned by
// recommenders that are no longer in the policy on UpdatePolicy and
// round-tripping through protobuf wire encoding.
type storeClient struct {
	pb.XASServerClient
	policy      *pb.Policy
	updateCount int
}

func (c *storeClient) GetPolicy(_ context.Context, req *pb.GetPolicyRequest, _ ...grpc.CallOption) (*pb.Policy, error) {
	if c.policy == nil || !proto.Equal(c.policy.GetId(), req.GetId()) {
		return nil, status.Error(codes.NotFound, "policy not found")
	}
	b, err := proto.Marshal(c.policy)
	if err != nil {
		return nil, err
	}
	out := &pb.Policy{}
	if err := proto.Unmarshal(b, out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *storeClient) UpdatePolicy(_ context.Context, req *pb.UpdatePolicyRequest, _ ...grpc.CallOption) (*pb.Policy, error) {
	c.updateCount++
	p := proto.Clone(req.GetPolicy()).(*pb.Policy)
	names := make(map[string]bool, len(p.GetScaling()))
	for _, r := range p.GetScaling() {
		names[r.GetName()] = true
	}
	for rName := range p.GetRecommenderMetrics() {
		if !names[rName] {
			delete(p.GetRecommenderMetrics(), rName)
		}
	}
	p.SetEtag("etag-v1")
	c.policy = p
	return proto.Clone(p).(*pb.Policy), nil
}

// TestPushPolicyRemovedRecommenderOwnedMetrics checks that removing a
// recommender from the ScalingPolicy drops the metrics it owns on the Server,
// although pushPolicy copies all the owned metrics from the Server's copy.
func TestPushPolicyRemovedRecommenderOwnedMetrics(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	owned := func(owner string) *pb.MetricDefinitionList {
		return pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("cpu-target"), Owner: new(owner)}.Build()}}.Build()
	}
	// The Server has the policy with a vpa recommender and the metrics it owns.
	s := &storeClient{policy: pb.Policy_builder{
		Id:      id,
		Scaling: []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("linear")}.Build(), pb.RecommenderDefinition_builder{Name: new("vpa-sizing")}.Build()},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"linear":     owned("linear"),
			"vpa-sizing": owned("vpa-sizing"),
		},
	}.Build()}

	// The user removes vpa-sizing from the ScalingPolicy.
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "web"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
			Horizontal:     &xasv1.HorizontalScaling{MaxReplicas: 10},
			Scaling:        []xasv1.RecommenderDefinition{{Name: "linear", Recommender: "linear-class"}},
		},
	}
	c := newPushPolicyController(t, s)
	if err := c.pushPolicy(t.Context(), sp, "app=web"); err != nil {
		t.Fatalf("pushPolicy() error = %v", err)
	}

	got := s.policy
	if got == nil {
		t.Fatal("policy not found")
	}
	want := map[string]*pb.MetricDefinitionList{"linear": owned("linear")}
	if diff := cmp.Diff(want, got.GetRecommenderMetrics(), protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("RecommenderMetrics mismatch (-want +got):\n%s", diff)
	}
}

// TestPushPolicySkipsUnchangedRoundTrip checks that repeated pushPolicy calls
// with an unchanged ScalingPolicy and selector (including after status-only
// updates or periodic polling) do not issue redundant UpdatePolicy RPCs, while
// real changes to the policy or selector do.
func TestPushPolicySkipsUnchangedRoundTrip(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "web"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
			Horizontal:     &xasv1.HorizontalScaling{MaxReplicas: 10},
			Metrics: []xasv1.MetricDefinition{
				{
					Name:     "cpu",
					Provider: "kubelet",
					Aggregation: &xasv1.Aggregation{
						Series: []xasv1.SeriesAggregation{{Op: "Avg", Label: "xas.dev/pod"}},
					},
				},
			},
			Scaling: []xasv1.RecommenderDefinition{{Name: "linear", Recommender: "linear-class"}},
		},
	}
	s := &storeClient{}
	c := newPushPolicyController(t, s)

	if err := c.pushPolicy(t.Context(), sp, "app=web"); err != nil {
		t.Fatalf("First pushPolicy() error = %v", err)
	}
	if s.updateCount != 1 {
		t.Fatalf("UpdatePolicy count after create = %d, want 1", s.updateCount)
	}

	// A status-only change or periodic re-sync must not call UpdatePolicy.
	spStatusUpdated := sp.DeepCopy()
	spStatusUpdated.Status.CurrentReplicas = 3
	spStatusUpdated.Status.MetricStatuses = []xasv1.MetricStatus{{Name: "cpu", Value: "0.5"}}
	if err := c.pushPolicy(t.Context(), spStatusUpdated, "app=web"); err != nil {
		t.Fatalf("Unchanged pushPolicy() error = %v", err)
	}
	if s.updateCount != 1 {
		t.Fatalf("UpdatePolicy count after unchanged push = %d, want 1", s.updateCount)
	}

	// A selector change must call UpdatePolicy.
	if err := c.pushPolicy(t.Context(), spStatusUpdated, "app=web-v2"); err != nil {
		t.Fatalf("Selector-changed pushPolicy() error = %v", err)
	}
	if s.updateCount != 2 {
		t.Fatalf("UpdatePolicy count after selector change = %d, want 2", s.updateCount)
	}
}

func TestPushPolicySyncsAggregation(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "web"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
			Horizontal:     &xasv1.HorizontalScaling{MaxReplicas: 10},
			Metrics: []xasv1.MetricDefinition{
				{
					Name:     "cpu",
					Provider: "kubelet",
					Aggregation: &xasv1.Aggregation{
						Temporal: &xasv1.TemporalAggregation{
							Op:     "Max",
							Window: metav1.Duration{Duration: time.Minute},
						},
						Series: []xasv1.SeriesAggregation{
							{Op: "Sum", Label: "xas.dev/container"},
							{Op: "Avg", Label: "xas.dev/pod"},
						},
					},
				},
			},
		},
	}

	client := &fakePolicyClient{}
	c := newPushPolicyController(t, client)
	if err := c.pushPolicy(t.Context(), sp, "app=web"); err != nil {
		t.Fatalf("pushPolicy() error = %v", err)
	}
	if len(client.requests) != 1 {
		t.Fatalf("got %d UpdatePolicy requests, want 1", len(client.requests))
	}

	wantMetrics := []*pb.MetricDefinition{
		pb.MetricDefinition_builder{
			Name:     new("cpu"),
			Provider: new("kubelet"),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("Max"),
					Window: durationpb.New(time.Minute),
				}.Build(),
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Sum"), Label: new("xas.dev/container")}.Build(),
					pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
				},
			}.Build(),
		}.Build(),
	}
	if diff := cmp.Diff(wantMetrics, client.requests[0].GetPolicy().GetMetrics(), protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("synced Metrics mismatch (-want +got):\n%s", diff)
	}
}

func TestPushPolicySyncsUtilizationAggregation(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "web"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
			Horizontal:     &xasv1.HorizontalScaling{MaxReplicas: 10},
			Metrics: []xasv1.MetricDefinition{
				{
					Name:     "cpu_utilization",
					Provider: "kubelet",
					Params:   map[string]string{"type": "cpu"},
					Aggregation: &xasv1.Aggregation{
						Series: []xasv1.SeriesAggregation{
							{Op: "Utilization", Label: "xas.dev/container"},
							{Op: "Avg", Label: "xas.dev/pod"},
						},
					},
				},
				{
					Name:     "memory_utilization",
					Provider: "kubelet",
					Params:   map[string]string{"type": "memory"},
					Aggregation: &xasv1.Aggregation{
						Series: []xasv1.SeriesAggregation{
							{Op: "Utilization", Label: "xas.dev/container"},
							{Op: "Avg", Label: "xas.dev/pod"},
						},
					},
				},
			},
		},
	}

	client := &fakePolicyClient{}
	c := newPushPolicyController(t, client)
	if err := c.pushPolicy(t.Context(), sp, "app=web"); err != nil {
		t.Fatalf("Unexpected pushPolicy error: %v", err)
	}
	if len(client.requests) != 1 {
		t.Fatalf("Got %d UpdatePolicy requests, want 1", len(client.requests))
	}

	wantMetrics := []*pb.MetricDefinition{
		pb.MetricDefinition_builder{
			Name:     new("cpu_utilization"),
			Provider: new("kubelet"),
			Params:   map[string]string{"type": "cpu"},
			Aggregation: pb.Aggregation_builder{
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new("xas.dev/container")}.Build(),
					pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
				},
			}.Build(),
		}.Build(),
		pb.MetricDefinition_builder{
			Name:     new("memory_utilization"),
			Provider: new("kubelet"),
			Params:   map[string]string{"type": "memory"},
			Aggregation: pb.Aggregation_builder{
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new("xas.dev/container")}.Build(),
					pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
				},
			}.Build(),
		}.Build(),
	}
	if diff := cmp.Diff(wantMetrics, client.requests[0].GetPolicy().GetMetrics(), protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("Synced utilization metrics mismatch (-want +got):\n%s", diff)
	}
}

func TestPushPolicySyncsLabelFiltering(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "web"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
			Horizontal:     &xasv1.HorizontalScaling{MaxReplicas: 10},
			Metrics: []xasv1.MetricDefinition{
				{
					Name:     "api_latency",
					Provider: "prometheus",
					Label: &xasv1.LabelFiltering{
						Filter: map[string]string{"path": "/api"},
						Drop:   []string{"path", "method"},
					},
				},
			},
		},
	}

	client := &fakePolicyClient{}
	c := newPushPolicyController(t, client)
	if err := c.pushPolicy(t.Context(), sp, "app=web"); err != nil {
		t.Fatalf("pushPolicy() error = %v", err)
	}
	if len(client.requests) != 1 {
		t.Fatalf("got %d UpdatePolicy requests, want 1", len(client.requests))
	}

	wantMetrics := []*pb.MetricDefinition{
		pb.MetricDefinition_builder{
			Name:     new("api_latency"),
			Provider: new("prometheus"),
			Label: pb.LabelFiltering_builder{
				Filter: map[string]string{"path": "/api"},
				Drop:   []string{"path", "method"},
			}.Build(),
		}.Build(),
	}
	if diff := cmp.Diff(wantMetrics, client.requests[0].GetPolicy().GetMetrics(), protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("synced Metrics mismatch (-want +got):\n%s", diff)
	}
}

func TestPushPolicyHorizontalScaling(t *testing.T) {
	zero := int32(0)
	three := int32(3)
	tests := []struct {
		name       string
		horizontal *xasv1.HorizontalScaling
		wantHasMin bool
		wantMin    int32
		wantHasMax bool
		wantMax    int32
	}{
		{
			name:       "Omitted horizontal leaves replica bounds unset",
			horizontal: nil,
			wantHasMin: false,
			wantHasMax: false,
		},
		{
			name:       "Horizontal without minReplicas defaults minReplicas to 1",
			horizontal: &xasv1.HorizontalScaling{MaxReplicas: 10},
			wantHasMin: true,
			wantMin:    1,
			wantHasMax: true,
			wantMax:    10,
		},
		{
			name:       "Horizontal with explicit minReplicas 0 sets minReplicas to 0",
			horizontal: &xasv1.HorizontalScaling{MinReplicas: &zero, MaxReplicas: 5},
			wantHasMin: true,
			wantMin:    0,
			wantHasMax: true,
			wantMax:    5,
		},
		{
			name:       "Horizontal with explicit minReplicas sets minReplicas",
			horizontal: &xasv1.HorizontalScaling{MinReplicas: &three, MaxReplicas: 12},
			wantHasMin: true,
			wantMin:    3,
			wantHasMax: true,
			wantMax:    12,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sp := &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "web"},
				Spec: xasv1.ScalingPolicySpec{
					ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
					Horizontal:     tc.horizontal,
				},
			}
			client := &fakePolicyClient{}
			c := newPushPolicyController(t, client)
			if err := c.pushPolicy(t.Context(), sp, "app=web"); err != nil {
				t.Fatalf("pushPolicy() error = %v", err)
			}
			if len(client.requests) != 1 {
				t.Fatalf("got %d UpdatePolicy requests, want 1", len(client.requests))
			}
			got := client.requests[0].GetPolicy()
			if got.HasMinReplicas() != tc.wantHasMin || got.GetMinReplicas() != tc.wantMin {
				t.Errorf("MinReplicas = (%v, %d), want (%v, %d)", got.HasMinReplicas(), got.GetMinReplicas(), tc.wantHasMin, tc.wantMin)
			}
			if got.HasMaxReplicas() != tc.wantHasMax || got.GetMaxReplicas() != tc.wantMax {
				t.Errorf("MaxReplicas = (%v, %d), want (%v, %d)", got.HasMaxReplicas(), got.GetMaxReplicas(), tc.wantHasMax, tc.wantMax)
			}
		})
	}
}
