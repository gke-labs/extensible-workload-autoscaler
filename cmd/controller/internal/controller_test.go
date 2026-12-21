package internal

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
	xasfake "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned/fake"
	xaslisters "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

func TestPolicyEqual(t *testing.T) {
	now := metav1.Now()
	base := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "prod",
			Name:            "web",
			ResourceVersion: "1",
			Generation:      1,
		},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
			Horizontal:     &xasv1.HorizontalScaling{MaxReplicas: 10},
		},
	}

	tests := []struct {
		name   string
		update func(*xasv1.ScalingPolicy)
		want   bool
	}{
		{
			name:   "resync",
			update: func(*xasv1.ScalingPolicy) {},
			want:   true,
		},
		{
			name: "status_only_update",
			update: func(p *xasv1.ScalingPolicy) {
				p.ResourceVersion = "2"
				p.Status.CurrentReplicas = 3
				p.Status.DesiredReplicas = 4
				p.Status.MetricStatuses = []xasv1.MetricStatus{{Name: "cpu", Value: "0.5"}}
			},
			want: true,
		},
		{
			name: "metadata_only_update",
			update: func(p *xasv1.ScalingPolicy) {
				p.ResourceVersion = "2"
				p.Labels = map[string]string{"env": "prod"}
				p.Annotations = map[string]string{"note": "updated"}
				p.Finalizers = []string{xasFinalizer}
			},
			want: true,
		},
		{
			name: "generation_changed",
			update: func(p *xasv1.ScalingPolicy) {
				p.ResourceVersion = "2"
				p.Generation = 2
			},
			want: false,
		},
		{
			name: "spec_changed",
			update: func(p *xasv1.ScalingPolicy) {
				p.ResourceVersion = "2"
				p.Spec.Horizontal.MaxReplicas = 20
			},
			want: false,
		},
		{
			name: "deletion_timestamp_set",
			update: func(p *xasv1.ScalingPolicy) {
				p.ResourceVersion = "2"
				p.DeletionTimestamp = &now
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			updated := base.DeepCopy()
			tc.update(updated)
			if got := policyEqual(base, updated); got != tc.want {
				t.Errorf("policyEqual() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPolicyEventHandler(t *testing.T) {
	now := metav1.Now()
	base := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "prod",
			Name:            "web",
			ResourceVersion: "1",
			Generation:      1,
		},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "web", APIVersion: "apps/v1"},
			Horizontal:     &xasv1.HorizontalScaling{MaxReplicas: 10},
		},
	}

	statusUpdated := base.DeepCopy()
	statusUpdated.ResourceVersion = "2"
	statusUpdated.Status.DesiredReplicas = 5
	statusUpdated.Status.MetricStatuses = []xasv1.MetricStatus{{Name: "cpu", Value: "0.75"}}

	specUpdated := base.DeepCopy()
	specUpdated.ResourceVersion = "2"
	specUpdated.Generation = 2
	specUpdated.Spec.Horizontal.MaxReplicas = 20

	deleting := base.DeepCopy()
	deleting.ResourceVersion = "2"
	deleting.DeletionTimestamp = &now

	tests := []struct {
		name    string
		event   func(cache.ResourceEventHandler)
		wantLen int
	}{
		{
			name:    "add",
			event:   func(h cache.ResourceEventHandler) { h.OnAdd(base, false) },
			wantLen: 1,
		},
		{
			name:    "delete",
			event:   func(h cache.ResourceEventHandler) { h.OnDelete(base) },
			wantLen: 1,
		},
		{
			name:    "spec_update",
			event:   func(h cache.ResourceEventHandler) { h.OnUpdate(base, specUpdated) },
			wantLen: 1,
		},
		{
			name:    "deletion_timestamp_update",
			event:   func(h cache.ResourceEventHandler) { h.OnUpdate(base, deleting) },
			wantLen: 1,
		},
		{
			name:    "status_only_update",
			event:   func(h cache.ResourceEventHandler) { h.OnUpdate(base, statusUpdated) },
			wantLen: 0,
		},
		{
			name:    "resync",
			event:   func(h cache.ResourceEventHandler) { h.OnUpdate(base, base) },
			wantLen: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q := workqueue.NewTypedRateLimitingQueueWithConfig(
				workqueue.DefaultTypedControllerRateLimiter[policy.ID](),
				workqueue.TypedRateLimitingQueueConfig[policy.ID]{Name: "TestScalingPolicies"},
			)
			t.Cleanup(q.ShutDown)

			c := &Controller{workqueue: q}
			tc.event(c.policyEventHandler())

			if got := q.Len(); got != tc.wantLen {
				t.Errorf("Workqueue length = %d, want %d", got, tc.wantLen)
			}
		})
	}
}

func TestGetTargetStateDaemonSet(t *testing.T) {
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "prod",
			Name:      "agent",
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "agent"},
			},
		},
		Status: appsv1.DaemonSetStatus{
			DesiredNumberScheduled: 3,
		},
	}
	dsNoSelector := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "prod",
			Name:      "no-selector",
		},
	}

	daemonSets := map[string]*appsv1.DaemonSet{
		"/apis/apps/v1/namespaces/prod/daemonsets/agent":       ds,
		"/apis/apps/v1/namespaces/prod/daemonsets/no-selector": dsNoSelector,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if obj, ok := daemonSets[r.URL.Path]; ok {
			_ = json.NewEncoder(w).Encode(obj)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(&metav1.Status{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
			Status:   metav1.StatusFailure,
			Reason:   metav1.StatusReasonNotFound,
			Code:     http.StatusNotFound,
			Message:  "not found",
		})
	}))
	t.Cleanup(srv.Close)

	kubeClient, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatalf("Creating kube client: %v", err)
	}
	c := &Controller{kubeclientset: kubeClient}

	tests := []struct {
		name         string
		ref          xasv1.CrossVersionObjectReference
		wantSelector string
		wantReplicas int32
		wantErr      bool
	}{
		{
			name:         "apps_v1_daemonset",
			ref:          xasv1.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "agent"},
			wantSelector: "app=agent",
			wantReplicas: 3,
		},
		{
			name:         "default_apiversion_daemonset",
			ref:          xasv1.CrossVersionObjectReference{Kind: "DaemonSet", Name: "agent"},
			wantSelector: "app=agent",
			wantReplicas: 3,
		},
		{
			name:    "missing_daemonset",
			ref:     xasv1.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "does-not-exist"},
			wantErr: true,
		},
		{
			name:    "daemonset_without_selector",
			ref:     xasv1.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "no-selector"},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			policy := &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-policy"},
				Spec:       xasv1.ScalingPolicySpec{ScaleTargetRef: tc.ref},
			}
			got, err := c.getTargetState(policy)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Expected error, got target %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if got.selector != tc.wantSelector {
				t.Errorf("Selector = %q, want %q", got.selector, tc.wantSelector)
			}
			if got.currentReplicas != tc.wantReplicas {
				t.Errorf("CurrentReplicas = %d, want %d", got.currentReplicas, tc.wantReplicas)
			}
			if got.scale != nil {
				t.Errorf("Expected nil scale for DaemonSet, got %+v", got.scale)
			}
		})
	}
}

func TestActuateDaemonSetSkipsHorizontalScaling(t *testing.T) {
	c := &Controller{}
	policy := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-policy"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "agent"},
		},
	}
	target := &targetState{
		name:            "agent",
		selector:        "app=agent",
		currentReplicas: 3,
		scale:           nil,
	}
	rec := pb.Recommendation_builder{Replicas: new(int32(5))}.Build()

	if err := c.actuate(policy, target, target.selector, rec); err != nil {
		t.Fatalf("Expected actuate to skip horizontal scaling for DaemonSet, got error: %v", err)
	}
}

type fakeRecClient struct {
	pb.XASServerClient
	rec           *pb.ArbitratedRecommendation
	onGetRec      func()
	onDeletePol   func()
	deletedPolicy *pb.PolicyId
}

func (f *fakeRecClient) GetArbitratedRecommendation(context.Context, *pb.GetArbitratedRecommendationRequest, ...grpc.CallOption) (*pb.ArbitratedRecommendation, error) {
	if f.onGetRec != nil {
		f.onGetRec()
	}
	return f.rec, nil
}

func (f *fakeRecClient) DeletePolicy(_ context.Context, req *pb.DeletePolicyRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	if f.onDeletePol != nil {
		f.onDeletePol()
	}
	f.deletedPolicy = req.GetId()
	return &emptypb.Empty{}, nil
}

func TestHandleRecommendationColdStartBeforeReconcile(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-policy"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{
				APIVersion: "apps/v1",
				Kind:       "DaemonSet",
				Name:       "agent",
			},
		},
	}
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent"},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "agent"}},
		},
		Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 2},
	}

	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := indexer.Add(sp); err != nil {
		t.Fatal(err)
	}

	kubeClient := k8sfake.NewClientset(ds)
	xasClient := xasfake.NewSimpleClientset(sp)
	c := &Controller{
		clusterName:    "default",
		kubeclientset:  kubeClient,
		xasclientset:   xasClient,
		policiesLister: xaslisters.NewScalingPolicyLister(indexer),
		state:          NewState(),
	}

	rec := pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new("agent"),
				Requests:      map[string]string{"memory": "256Mi"},
			}.Build(),
		},
	}.Build()
	evt := pb.ArbitratedRecommendationsEvent_builder{
		Id:             pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("agent-policy")}.Build(),
		Recommendation: rec,
	}.Build()

	// handleRecommendation runs BEFORE reconcilePolicy has ever cached the selector.
	if err := c.handleRecommendation(evt); err != nil {
		t.Fatalf("handleRecommendation() before reconcilePolicy error = %v", err)
	}

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-1", Labels: map[string]string{"app": "agent"}}}
	gotRec := c.state.recommendationForPod(pod)
	if gotRec == nil || len(gotRec.GetWorkloadResources()) != 1 || gotRec.GetWorkloadResources()[0].GetRequests()["memory"] != "256Mi" {
		t.Fatalf("recommendationForPod() after cold-start handleRecommendation = %v, want memory=256Mi", gotRec)
	}
	if !c.state.isRecommendationSynced(policy.ID{Cluster: "default", Namespace: "prod", Name: "agent-policy"}) {
		t.Errorf("isRecommendationSynced() = false, want true")
	}

	// Verify syncInitialRecommendation also seeds when recommendation was not yet synced.
	c.state = NewState()
	c.grpcClient = &fakeRecClient{
		rec: pb.ArbitratedRecommendation_builder{Recommendation: rec}.Build(),
	}
	id := policy.ID{Cluster: "default", Namespace: "prod", Name: "agent-policy"}
	c.state.setSelector(id, "app=agent")
	target := &targetState{name: "agent", selector: "app=agent", currentReplicas: 2}
	if err := c.syncInitialRecommendation(id, sp, target, "app=agent"); err != nil {
		t.Fatalf("syncInitialRecommendation() error = %v", err)
	}
	if got := c.state.recommendationForPod(pod); got == nil || len(got.GetWorkloadResources()) != 1 {
		t.Fatalf("recommendationForPod() after syncInitialRecommendation = %v, want populated recommendation", got)
	}

	// Once synced, syncInitialRecommendation must be a no-op and never overwrite
	// a cached streamed recommendation with a nil/stale GetArbitratedRecommendation response.
	c.grpcClient = &fakeRecClient{rec: pb.ArbitratedRecommendation_builder{}.Build()}
	if err := c.syncInitialRecommendation(id, sp, target, "app=agent"); err != nil {
		t.Fatalf("syncInitialRecommendation(already synced) error = %v", err)
	}
	if got := c.state.recommendationForPod(pod); got == nil || got.GetWorkloadResources()[0].GetRequests()["memory"] != "256Mi" {
		t.Fatalf("recommendationForPod() was clobbered by syncInitialRecommendation: got %v, want 256Mi", got)
	}
}

func TestUpdateStatusRetriesOnConflict(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-policy", ResourceVersion: "1"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{
				APIVersion: "apps/v1",
				Kind:       "DaemonSet",
				Name:       "agent",
			},
		},
	}
	xasClient := xasfake.NewSimpleClientset(sp)
	conflicts := 0
	xasClient.PrependReactor("update", "scalingpolicies", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "status" && conflicts == 0 {
			conflicts++
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "xas.io", Resource: "scalingpolicies"}, sp.Name, nil)
		}
		return false, nil, nil
	})

	c := &Controller{
		clusterName:  "default",
		xasclientset: xasClient,
		state:        NewState(),
	}
	recResp := pb.ArbitratedRecommendation_builder{
		Explanation: []*pb.RecommenderStatus{
			pb.RecommenderStatus_builder{Name: new("agent_sizer"), Type: new("DaemonSet"), Mode: new("Active")}.Build(),
		},
	}.Build()
	target := &targetState{name: "agent", selector: "app=agent", currentReplicas: 2}

	if err := c.updateStatus(sp, target, "app=agent", recResp); err != nil {
		t.Fatalf("updateStatus() error = %v, want conflict retry to succeed", err)
	}
	if conflicts != 1 {
		t.Fatalf("Injected conflicts = %d, want 1", conflicts)
	}
	got, err := xasClient.XASV1().ScalingPolicies("prod").Get(t.Context(), "agent-policy", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Status.Recommendations) != 1 || got.Status.Recommendations[0].RecommenderName != "agent_sizer" {
		t.Errorf("Persisted status recommendations after conflict retry = %+v, want [agent_sizer]", got.Status.Recommendations)
	}
}

func TestReconcileDeletePreventsHandleRecommendationResurrection(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-policy"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{
				APIVersion: "apps/v1",
				Kind:       "DaemonSet",
				Name:       "agent",
			},
		},
	}
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent"},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "agent"}},
		},
		Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 2},
	}

	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := indexer.Add(sp); err != nil {
		t.Fatal(err)
	}

	inGetTarget := make(chan struct{})
	releaseGetTarget := make(chan struct{})
	kubeClient := k8sfake.NewClientset(ds)
	kubeClient.PrependReactor("get", "daemonsets", func(k8stesting.Action) (bool, runtime.Object, error) {
		close(inGetTarget)
		<-releaseGetTarget
		return false, nil, nil
	})
	xasClient := xasfake.NewSimpleClientset(sp)
	fakeGRPC := &fakeRecClient{}
	c := &Controller{
		clusterName:    "default",
		kubeclientset:  kubeClient,
		xasclientset:   xasClient,
		policiesLister: xaslisters.NewScalingPolicyLister(indexer),
		grpcClient:     fakeGRPC,
		state:          NewState(),
	}

	id := policy.ID{Cluster: "default", Namespace: "prod", Name: "agent-policy"}
	rec := pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new("agent"),
				Requests:      map[string]string{"memory": "512Mi"},
			}.Build(),
		},
	}.Build()
	evt := pb.ArbitratedRecommendationsEvent_builder{
		Id:             id.Proto(),
		Recommendation: rec,
	}.Build()

	// Start handleRecommendation; it acquires the policy lock and blocks in getTargetState.
	handleErr := make(chan error, 1)
	go func() {
		handleErr <- c.handleRecommendation(evt)
	}()
	<-inGetTarget

	// Mark policy as deleting in the informer cache and launch reconcileDelete concurrently.
	// reconcileDelete must wait on the SAME per-policy lock rather than deleting State early.
	now := metav1.Now()
	deleting := sp.DeepCopy()
	deleting.DeletionTimestamp = &now
	if err := indexer.Update(deleting); err != nil {
		t.Fatal(err)
	}

	deleteDone := make(chan error, 1)
	go func() {
		deleteDone <- c.reconcileDelete(id)
	}()

	// Release getTargetState; handleRecommendation must observe the deletion and
	// never resurrect c.state, and reconcileDelete must clean up cleanly.
	close(releaseGetTarget)
	if err := <-handleErr; err != nil {
		t.Fatalf("handleRecommendation() error = %v", err)
	}
	if err := <-deleteDone; err != nil {
		t.Fatalf("reconcileDelete() error = %v", err)
	}

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-1", Labels: map[string]string{"app": "agent"}}}
	if got := c.state.recommendationForPod(pod); got != nil {
		t.Fatalf("recommendationForPod() after concurrent delete = %v, want nil (deleted policy resurrected)", got)
	}
	c.state.mu.RLock()
	remainingStates := len(c.state.policyStates)
	remainingLocks := len(c.state.locks)
	c.state.mu.RUnlock()
	if remainingStates != 0 {
		t.Errorf("Remaining policyStates after delete = %d, want 0", remainingStates)
	}
	if remainingLocks != 0 {
		t.Errorf("Remaining lock entries after release = %d, want 0", remainingLocks)
	}
}

func TestSyncInitialRecommendationSkipsDeletingPolicy(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-policy"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{
				APIVersion: "apps/v1",
				Kind:       "DaemonSet",
				Name:       "agent",
			},
		},
	}
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := indexer.Add(sp); err != nil {
		t.Fatal(err)
	}

	rec := pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new("agent"),
				Requests:      map[string]string{"memory": "256Mi"},
			}.Build(),
		},
	}.Build()
	// Simulate policy deletion landing in the informer cache while
	// GetArbitratedRecommendation is in flight.
	fakeGRPC := &fakeRecClient{
		rec: pb.ArbitratedRecommendation_builder{Recommendation: rec}.Build(),
		onGetRec: func() {
			_ = indexer.Delete(sp)
		},
	}
	c := &Controller{
		clusterName:    "default",
		xasclientset:   xasfake.NewSimpleClientset(sp),
		policiesLister: xaslisters.NewScalingPolicyLister(indexer),
		grpcClient:     fakeGRPC,
		state:          NewState(),
	}

	id := policy.ID{Cluster: "default", Namespace: "prod", Name: "agent-policy"}
	target := &targetState{name: "agent", selector: "app=agent", currentReplicas: 2}
	if err := c.syncInitialRecommendation(id, sp, target, "app=agent"); err != nil {
		t.Fatalf("syncInitialRecommendation() error = %v", err)
	}

	c.state.mu.RLock()
	remainingStates := len(c.state.policyStates)
	c.state.mu.RUnlock()
	if remainingStates != 0 {
		t.Errorf("Remaining policyStates after syncInitialRecommendation saw deletion = %d, want 0", remainingStates)
	}
}

func TestReconcileVerticalActuationEvictsAsyncInfeasiblePod(t *testing.T) {
	sp := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "agent-policy"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{
				APIVersion: "apps/v1",
				Kind:       "DaemonSet",
				Name:       "agent",
			},
			Vertical: &xasv1.VerticalScaling{
				ActuationPolicy: &xasv1.ActuationPolicy{
					InPlaceFallback: "EvictOnFailure",
				},
			},
		},
	}
	now := metav1.Now()
	infeasiblePod := newPod(
		withMeta("prod", "agent-infeasible", map[string]string{"app": "agent"}),
		withContainer("app", rl("cpu", "500"), nil),
		withCondition(corev1.PodResizePending, corev1.ConditionTrue, corev1.PodReasonInfeasible),
	)
	terminatingPod := newPod(
		withMeta("prod", "agent-terminating", map[string]string{"app": "agent"}),
		withContainer("app", rl("cpu", "500"), nil),
		withCondition(corev1.PodResizePending, corev1.ConditionTrue, corev1.PodReasonInfeasible),
	)
	terminatingPod.DeletionTimestamp = &now
	healthyPod := newPod(
		withMeta("prod", "agent-healthy", map[string]string{"app": "agent"}),
		withContainer("app", rl("cpu", "500"), nil),
	)

	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := indexer.Add(sp); err != nil {
		t.Fatal(err)
	}

	kubeClient := k8sfake.NewClientset(infeasiblePod, terminatingPod, healthyPod)
	var deletedPods []string
	var patchedPods []string
	kubeClient.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		deletedPods = append(deletedPods, action.(k8stesting.DeleteAction).GetName())
		return false, nil, nil
	})
	kubeClient.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		patchedPods = append(patchedPods, action.(k8stesting.PatchAction).GetName())
		return false, nil, nil
	})

	c := &Controller{
		clusterName:    "default",
		kubeclientset:  kubeClient,
		policiesLister: xaslisters.NewScalingPolicyLister(indexer),
		state:          NewState(),
	}
	id := policy.ID{Cluster: "default", Namespace: "prod", Name: "agent-policy"}
	rec := pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new("app"),
				Requests:      map[string]string{"cpu": "500"},
			}.Build(),
		},
	}.Build()
	c.state.setSelector(id, "app=agent")
	c.state.setRecommendation(id, rec)

	// Reconcile vertical actuation with unchanged steady-state recommendation:
	// must evict agent-infeasible, skip already-terminating agent-terminating,
	// and issue zero patches against already-matching agent-healthy.
	c.reconcileVerticalActuation(id, "app=agent")

	if len(deletedPods) != 1 || deletedPods[0] != "agent-infeasible" {
		t.Errorf("Deleted pods = %v, want [agent-infeasible]", deletedPods)
	}
	if len(patchedPods) != 0 {
		t.Errorf("Patched pods = %v, want none (healthy pod already matches recommendation)", patchedPods)
	}
}
