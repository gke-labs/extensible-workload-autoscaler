package internal

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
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
			got, err := c.getTargetState(t.Context(), policy)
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

	if err := c.actuate(t.Context(), policy, target, target.selector, rec); err != nil {
		t.Fatalf("Expected actuate to skip horizontal scaling for DaemonSet, got error: %v", err)
	}
}
