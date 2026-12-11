package internal

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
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
				workqueue.DefaultTypedControllerRateLimiter[policyID](),
				workqueue.TypedRateLimitingQueueConfig[policyID]{Name: "TestScalingPolicies"},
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
