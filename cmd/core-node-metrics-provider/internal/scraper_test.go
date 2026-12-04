package internal

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

// TestShouldScrape checks that every running pod is scraped, whatever its
// readiness or whether it is shutting down: the xAS Server decides which
// samples are considered.
func TestShouldScrape(t *testing.T) {
	now := metav1.Now()
	tests := []struct {
		name string
		pod  corev1.Pod
		want bool
	}{
		{
			name: "running and ready",
			pod:  corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}},
			want: true,
		},
		{
			name: "running, not ready",
			pod:  corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}}},
			want: true,
		},
		{
			name: "pending",
			pod:  corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}},
			want: false,
		},
		{
			name: "succeeded",
			pod:  corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
			want: false,
		},
		{
			name: "running, terminating",
			pod:  corev1.Pod{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
			want: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldScrape(&tc.pod); got != tc.want {
				t.Errorf("shouldScrape() = %v, want %v", got, tc.want)
			}
		})
	}
}

// failingXASClient is an xAS Server client whose ListPolicies fails.
type failingXASClient struct {
	pb.XASServerClient
	err error
}

func (c *failingXASClient) ListPolicies(context.Context, *pb.ListPoliciesRequest, ...grpc.CallOption) (*pb.ListPoliciesResponse, error) {
	return nil, c.err
}

// TestReconcileError checks that a failed reconcile returns the error and
// leaves the receivers and the scrapers unchanged.
func TestReconcileError(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "server_unavailable", err: status.Error(codes.Unavailable, "")},
		{name: "context_canceled", err: context.Canceled},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := &CoreNodeMetricsProvider{grpcClient: &failingXASClient{err: tc.err}}
				running := target{exporter: exporterPrometheus, url: "http://a", interval: testInterval}
				rcv := receivers{running: nil}
				p.receivers.Store(&rcv)
				scrapers := newScraperSet(func(context.Context, target) {})
				t.Cleanup(scrapers.stop)
				scrapers.sync(t.Context(), []target{running})

				err := p.reconcile(t.Context(), scrapers)

				if !errors.Is(err, tc.err) {
					t.Errorf("reconcile() = %v, want %v", err, tc.err)
				}
				if p.receivers.Load() != &rcv {
					t.Errorf("reconcile() replaced the receivers")
				}
				if _, ok := scrapers.running[running]; !ok || len(scrapers.running) != 1 {
					t.Errorf("reconcile() changed the scrapers: %d running", len(scrapers.running))
				}
			})
		})
	}
}
