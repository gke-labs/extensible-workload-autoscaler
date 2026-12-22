package internal

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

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
			name: "running_and_ready",
			pod:  corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}},
			want: true,
		},
		{
			name: "running_not_ready",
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
			name: "running_terminating",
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
				t.Cleanup(func() { scrapers.stop(context.Background()) })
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

// testPodLister returns a pod lister over the given pods, as the cache of a
// pod informer would.
func testPodLister(t *testing.T, pods ...*corev1.Pod) corelisters.PodLister {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, pod := range pods {
		if err := indexer.Add(pod); err != nil {
			t.Fatalf("adding pod: %v", err)
		}
	}
	return corelisters.NewPodLister(indexer)
}

func labelledPod(namespace, name string, labels map[string]string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels},
		Status:     corev1.PodStatus{Phase: phase, PodIP: "1.1.1.1"},
	}
}

func TestListPods(t *testing.T) {
	p := &CoreNodeMetricsProvider{podLister: testPodLister(t,
		labelledPod("default", "running", map[string]string{"app": "a"}, corev1.PodRunning),
		labelledPod("default", "pending", map[string]string{"app": "a"}, corev1.PodPending),
		labelledPod("default", "other-app", map[string]string{"app": "b"}, corev1.PodRunning),
		labelledPod("other", "other-namespace", map[string]string{"app": "a"}, corev1.PodRunning),
	)}

	tests := []struct {
		name     string
		selector string
		want     []string
		wantErr  bool
	}{
		{name: "running_pods_of_the_policy", selector: "app=a", want: []string{"running"}},
		{name: "no_matching_pod", selector: "app=c"},
		{name: "invalid_selector", selector: "app in (", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pods, err := p.listPods(t.Context(), &groupedPolicy{Namespace: "default", Selector: tc.selector})
			if (err != nil) != tc.wantErr {
				t.Fatalf("listPods() error = %v, want error: %v", err, tc.wantErr)
			}
			var got []string
			for _, pod := range pods {
				got = append(got, pod.Name)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("listPods() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// policiesXASClient is an xAS Server client whose ListPolicies returns the
// given policies.
type policiesXASClient struct {
	pb.XASServerClient
	policies []*pb.Policy
}

func (c *policiesXASClient) ListPolicies(context.Context, *pb.ListPoliciesRequest, ...grpc.CallOption) (*pb.ListPoliciesResponse, error) {
	return pb.ListPoliciesResponse_builder{Policies: c.policies}.Build(), nil
}

// TestReconcileSkipsInvalidSelector checks that a policy whose selector is
// invalid doesn't prevent scraping the other policies.
func TestReconcileSkipsInvalidSelector(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policyWithSelector := func(name, selector string) *pb.Policy {
			return pb.Policy_builder{
				Id:       pb.PolicyId_builder{Namespace: new("default"), Name: new(name)}.Build(),
				Selector: new(selector),
				Metrics:  []*pb.MetricDefinition{metricDef("qps", "prometheus", map[string]string{"metric": "http_requests_total"})},
			}.Build()
		}
		p := &CoreNodeMetricsProvider{
			grpcClient: &policiesXASClient{policies: []*pb.Policy{
				policyWithSelector("valid", "app=a"),
				policyWithSelector("invalid", "app in ("),
			}},
			providerLister: testClassLister(t, testClass("prometheus", "Prometheus", nil)),
			podLister:      testPodLister(t, labelledPod("default", "pod-1", map[string]string{"app": "a"}, corev1.PodRunning)),
		}
		scrapers := newScraperSet(func(context.Context, target) {})
		t.Cleanup(func() { scrapers.stop(context.Background()) })

		if err := p.reconcile(t.Context(), scrapers); err != nil {
			t.Fatalf("reconcile() = %v, want nil", err)
		}

		var got []string // "policy/metric" of each use
		for _, uses := range *p.receivers.Load() {
			for _, u := range uses {
				got = append(got, u.policy.Name+"/"+u.def.GetName())
			}
		}
		if diff := cmp.Diff([]string{"valid/qps"}, got); diff != "" {
			t.Errorf("receivers mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestScrapeChanged(t *testing.T) {
	base := labelledPod("default", "pod-1", map[string]string{"app": "a"}, corev1.PodRunning)
	tests := []struct {
		name   string
		update func(*corev1.Pod)
		want   bool
	}{
		{name: "resync", update: func(*corev1.Pod) {}, want: false},
		{name: "unrelated_change", update: func(p *corev1.Pod) { p.ResourceVersion = "2" }, want: false},
		{name: "labels", update: func(p *corev1.Pod) { p.Labels = map[string]string{"app": "b"} }, want: true},
		{name: "phase", update: func(p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded }, want: true},
		{name: "pod_ip", update: func(p *corev1.Pod) { p.Status.PodIP = "2.2.2.2" }, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			updated := base.DeepCopy()
			tc.update(updated)
			if got := scrapeChanged(base, updated); got != tc.want {
				t.Errorf("scrapeChanged() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestRequestReconcile checks that the reconcile requests don't block, and
// that the requests made before a reconcile are merged into one.
func TestRequestReconcile(t *testing.T) {
	p := &CoreNodeMetricsProvider{reconcileRequests: make(chan struct{}, 1)}

	p.RequestReconcile()
	p.RequestReconcile() // Must not block.

	if got := len(p.reconcileRequests); got != 1 {
		t.Errorf("%d pending reconcile requests, want 1", got)
	}
}

func TestPodEventHandler(t *testing.T) {
	pod := labelledPod("default", "pod-1", map[string]string{"app": "a"}, corev1.PodRunning)
	relabelled := pod.DeepCopy()
	relabelled.Labels = map[string]string{"app": "b"}

	tests := []struct {
		name  string
		event func(cache.ResourceEventHandler)
		want  int // Pending reconcile requests.
	}{
		{name: "add", event: func(h cache.ResourceEventHandler) { h.OnAdd(pod, false) }, want: 1},
		{name: "delete", event: func(h cache.ResourceEventHandler) { h.OnDelete(pod) }, want: 1},
		{name: "relevant_update", event: func(h cache.ResourceEventHandler) { h.OnUpdate(pod, relabelled) }, want: 1},
		{name: "resync", event: func(h cache.ResourceEventHandler) { h.OnUpdate(pod, pod) }, want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := &CoreNodeMetricsProvider{reconcileRequests: make(chan struct{}, 1)}
			tc.event(p.PodEventHandler())
			if got := len(p.reconcileRequests); got != tc.want {
				t.Errorf("%d pending reconcile requests, want %d", got, tc.want)
			}
		})
	}
}
