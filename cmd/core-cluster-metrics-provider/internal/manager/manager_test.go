package manager

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/scraper"
	fakeclientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned/fake"
	informers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/informers/externalversions"
	xaslisters "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

type fakeConfig struct {
	mu                  sync.RWMutex
	policySyncInterval  time.Duration
	reconciliationDelay time.Duration
}

func (f *fakeConfig) PolicySyncInterval() time.Duration {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.policySyncInterval
}

func (f *fakeConfig) ReconciliationDelay() time.Duration {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.reconciliationDelay
}

func (f *fakeConfig) set(syncInterval, reconcileDelay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.policySyncInterval = syncInterval
	f.reconciliationDelay = reconcileDelay
}

func TestNewValidation(t *testing.T) {
	client := fakeclientset.NewSimpleClientset()
	factory := informers.NewSharedInformerFactory(client, 0)
	inf := factory.XAS().V1().MetricProviderClasses()
	xasClient := &fakeXASClient{}
	httpClient := newScalarHTTPClient("1")

	tests := []struct {
		name      string
		opts      *Options
		informer  bool
		xasClient XASClient
		http      *http.Client
		wantErr   bool
	}{
		{name: "nil_options", opts: nil, informer: true, xasClient: xasClient, http: httpClient, wantErr: true},
		{name: "missing_cluster_name", opts: &Options{PolicySyncInterval: time.Second}, informer: true, xasClient: xasClient, http: httpClient, wantErr: true},
		{name: "non_positive_policy_sync_interval", opts: &Options{ClusterName: "c", PolicySyncInterval: 0}, informer: true, xasClient: xasClient, http: httpClient, wantErr: true},
		{name: "negative_reconciliation_delay", opts: &Options{ClusterName: "c", PolicySyncInterval: time.Second, ReconciliationDelay: -time.Second}, informer: true, xasClient: xasClient, http: httpClient, wantErr: true},
		{name: "invalid_scraper_options", opts: &Options{ClusterName: "c", PolicySyncInterval: time.Second, ScraperOptions: &scraper.Options{Period: time.Second, Timeout: 2 * time.Second}}, informer: true, xasClient: xasClient, http: httpClient, wantErr: true},
		{name: "config_non_positive_sync_interval", opts: &Options{ClusterName: "c", Config: &fakeConfig{policySyncInterval: 0}}, informer: true, xasClient: xasClient, http: httpClient, wantErr: true},
		{name: "config_negative_reconciliation_delay", opts: &Options{ClusterName: "c", Config: &fakeConfig{policySyncInterval: time.Second, reconciliationDelay: -time.Second}}, informer: true, xasClient: xasClient, http: httpClient, wantErr: true},
		{name: "nil_informer", opts: &Options{ClusterName: "c", PolicySyncInterval: time.Second}, informer: false, xasClient: xasClient, http: httpClient, wantErr: true},
		{name: "nil_xas_client", opts: &Options{ClusterName: "c", PolicySyncInterval: time.Second}, informer: true, xasClient: nil, http: httpClient, wantErr: true},
		{name: "nil_http_client", opts: &Options{ClusterName: "c", PolicySyncInterval: time.Second}, informer: true, xasClient: xasClient, http: nil, wantErr: true},
		{name: "valid_with_static_options", opts: &Options{ClusterName: "c", PolicySyncInterval: time.Second}, informer: true, xasClient: xasClient, http: httpClient},
		{name: "valid_with_config", opts: &Options{ClusterName: "c", Config: &fakeConfig{policySyncInterval: time.Second}}, informer: true, xasClient: xasClient, http: httpClient},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotInformer = inf
			if !tc.informer {
				gotInformer = nil
			}
			m, err := New(tc.opts, gotInformer, tc.xasClient, tc.http)
			if m != nil {
				defer m.queue.ShutDown()
			}
			if (err != nil) != tc.wantErr {
				t.Errorf("New() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestManagerRunAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		body := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"pod":"web-0","namespace":"prod","cluster":"default"},"value":[1700000000,"15"]}]}}`
		httpClient := &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(body)),
				}, nil
			}),
		}

		lister := newFakeProviderClassLister(&xasv1.MetricProviderClass{
			ObjectMeta: metav1.ObjectMeta{Name: "promql"},
			Spec: xasv1.MetricProviderClassSpec{
				Type:   providerTypePromQL,
				Config: map[string]string{"url": "http://prom:9090"},
			},
		})

		pol := pb.Policy_builder{
			Id: pb.PolicyId_builder{
				ClusterName: new("default"),
				Namespace:   new("prod"),
				Name:        new("web"),
			}.Build(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:     new("pod_qps"),
					Provider: new("promql"),
					Params:   map[string]string{"query": "rate(http_requests_total[1m])", "type": "Pods"},
				}.Build(),
			},
		}.Build()

		xasClient := &fakeXASClient{policies: []*pb.Policy{pol}}
		opts := &Options{
			ClusterName: "default",
			ScraperOptions: &scraper.Options{
				Period:  5 * time.Second,
				Timeout: 5 * time.Second,
			},
			ReconciliationDelay: 1 * time.Second,
			PolicySyncInterval:  5 * time.Second,
		}

		m := newManager(opts, lister, xasClient, httpClient)
		m.startJitterFn = func(time.Duration) time.Duration { return 0 }

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			m.Run(ctx)
			close(done)
		}()

		synctest.Wait()
		if xasClient.IngestedCount() == 0 {
			t.Fatalf("IngestedCount() = 0 after initial sync, want > 0")
		}

		cancel()
		synctest.Wait()
		<-done
	})
}

func TestManagerBackoffAndConfigReload(t *testing.T) {
	t.Run("exponential_backoff_suppresses_periodic_sync_while_failing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			xasClient := &fakeXASClient{listErr: errors.New("unavailable")}
			cfg := &fakeConfig{policySyncInterval: 2 * time.Second}
			m := newManager(&Options{ClusterName: "default", Config: cfg}, newFakeProviderClassLister(), xasClient, newScalarHTTPClient("1"))
			m.startJitterFn = func(time.Duration) time.Duration { return 0 }

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				m.Run(ctx)
				close(done)
			}()

			// Initial failure at t=0 -> backoff 1s (t=1s) -> 2s (t=3s) -> 4s (t=7s).
			// If the 2s periodic loop weren't suppressed, we'd see extra calls at t=2s, 4s, 6s.
			synctest.Wait()
			if got := xasClient.ListCalls(); got != 1 {
				t.Fatalf("Initial ListPolicies calls = %d, want 1", got)
			}

			time.Sleep(6 * time.Second)
			synctest.Wait()
			// Calls at t=0, t=1s, t=3s => 3 calls total (next retry is at t=7s).
			if got := xasClient.ListCalls(); got != 3 {
				t.Fatalf("ListPolicies calls under backoff at t=6s = %d, want 3", got)
			}

			// Recover: next retry at t=7s succeeds and re-enables periodic 2s sync.
			xasClient.SetListErr(nil)
			time.Sleep(1 * time.Second)
			synctest.Wait()
			if got := xasClient.ListCalls(); got != 4 {
				t.Fatalf("ListPolicies calls after recovery at t=7s = %d, want 4", got)
			}

			// Verify periodic 2s sync actually resumed (next periodic tick at t=8s).
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if got := xasClient.ListCalls(); got != 5 {
				t.Fatalf("ListPolicies calls after periodic sync resumed = %d, want 5", got)
			}

			cancel()
			synctest.Wait()
			<-done
		})
	})

	t.Run("reloads_policy_sync_interval_and_reconciliation_delay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			xasClient := &fakeXASClient{}
			cfg := &fakeConfig{
				policySyncInterval:  10 * time.Second,
				reconciliationDelay: 3 * time.Second,
			}
			m := newManager(&Options{ClusterName: "default", Config: cfg}, newFakeProviderClassLister(), xasClient, newScalarHTTPClient("1"))
			m.startJitterFn = func(time.Duration) time.Duration { return 0 }

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				m.Run(ctx)
				close(done)
			}()

			synctest.Wait()
			if got := xasClient.ListCalls(); got != 1 {
				t.Fatalf("Initial ListPolicies calls = %d, want 1", got)
			}

			// Verify ReconciliationDelay debouncing (3s).
			m.enqueueReconcile()
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if got := xasClient.ListCalls(); got != 1 {
				t.Fatalf("ListPolicies calls before ReconciliationDelay = %d, want 1", got)
			}
			time.Sleep(1 * time.Second)
			synctest.Wait()
			if got := xasClient.ListCalls(); got != 2 {
				t.Fatalf("ListPolicies calls after ReconciliationDelay = %d, want 2", got)
			}

			// Reload to a shorter PolicySyncInterval (4s) and zero ReconciliationDelay.
			cfg.set(4*time.Second, 0)

			// Wait for the original 10s timer (remaining 7s) to fire and re-arm at 4s.
			time.Sleep(7 * time.Second)
			synctest.Wait()
			if got := xasClient.ListCalls(); got != 3 {
				t.Fatalf("ListPolicies calls at t=10s = %d, want 3", got)
			}

			// New 4s interval should fire at t=14s.
			time.Sleep(4 * time.Second)
			synctest.Wait()
			if got := xasClient.ListCalls(); got != 4 {
				t.Fatalf("ListPolicies calls after reloaded 4s interval = %d, want 4", got)
			}

			// Reloaded 0s ReconciliationDelay triggers immediately.
			m.enqueueReconcile()
			synctest.Wait()
			if got := xasClient.ListCalls(); got != 5 {
				t.Fatalf("ListPolicies calls after reloaded 0s delay = %d, want 5", got)
			}

			cancel()
			synctest.Wait()
			<-done
		})
	})
}

type failingSharedIndexInformer struct {
	cache.SharedIndexInformer
	err error
}

func (f *failingSharedIndexInformer) AddEventHandler(_ cache.ResourceEventHandler) (cache.ResourceEventHandlerRegistration, error) {
	return nil, f.err
}

type failingProviderClassInformer struct {
	informer cache.SharedIndexInformer
	lister   xaslisters.MetricProviderClassLister
}

func (f *failingProviderClassInformer) Informer() cache.SharedIndexInformer {
	return f.informer
}

func (f *failingProviderClassInformer) Lister() xaslisters.MetricProviderClassLister {
	return f.lister
}

func TestNewEventHandlerRegistrationErrorShutsDownQueue(t *testing.T) {
	// Running inside synctest.Test verifies that the workqueue's background
	// waitingLoop goroutine exits cleanly when AddEventHandler fails (otherwise
	// synctest.Test fails when the bubble returns with a leaked goroutine).
	synctest.Test(t, func(t *testing.T) {
		regErr := errors.New("informer already stopped")
		inf := &failingProviderClassInformer{
			informer: &failingSharedIndexInformer{err: regErr},
			lister:   newFakeProviderClassLister(),
		}

		m, err := New(
			&Options{ClusterName: "default", PolicySyncInterval: time.Second},
			inf,
			&fakeXASClient{},
			newScalarHTTPClient("1"),
		)
		if !errors.Is(err, regErr) {
			t.Fatalf("New() error = %v, want %v", err, regErr)
		}
		if m != nil {
			t.Fatalf("New() returned non-nil manager on error")
		}
	})
}
