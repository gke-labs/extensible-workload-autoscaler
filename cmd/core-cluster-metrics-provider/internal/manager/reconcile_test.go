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

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/grpc"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/scraper"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func newScalarHTTPClient(value string) *http.Client {
	body := `{"status":"success","data":{"resultType":"scalar","result":[1700000000,"` + value + `"]}}`
	return &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		}),
	}
}

type fakeProviderClassLister struct {
	mu      sync.RWMutex
	classes map[string]*xasv1.MetricProviderClass
}

func newFakeProviderClassLister(classes ...*xasv1.MetricProviderClass) *fakeProviderClassLister {
	m := make(map[string]*xasv1.MetricProviderClass, len(classes))
	for _, c := range classes {
		m[c.Name] = c
	}
	return &fakeProviderClassLister{classes: m}
}

func (l *fakeProviderClassLister) List(selector labels.Selector) ([]*xasv1.MetricProviderClass, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]*xasv1.MetricProviderClass, 0, len(l.classes))
	for _, c := range l.classes {
		if selector.Matches(labels.Set(c.Labels)) {
			out = append(out, c)
		}
	}
	return out, nil
}

func (l *fakeProviderClassLister) Get(name string) (*xasv1.MetricProviderClass, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	c, ok := l.classes[name]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: "xas.io", Resource: "metricproviderclasses"}, name)
	}
	return c, nil
}

func (l *fakeProviderClassLister) Set(c *xasv1.MetricProviderClass) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.classes[c.Name] = c
}

type fakeXASClient struct {
	mu        sync.Mutex
	policies  []*pb.Policy
	pageSize  int
	listErr   error
	listCalls int
	ingested  []*pb.IngestMetricsRequest
}

func (c *fakeXASClient) ListPolicies(_ context.Context, req *pb.ListPoliciesRequest, _ ...grpc.CallOption) (*pb.ListPoliciesResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listCalls++
	if c.listErr != nil {
		return nil, c.listErr
	}
	if c.pageSize <= 0 || len(c.policies) <= c.pageSize {
		return pb.ListPoliciesResponse_builder{Policies: c.policies}.Build(), nil
	}
	start := 0
	if req.GetPageToken() == "page-2" {
		start = c.pageSize
	}
	end := min(start+c.pageSize, len(c.policies))
	resp := pb.ListPoliciesResponse_builder{Policies: c.policies[start:end]}.Build()
	if end < len(c.policies) {
		resp.SetNextPageToken("page-2")
	}
	return resp, nil
}

func (c *fakeXASClient) IngestMetrics(_ context.Context, in *pb.IngestMetricsRequest, _ ...grpc.CallOption) (*pb.IngestMetricsResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ingested = append(c.ingested, in)
	return pb.IngestMetricsResponse_builder{Success: new(true)}.Build(), nil
}

func (c *fakeXASClient) SetPolicies(pols []*pb.Policy) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.policies = pols
}

func (c *fakeXASClient) SetListErr(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listErr = err
}

func (c *fakeXASClient) IngestedCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.ingested)
}

func (c *fakeXASClient) ListCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.listCalls
}

func TestReconcileLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lister := newFakeProviderClassLister(
			&xasv1.MetricProviderClass{
				ObjectMeta: metav1.ObjectMeta{Name: "promql"},
				Spec: xasv1.MetricProviderClassSpec{
					Type:   providerTypePromQL,
					Config: map[string]string{"url": "http://prom:9090"},
				},
			},
			&xasv1.MetricProviderClass{
				ObjectMeta: metav1.ObjectMeta{Name: "kubelet"},
				Spec:       xasv1.MetricProviderClassSpec{Type: "Kubelet"},
			},
		)

		pol := pb.Policy_builder{
			Id: pb.PolicyId_builder{
				ClusterName: new("default"),
				Namespace:   new("prod"),
				Name:        new("web"),
			}.Build(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:     new("qps"),
					Provider: new("promql"),
					Params:   map[string]string{"query": "sum(qps)"},
				}.Build(),
				// Non-PromQL metric should be ignored silently.
				pb.MetricDefinition_builder{
					Name:     new("cpu"),
					Provider: new("kubelet"),
				}.Build(),
				// Invalid PromQL metric (missing query) should be skipped without breaking qps.
				pb.MetricDefinition_builder{
					Name:     new("broken"),
					Provider: new("promql"),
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
			ReconciliationDelay: 0,
			PolicySyncInterval:  time.Second,
		}

		m := newManager(opts, lister, xasClient, newScalarHTTPClient("99.5"))
		defer m.queue.ShutDown()
		m.startJitterFn = func(time.Duration) time.Duration { return 0 }

		ctx, cancel := context.WithCancel(t.Context())
		defer func() {
			cancel()
			for k, active := range m.scrapers {
				active.stop()
				delete(m.scrapers, k)
			}
			m.wg.Wait()
		}()

		// 1. Initial reconcile starts exactly 1 scraper (for qps) and records the
		// invalid metric error once.
		beforeErrCount := counterValue(t, misconfiguredScraperErrorsTotal.WithLabelValues(errorTypeInvalidMetricSpec, "promql"))
		beforeActive := gaugeValue(t, activeScrapers.WithLabelValues("promql"))
		if err := m.reconcileAll(ctx); err != nil {
			t.Fatalf("reconcileAll() unexpected error: %v", err)
		}
		if len(m.scrapers) != 1 {
			t.Fatalf("len(m.scrapers) = %d, want 1", len(m.scrapers))
		}
		if got := gaugeValue(t, activeScrapers.WithLabelValues("promql")) - beforeActive; got != 1 {
			t.Fatalf("ActiveScrapers delta = %v, want 1", got)
		}
		afterFirstErrCount := counterValue(t, misconfiguredScraperErrorsTotal.WithLabelValues(errorTypeInvalidMetricSpec, "promql"))
		if afterFirstErrCount-beforeErrCount != 1 {
			t.Fatalf("MisconfiguredScraperErrorsTotal delta = %v, want 1", afterFirstErrCount-beforeErrCount)
		}
		var initialKey scrapingOptionsKey
		for k := range m.scrapers {
			initialKey = k
		}

		synctest.Wait()
		if xasClient.IngestedCount() == 0 {
			t.Fatal("Expected scraper to ingest at least one metric batch")
		}

		// 2. Reconciling unchanged state keeps the same scraper key without restart
		// and does not re-increment the misconfiguration counter.
		if err := m.reconcileAll(ctx); err != nil {
			t.Fatalf("Second reconcileAll() unexpected error: %v", err)
		}
		if _, ok := m.scrapers[initialKey]; !ok || len(m.scrapers) != 1 {
			t.Fatalf("Expected existing scraper key %q to remain active", initialKey)
		}
		afterSecondErrCount := counterValue(t, misconfiguredScraperErrorsTotal.WithLabelValues(errorTypeInvalidMetricSpec, "promql"))
		if afterSecondErrCount != afterFirstErrCount {
			t.Fatalf("MisconfiguredScraperErrorsTotal incremented on unchanged error: %v -> %v", afterFirstErrCount, afterSecondErrCount)
		}

		// 3. Updating MetricProviderClass config (e.g. scrapeInterval) replaces the scraper.
		lister.Set(&xasv1.MetricProviderClass{
			ObjectMeta: metav1.ObjectMeta{Name: "promql"},
			Spec: xasv1.MetricProviderClassSpec{
				Type: providerTypePromQL,
				Config: map[string]string{
					"url":            "http://prom:9090",
					"scrapeInterval": "10s",
				},
			},
		})
		if err := m.reconcileAll(ctx); err != nil {
			t.Fatalf("Third reconcileAll() unexpected error: %v", err)
		}
		synctest.Wait()
		if len(m.scrapers) != 1 {
			t.Fatalf("len(m.scrapers) = %d, want 1", len(m.scrapers))
		}
		if _, stillOld := m.scrapers[initialKey]; stillOld {
			t.Fatal("Expected old scraper key to be replaced after class config change")
		}
		if got := gaugeValue(t, activeScrapers.WithLabelValues("promql")) - beforeActive; got != 1 {
			t.Fatalf("ActiveScrapers delta after replace = %v, want 1", got)
		}

		// 4. ListPolicies error returns error and preserves active scrapers.
		xasClient.SetListErr(errors.New("server unreachable"))
		if err := m.reconcileAll(ctx); err == nil {
			t.Fatal("reconcileAll() expected error when ListPolicies fails, got nil")
		}
		if len(m.scrapers) != 1 {
			t.Fatalf("len(m.scrapers) = %d after error, want 1 preserved", len(m.scrapers))
		}

		// 5. Removing all policies stops all scrapers and decrements ActiveScrapers.
		xasClient.SetListErr(nil)
		xasClient.SetPolicies(nil)
		if err := m.reconcileAll(ctx); err != nil {
			t.Fatalf("Fourth reconcileAll() unexpected error: %v", err)
		}
		synctest.Wait()
		if len(m.scrapers) != 0 {
			t.Fatalf("len(m.scrapers) = %d, want 0", len(m.scrapers))
		}
		if got := gaugeValue(t, activeScrapers.WithLabelValues("promql")) - beforeActive; got != 0 {
			t.Fatalf("ActiveScrapers delta after delete = %v, want 0", got)
		}
	})
}

func TestReconcilePaginationAndJitter(t *testing.T) {
	t.Run("paginates_list_policies_across_pages", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lister := newFakeProviderClassLister(&xasv1.MetricProviderClass{
				ObjectMeta: metav1.ObjectMeta{Name: "promql"},
				Spec: xasv1.MetricProviderClassSpec{
					Type:   providerTypePromQL,
					Config: map[string]string{"url": "http://prom:9090"},
				},
			})

			pol1 := pb.Policy_builder{
				Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns1"), Name: new("p1")}.Build(),
				Metrics: []*pb.MetricDefinition{
					pb.MetricDefinition_builder{Name: new("m1"), Provider: new("promql"), Params: map[string]string{"query": "q1"}}.Build(),
				},
			}.Build()
			pol2 := pb.Policy_builder{
				Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns2"), Name: new("p2")}.Build(),
				Metrics: []*pb.MetricDefinition{
					pb.MetricDefinition_builder{Name: new("m2"), Provider: new("promql"), Params: map[string]string{"query": "q2"}}.Build(),
				},
			}.Build()

			xasClient := &fakeXASClient{policies: []*pb.Policy{pol1, pol2}, pageSize: 1}
			m := newManager(&Options{ClusterName: "default", PolicySyncInterval: time.Minute}, lister, xasClient, newScalarHTTPClient("1"))
			defer m.queue.ShutDown()
			m.startJitterFn = func(time.Duration) time.Duration { return 0 }

			ctx, cancel := context.WithCancel(t.Context())
			defer func() {
				cancel()
				for k, active := range m.scrapers {
					active.stop()
					delete(m.scrapers, k)
				}
				m.wg.Wait()
			}()

			if err := m.reconcileAll(ctx); err != nil {
				t.Fatalf("reconcileAll() unexpected error: %v", err)
			}
			if len(m.scrapers) != 2 {
				t.Fatalf("len(m.scrapers) = %d, want 2 from paginated ListPolicies", len(m.scrapers))
			}
			if got := xasClient.ListCalls(); got != 2 {
				t.Errorf("ListPolicies calls = %d, want 2 pages", got)
			}
		})
	})

	t.Run("cancels_cleanly_during_start_jitter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lister := newFakeProviderClassLister(&xasv1.MetricProviderClass{
				ObjectMeta: metav1.ObjectMeta{Name: "promql"},
				Spec: xasv1.MetricProviderClassSpec{
					Type:   providerTypePromQL,
					Config: map[string]string{"url": "http://prom:9090"},
				},
			})
			pol := pb.Policy_builder{
				Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("p")}.Build(),
				Metrics: []*pb.MetricDefinition{
					pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "q"}}.Build(),
				},
			}.Build()

			xasClient := &fakeXASClient{policies: []*pb.Policy{pol}}
			m := newManager(&Options{ClusterName: "default", PolicySyncInterval: time.Minute}, lister, xasClient, newScalarHTTPClient("1"))
			defer m.queue.ShutDown()
			m.startJitterFn = func(time.Duration) time.Duration { return 5 * time.Second }

			ctx, cancel := context.WithCancel(t.Context())
			if err := m.reconcileAll(ctx); err != nil {
				t.Fatalf("reconcileAll() unexpected error: %v", err)
			}

			// Cancel before jitter elapses: no scrape should occur.
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if xasClient.IngestedCount() != 0 {
				t.Fatalf("IngestedCount() during jitter = %d, want 0", xasClient.IngestedCount())
			}

			cancel()
			m.wg.Wait()
			if xasClient.IngestedCount() != 0 {
				t.Errorf("IngestedCount() after cancel during jitter = %d, want 0", xasClient.IngestedCount())
			}
		})
	})

	t.Run("skips_starting_scrapers_when_context_cancelled_after_list", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		lister := newFakeProviderClassLister(&xasv1.MetricProviderClass{
			ObjectMeta: metav1.ObjectMeta{Name: "promql"},
			Spec: xasv1.MetricProviderClassSpec{
				Type:   providerTypePromQL,
				Config: map[string]string{"url": "http://prom:9090"},
			},
		})
		pol := pb.Policy_builder{
			Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("p")}.Build(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "q"}}.Build(),
			},
		}.Build()

		xasClient := &fakeXASClient{policies: []*pb.Policy{pol}}
		m := newManager(&Options{ClusterName: "default", PolicySyncInterval: time.Minute}, lister, xasClient, newScalarHTTPClient("1"))
		defer m.queue.ShutDown()

		cancel()
		beforeOK := counterValue(t, reconcilesTotal.WithLabelValues(reconcileStatusOK))
		if err := m.reconcileAll(ctx); err == nil {
			t.Fatal("reconcileAll(cancelled) expected error, got nil")
		}
		if len(m.scrapers) != 0 {
			t.Errorf("len(m.scrapers) = %d, want 0 on cancelled context", len(m.scrapers))
		}
		if got := counterValue(t, reconcilesTotal.WithLabelValues(reconcileStatusOK)); got != beforeOK {
			t.Errorf("ReconcilesTotal success incremented on cancelled context: %v -> %v", beforeOK, got)
		}
	})

	t.Run("deduplicates_start_errors_across_reconciles", func(t *testing.T) {
		lister := newFakeProviderClassLister(&xasv1.MetricProviderClass{
			ObjectMeta: metav1.ObjectMeta{Name: "promql"},
			Spec: xasv1.MetricProviderClassSpec{
				Type:   providerTypePromQL,
				Config: map[string]string{"url": "http://prom:9090"},
			},
		})
		pol := pb.Policy_builder{
			Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("ns"), Name: new("p")}.Build(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "q"}}.Build(),
			},
		}.Build()

		// Nil httpClient triggers fetcher_creation_error in startScraper.
		xasClient := &fakeXASClient{policies: []*pb.Policy{pol}}
		m := newManager(&Options{ClusterName: "default", PolicySyncInterval: time.Minute}, lister, xasClient, nil)
		defer m.queue.ShutDown()

		before := counterValue(t, misconfiguredScraperErrorsTotal.WithLabelValues(errorTypeFetcherCreationError, "promql"))
		if err := m.reconcileAll(t.Context()); err != nil {
			t.Fatalf("First reconcileAll() unexpected error: %v", err)
		}
		afterFirst := counterValue(t, misconfiguredScraperErrorsTotal.WithLabelValues(errorTypeFetcherCreationError, "promql"))
		if afterFirst-before != 1 {
			t.Fatalf("Start error counter delta = %v, want 1", afterFirst-before)
		}

		if err := m.reconcileAll(t.Context()); err != nil {
			t.Fatalf("Second reconcileAll() unexpected error: %v", err)
		}
		afterSecond := counterValue(t, misconfiguredScraperErrorsTotal.WithLabelValues(errorTypeFetcherCreationError, "promql"))
		if afterSecond != afterFirst {
			t.Errorf("Start error counter incremented on unchanged error: %v -> %v", afterFirst, afterSecond)
		}
	})
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatalf("Writing counter metric: %v", err)
	}
	return m.GetCounter().GetValue()
}

func gaugeValue(t *testing.T, g prometheus.Gauge) float64 {
	t.Helper()
	var m dto.Metric
	if err := g.Write(&m); err != nil {
		t.Fatalf("Writing gauge metric: %v", err)
	}
	return m.GetGauge().GetValue()
}
