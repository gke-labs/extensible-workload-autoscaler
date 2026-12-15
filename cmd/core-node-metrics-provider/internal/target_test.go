package internal

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	listers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

func testClassLister(t *testing.T, classes ...*xasv1.MetricProviderClass) listers.MetricProviderClassLister {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	for _, c := range classes {
		if err := indexer.Add(c); err != nil {
			t.Fatalf("adding class: %v", err)
		}
	}
	return listers.NewMetricProviderClassLister(indexer)
}

func testClass(name, typ string, config map[string]string) *xasv1.MetricProviderClass {
	return &xasv1.MetricProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       xasv1.MetricProviderClassSpec{Type: typ, Config: config},
	}
}

func testPod(name, ip string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip},
	}
}

func metricDef(name, provider string, params map[string]string) *pb.MetricDefinition {
	return pb.MetricDefinition_builder{Name: new(name), Provider: new(provider), Params: params}.Build()
}

// TestBuildReceivers checks that an endpoint read by several metrics, of one or
// several policies, is a single target.
func TestBuildReceivers(t *testing.T) {
	p := &CoreNodeMetricsProvider{
		hostIP: "10.0.0.1",
		providerLister: testClassLister(t,
			testClass("kubelet", "Kubelet", map[string]string{"port": "10250", "path": "/metrics/resource"}),
			testClass("prometheus", "Prometheus", map[string]string{"port": "8080", "path": "/metrics"}),
		),
	}

	pod1, pod2 := testPod("pod-1", "1.1.1.1"), testPod("pod-2", "2.2.2.2")
	polA := &groupedPolicy{Name: "a", Pods: []corev1.Pod{pod1}, Metrics: []*pb.MetricDefinition{
		metricDef("cpu", "kubelet", map[string]string{"type": "cpu"}),
		metricDef("qps", "prometheus", map[string]string{"metric": "http_requests_total"}),
		metricDef("lat", "prometheus", map[string]string{"metric": "latency_seconds"}),
	}}
	polB := &groupedPolicy{Name: "b", Pods: []corev1.Pod{pod1, pod2}, Metrics: []*pb.MetricDefinition{
		metricDef("mem", "kubelet", map[string]string{"type": "memory"}),
		metricDef("queue", "prometheus", map[string]string{"metric": "queue_size"}),
		metricDef("other-port", "prometheus", map[string]string{"metric": "x", "port": "9090"}),
	}}

	got := make(map[string][]string) // URL -> "policy/metric" of each use
	for tg, uses := range p.buildReceivers([]*groupedPolicy{polA, polB}) {
		for _, u := range uses {
			got[tg.url] = append(got[tg.url], u.policy.Name+"/"+u.def.GetName())
		}
		sort.Strings(got[tg.url])
	}
	want := map[string][]string{
		"https://10.0.0.1:10250/metrics/resource": {"a/cpu", "b/mem"},
		"http://1.1.1.1:8080/metrics":             {"a/lat", "a/qps", "b/queue"},
		"http://2.2.2.2:8080/metrics":             {"b/queue"},
		"http://1.1.1.1:9090/metrics":             {"b/other-port"},
		"http://2.2.2.2:9090/metrics":             {"b/other-port"},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("buildReceivers() mismatch (-want +got):\n%s", diff)
	}
}

func TestClassScrapeInterval(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config map[string]string
		want   time.Duration
	}{
		{name: "unset", config: nil, want: defaultScrapeInterval},
		{name: "valid", config: map[string]string{"scrapeInterval": "10s"}, want: 10 * time.Second},
		{name: "minimum", config: map[string]string{"scrapeInterval": "1s"}, want: time.Second},
		{name: "invalid", config: map[string]string{"scrapeInterval": "often"}, want: defaultScrapeInterval},
		{name: "below_minimum", config: map[string]string{"scrapeInterval": "100ms"}, want: minScrapeInterval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classScrapeInterval(testClass("c", "Prometheus", tc.config)); got != tc.want {
				t.Errorf("classScrapeInterval() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestBuildReceiversInterval checks that each target is scraped at the scrape
// interval of its class.
func TestBuildReceiversInterval(t *testing.T) {
	p := &CoreNodeMetricsProvider{
		hostIP: "10.0.0.1",
		providerLister: testClassLister(t,
			testClass("kubelet", "Kubelet", nil),
			testClass("prometheus", "Prometheus", map[string]string{"scrapeInterval": "10s"}),
		),
	}
	pol := &groupedPolicy{Name: "a", Pods: []corev1.Pod{testPod("pod-1", "1.1.1.1")}, Metrics: []*pb.MetricDefinition{
		metricDef("cpu", "kubelet", map[string]string{"type": "cpu"}),
		metricDef("qps", "prometheus", map[string]string{"metric": "http_requests_total"}),
	}}

	got := make(map[string]time.Duration) // URL -> interval
	for tg := range p.buildReceivers([]*groupedPolicy{pol}) {
		got[tg.url] = tg.interval
	}
	want := map[string]time.Duration{
		"https://10.0.0.1:10250/metrics/resource": defaultScrapeInterval,
		"http://1.1.1.1:8080/metrics":             10 * time.Second,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("target intervals mismatch (-want +got):\n%s", diff)
	}
}

type countingTransport struct {
	mockTransport
	requests atomic.Int32
}

func (c *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	c.requests.Add(1)
	return c.mockTransport.RoundTrip(req)
}

// TestScrapeOncePerEndpoint checks that an endpoint read by two metrics is
// scraped once, and that each metric gets its own samples.
func TestScrapeOncePerEndpoint(t *testing.T) {
	transport := &countingTransport{mockTransport: mockTransport{body: `# TYPE a counter
a 1
# TYPE b gauge
b 2
`}}
	p := &CoreNodeMetricsProvider{
		httpClient:     &http.Client{Transport: transport},
		providerLister: testClassLister(t, testClass("prometheus", "Prometheus", nil)),
	}
	pol := &groupedPolicy{Name: "a", Pods: []corev1.Pod{testPod("pod-1", "1.1.1.1")}, Metrics: []*pb.MetricDefinition{
		metricDef("metric-a", "prometheus", map[string]string{"metric": "a"}),
		metricDef("metric-b", "prometheus", map[string]string{"metric": "b"}),
	}}

	batches := scrapeAll(t, p, []*groupedPolicy{pol})[pol]

	if n := transport.requests.Load(); n != 1 {
		t.Errorf("endpoint scraped %d times, want 1", n)
	}
	var names []string
	for _, b := range batches {
		for _, s := range b.GetSamples() {
			names = append(names, s.GetName())
		}
	}
	sort.Strings(names)
	if diff := cmp.Diff([]string{"metric-a", "metric-b"}, names); diff != "" {
		t.Errorf("exported samples mismatch (-want +got):\n%s", diff)
	}
}

// scrapeAll builds the receivers of the policies and scrapes each target once,
// as their goroutines do on a tick, returning the batches of each policy.
func scrapeAll(t *testing.T, p *CoreNodeMetricsProvider, policies []*groupedPolicy) map[*groupedPolicy][]*pb.MetricBatch {
	rcv := p.buildReceivers(policies)
	p.receivers.Store(&rcv)
	all := make(map[*groupedPolicy][]*pb.MetricBatch)
	for tg := range rcv {
		for pol, b := range p.scrapeTarget(t.Context(), tg, p.newExporter(tg.exporter)) {
			all[pol] = append(all[pol], b...)
		}
	}
	return all
}

// TestScrapeTargetUnknownExporter checks that a target with an unknown (or
// unset) exporter isn't scraped.
func TestScrapeTargetUnknownExporter(t *testing.T) {
	transport := &countingTransport{mockTransport: mockTransport{body: "# TYPE a gauge\na 1\n"}}
	client := &http.Client{Transport: transport}
	p := &CoreNodeMetricsProvider{httpClient: client, kubeletClient: client}
	pol := &groupedPolicy{Name: "a", Pods: []corev1.Pod{testPod("pod-1", "1.1.1.1")}}
	use := metricUse{policy: pol, def: metricDef("metric-a", "prometheus", map[string]string{"metric": "a"}), pods: pol.Pods}

	for _, tg := range []target{{url: "http://1.1.1.1:8080/metrics"}, {exporter: "other", url: "http://1.1.1.1:8080/metrics"}} {
		rcv := receivers{tg: {use}}
		p.receivers.Store(&rcv)
		if got := p.scrapeTarget(t.Context(), tg, p.newExporter(tg.exporter)); got != nil {
			t.Errorf("scrapeTarget(%v) = %v, want nil", tg, got)
		}
	}
	if n := transport.requests.Load(); n != 0 {
		t.Errorf("scraped %d times, want 0", n)
	}
}

type pathTransport struct {
	mu     sync.Mutex
	bodies map[string][]string
	calls  map[string]int
}

func (p *pathTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	p.mu.Lock()
	idx := p.calls[req.URL.Path]
	p.calls[req.URL.Path] = idx + 1
	list := p.bodies[req.URL.Path]
	p.mu.Unlock()

	if idx >= len(list) {
		idx = len(list) - 1
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(list[idx])),
		Header:     make(http.Header),
	}, nil
}

// TestMultipleKubeletEndpoints checks that concurrent scrapes of different
// kubelet endpoints keep isolated exporter state without racing or evicting
// each other's samples.
func TestMultipleKubeletEndpoints(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cpuBody := func(pod string, val float64, tsMs int64) string {
			return fmt.Sprintf("# TYPE container_cpu_usage_seconds_total counter\ncontainer_cpu_usage_seconds_total{namespace=\"default\",pod=%q,container=\"main\"} %g %d\n", pod, val, tsMs)
		}
		transport := &pathTransport{
			bodies: map[string][]string{
				"/metrics/resource": {
					cpuBody("pod-a", 10.0, 1000000),
					cpuBody("pod-a", 12.0, 1010000), // 0.2 cores over 10s
				},
				"/metrics/cadvisor": {
					cpuBody("pod-b", 20.0, 1000000),
					cpuBody("pod-b", 25.0, 1010000), // 0.5 cores over 10s
				},
			},
			calls: make(map[string]int),
		}

		var mu sync.Mutex
		sent := make(map[string][]float64) // policy name -> gauge values
		p := &CoreNodeMetricsProvider{
			hostIP:        "10.0.0.1",
			kubeletClient: &http.Client{Transport: transport},
			providerLister: testClassLister(t,
				testClass("kubelet", "Kubelet", map[string]string{"port": "10250", "path": "/metrics/resource", "scrapeInterval": "1s"}),
			),
		}
		p.sender = newSender(10, time.Second, func(_ context.Context, req *pb.IngestMetricsRequest) error {
			mu.Lock()
			defer mu.Unlock()
			for _, pm := range req.GetPolicyMetrics() {
				for _, b := range pm.GetBatches() {
					for _, s := range b.GetSamples() {
						sent[pm.GetName()] = append(sent[pm.GetName()], s.GetGauge())
					}
				}
			}
			return nil
		})

		sendCtx, stopSending := context.WithCancel(t.Context())
		sendingDone := make(chan struct{})
		go func() {
			defer close(sendingDone)
			p.sender.run(sendCtx)
		}()
		t.Cleanup(func() {
			stopSending()
			<-sendingDone
		})

		polA := &groupedPolicy{
			Namespace: "default",
			Name:      "pol-a",
			Pods:      []corev1.Pod{testPod("pod-a", "1.1.1.1")},
			Metrics:   []*pb.MetricDefinition{metricDef("cpu", "kubelet", map[string]string{"type": "cpu"})},
		}
		polB := &groupedPolicy{
			Namespace: "default",
			Name:      "pol-b",
			Pods:      []corev1.Pod{testPod("pod-b", "2.2.2.2")},
			Metrics:   []*pb.MetricDefinition{metricDef("cpu", "kubelet", map[string]string{"type": "cpu", "path": "/metrics/cadvisor"})},
		}

		rcv := p.buildReceivers([]*groupedPolicy{polA, polB})
		p.receivers.Store(&rcv)
		if len(rcv) != 2 {
			t.Fatalf("buildReceivers() produced %d targets, want 2", len(rcv))
		}

		scrapers := newScraperSet(p.newScraper)
		t.Cleanup(scrapers.stop)
		var targets []target
		for tg := range rcv {
			targets = append(targets, tg)
		}
		scrapers.sync(t.Context(), targets)
		synctest.Wait()

		// Advance one scrape interval so both targets take their second sample
		// and emit CPU rates computed against their own first sample.
		time.Sleep(time.Second)
		synctest.Wait()

		mu.Lock()
		got := map[string][]float64{
			"pol-a": append([]float64(nil), sent["pol-a"]...),
			"pol-b": append([]float64(nil), sent["pol-b"]...),
		}
		mu.Unlock()

		want := map[string][]float64{
			"pol-a": {0.2},
			"pol-b": {0.5},
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("exported CPU rates mismatch (-want +got):\n%s", diff)
		}
	})
}
