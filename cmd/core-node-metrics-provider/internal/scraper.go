package internal

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	xasgrpc "github.com/gke-labs/extensible-workload-autoscaler/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
	listers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

const (
	// reconcileInterval is the interval between two reconciliations of the
	// scrape targets with the policies and their pods.
	reconcileInterval = 5 * time.Second
	// scrapeIntervalKey is the MetricProviderClass config key of the interval
	// between two scrapes of the endpoints of the class, as a Go duration
	// (e.g. "10s"). It is a class setting, not a metric param: every metric
	// of a class reads the same endpoints.
	scrapeIntervalKey = "scrapeInterval"
	// defaultScrapeInterval is the scrape interval of a class that doesn't
	// set one, or sets an invalid one.
	defaultScrapeInterval = 5 * time.Second
	// minScrapeInterval is the shortest scrape interval a class can set.
	minScrapeInterval = time.Second
	// sendQueueSize is the maximum number of requests waiting to be sent.
	sendQueueSize = 500
	// sendFlushTimeout bounds the time spent sending the queued requests on
	// shutdown.
	sendFlushTimeout = 5 * time.Second
)

type SampleState struct {
	Timestamp int64
	Value     float64
}

type CoreNodeMetricsProvider struct {
	kubeClient     kubernetes.Interface
	providerLister listers.MetricProviderClassLister

	grpcConn   *grpc.ClientConn
	grpcClient pb.XASServerClient

	clusterName   string
	nodeName      string
	hostIP        string
	httpClient    *http.Client // For other HTTP needs if any
	kubeletClient *http.Client
	token         string

	// kubelet exports the metrics scraped from the kubelet. A node has a
	// single kubelet endpoint, so it is used by a single scraper goroutine.
	kubelet *kubeletExporter

	// receivers is the latest snapshot of the metrics that read each scrape
	// target, stored by reconcile and read by the scrapers.
	receivers atomic.Pointer[receivers]

	// sender sends the requests of the scrapers to the Server.
	sender *sender
}

func NewCoreNodeMetricsProvider(kubeClient kubernetes.Interface, providerLister listers.MetricProviderClassLister, serverAddress, nodeName, hostIP, clusterName string) (*CoreNodeMetricsProvider, error) {
	token, _ := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")

	conn, err := grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("creating the xAS Server client: %w", err)
	}
	client := pb.NewXASServerClient(conn)

	a := &CoreNodeMetricsProvider{
		kubeClient:     kubeClient,
		providerLister: providerLister,
		grpcConn:       conn,
		grpcClient:     client,
		clusterName:    clusterName,
		nodeName:       nodeName,
		hostIP:         hostIP,
		token:          string(token),
		httpClient:     &http.Client{Timeout: 5 * time.Second},
		kubeletClient: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		},
		kubelet: newKubeletExporter(),
	}
	a.sender = newSender(sendQueueSize, sendFlushTimeout, a.sendBatch)
	return a, nil
}

// Run runs one goroutine per scrape target, and reconciles the scrape targets
// with the policies and their pods every reconcileInterval, until the context
// is cancelled.
func (a *CoreNodeMetricsProvider) Run(ctx context.Context) {
	defer a.grpcConn.Close()

	// The sender outlives the scrapers: on shutdown, the scrapers are
	// stopped first, then the sender sends what they queued.
	sendCtx, stopSending := context.WithCancel(context.WithoutCancel(ctx))
	sendingDone := make(chan struct{})
	go func() {
		defer close(sendingDone)
		a.sender.run(sendCtx)
	}()
	defer func() {
		stopSending()
		<-sendingDone
	}()

	scrapers := newScraperSet(a.scrapeAndSend)
	defer scrapers.stop()

	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	for {
		a.reconcile(ctx, scrapers)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// reconcile computes the scrape targets of the policies and their pods on this
// node, and makes the scrapers match them.
func (a *CoreNodeMetricsProvider) reconcile(ctx context.Context, scrapers *scraperSet) {
	slog.Debug("Reconciling scrape targets")

	// 1. Get Policies from Server
	listCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req := pb.ListPoliciesRequest_builder{ClusterName: new(a.clusterName)}.Build()
	pols, err := xasgrpc.ListAllPages(listCtx, req, a.grpcClient.ListPolicies, (*pb.ListPoliciesResponse).GetPolicies)
	if err != nil {
		slog.Error("Error listing policies", "error", err)
		return
	}

	slog.Debug("Found policies", "count", len(pols))

	// 2. Group the metrics of the providers this binary implements by policy.
	var policies []*groupedPolicy
	for _, pol := range pols {
		var relevantMetrics []*pb.MetricDefinition
		for _, m := range policy.MetricDefinitions(pol) {
			class, err := a.providerLister.Get(m.GetProvider())
			if err != nil {
				slog.Warn("MetricProviderClass not found for metric", "class", m.GetProvider(), "metric", m.GetName())
				continue
			}
			if class.Spec.Type == "Kubelet" || class.Spec.Type == "Prometheus" {
				relevantMetrics = append(relevantMetrics, m)
			}
		}
		if len(relevantMetrics) > 0 && pol.GetSelector() != "" {
			policies = append(policies, &groupedPolicy{
				Namespace: pol.GetId().GetNamespace(),
				Name:      pol.GetId().GetName(),
				Selector:  pol.GetSelector(),
				Metrics:   relevantMetrics,
			})
		}
	}

	// 3. List the pods of each policy on this node.
	for _, pol := range policies {
		pol.Pods = a.listPods(ctx, pol)
	}

	// 4. Publish the receivers of each target, then run one goroutine per
	// target.
	rcv := a.buildReceivers(policies)
	a.receivers.Store(&rcv)
	scrapers.sync(ctx, slices.Collect(maps.Keys(rcv)))
}

type groupedPolicy struct {
	Namespace string
	Name      string
	Selector  string
	Metrics   []*pb.MetricDefinition
	// Pods are the scrapable pods of the policy on this node.
	Pods []corev1.Pod
}

// listPods returns the scrapable pods of a policy on this node.
func (a *CoreNodeMetricsProvider) listPods(ctx context.Context, pol *groupedPolicy) []corev1.Pod {
	opts := metav1.ListOptions{
		LabelSelector: pol.Selector,
	}
	if a.nodeName != "" {
		opts.FieldSelector = fmt.Sprintf("spec.nodeName=%s", a.nodeName)
	}

	pods, err := a.kubeClient.CoreV1().Pods(pol.Namespace).List(ctx, opts)
	if err != nil {
		slog.Error("Error listing pods", "error", err)
		return nil
	}
	slog.Debug("Found pods for policy", "policy", pol.Name, "count", len(pods.Items))

	var scrapable []corev1.Pod
	for _, pod := range pods.Items {
		if shouldScrape(&pod) {
			scrapable = append(scrapable, pod)
		}
	}
	return scrapable
}

// exporterKind is the exporter that reads a scrape target.
type exporterKind string

const (
	exporterKubelet    exporterKind = "kubelet"
	exporterPrometheus exporterKind = "prometheus"
)

// target is an endpoint to scrape and how to scrape it. It identifies its
// scraper: a changed target is a different target, whose scraper replaces the
// previous one. It must stay comparable, and hold only what changes rarely:
// what changes often (policies, pods) goes in its receivers.
type target struct {
	exporter exporterKind
	url      string
	token    string        // Bearer token, if the endpoint requires one.
	interval time.Duration // Interval between two scrapes of the endpoint.
}

// classScrapeInterval returns the scrape interval of a class.
func classScrapeInterval(class *xasv1.MetricProviderClass) time.Duration {
	val, ok := class.Spec.Config[scrapeIntervalKey]
	if !ok {
		return defaultScrapeInterval
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		slog.Warn("Invalid scrape interval of MetricProviderClass, using the default", "class", class.Name, "value", val, "default", defaultScrapeInterval, "error", err)
		return defaultScrapeInterval
	}
	if d < minScrapeInterval {
		slog.Warn("Scrape interval of MetricProviderClass below the minimum, using the minimum", "class", class.Name, "value", val, "minimum", minScrapeInterval)
		return minScrapeInterval
	}
	return d
}

// receivers maps each target to the metrics that read it.
type receivers map[target][]metricUse

// metricUse is a metric of a policy that reads an endpoint, along with the
// pods of the policy whose samples it reports.
type metricUse struct {
	policy *groupedPolicy
	def    *pb.MetricDefinition
	class  *xasv1.MetricProviderClass
	pods   []corev1.Pod
}

// buildReceivers returns the targets to scrape for the metrics of the
// policies, the kubelet endpoint of this node and the Prometheus endpoint of
// each pod, along with the metrics that read each. An endpoint read by
// several metrics of the same exporter, of one or several policies and
// classes, is a single target, scraped at the shortest scrape interval of
// their classes.
func (a *CoreNodeMetricsProvider) buildReceivers(policies []*groupedPolicy) receivers {
	// Group the uses by endpoint (a target without its interval) first, and
	// keep the shortest interval of each.
	uses := make(map[target][]metricUse)
	intervals := make(map[target]time.Duration)
	classIntervals := make(map[string]time.Duration) // Parsed once per class.
	add := func(endpoint target, use metricUse) {
		uses[endpoint] = append(uses[endpoint], use)
		interval, ok := classIntervals[use.class.Name]
		if !ok {
			interval = classScrapeInterval(use.class)
			classIntervals[use.class.Name] = interval
		}
		if cur, ok := intervals[endpoint]; !ok || interval < cur {
			intervals[endpoint] = interval
		}
	}

	for _, pol := range policies {
		for _, m := range pol.Metrics {
			class, err := a.providerLister.Get(m.GetProvider())
			if err != nil {
				continue
			}

			switch class.Spec.Type {
			case "Kubelet":
				if a.hostIP == "" {
					continue
				}
				endpoint := target{
					exporter: exporterKubelet,
					url:      endpointURL("https", a.hostIP, param(m, class, "port"), param(m, class, "path"), "10250", "/metrics/resource"),
					token:    a.token,
				}
				add(endpoint, metricUse{policy: pol, def: m, class: class, pods: pol.Pods})

			case "Prometheus":
				if param(m, class, "metric") == "" {
					continue
				}
				for _, pod := range pol.Pods {
					if pod.Status.PodIP == "" {
						// The pod has no IP yet: there is nothing to scrape.
						continue
					}
					endpoint := target{
						exporter: exporterPrometheus,
						url:      endpointURL("http", pod.Status.PodIP, param(m, class, "port"), param(m, class, "path"), "8080", "/metrics"),
					}
					add(endpoint, metricUse{policy: pol, def: m, class: class, pods: []corev1.Pod{pod}})
				}

			default:
				slog.Warn("Unknown provider type for metric", "type", class.Spec.Type, "metric", m.GetName())
			}
		}
	}

	rcv := make(receivers, len(uses))
	for endpoint, u := range uses {
		t := endpoint
		t.interval = intervals[endpoint]
		rcv[t] = u
	}
	return rcv
}

// scrapeTarget scrapes the endpoint of a target once and exports every metric
// that reads it in the latest receivers, returning the batches of each policy.
func (a *CoreNodeMetricsProvider) scrapeTarget(ctx context.Context, t target) map[*groupedPolicy][]*pb.MetricBatch {
	var uses []metricUse
	if rcv := a.receivers.Load(); rcv != nil {
		uses = (*rcv)[t]
	}
	if len(uses) == 0 {
		// The target was just removed: its scraper is being stopped.
		return nil
	}

	var client *http.Client
	var exporter Exporter
	switch t.exporter {
	case exporterKubelet:
		client = a.kubeletClient
		exporter = a.kubelet
	case exporterPrometheus:
		client = a.httpClient
		exporter = prometheusExporter{}
	default:
		slog.Error("Unknown exporter for scrape target", "exporter", t.exporter, "url", t.url)
		return nil
	}

	families, err := scrapeEndpoint(ctx, client, t.url, t.token)
	if err != nil {
		if ctx.Err() == nil {
			slog.Error("Failed to scrape endpoint", "exporter", t.exporter, "url", t.url, "error", err)
		}
		return nil
	}
	batches := make(map[*groupedPolicy][]*pb.MetricBatch)
	for _, u := range uses {
		for _, pod := range u.pods {
			batches[u.policy] = append(batches[u.policy], exporter.Export(families, pod, u.def, u.class)...)
		}
	}
	if t.exporter == exporterKubelet {
		a.kubelet.forgetUnseen()
	}
	return batches
}

// scrapeAndSend scrapes the endpoint of a target once and queues the batches
// of each policy for sending.
func (a *CoreNodeMetricsProvider) scrapeAndSend(ctx context.Context, t target) {
	for pol, batches := range a.scrapeTarget(ctx, t) {
		if len(batches) == 0 {
			continue
		}
		a.sender.enqueue(pb.IngestMetricsRequest_builder{
			Timestamp: timestamppb.Now(),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new(pol.Namespace),
					Name:      new(pol.Name),
					Batches:   batches,
				}.Build(),
			},
		}.Build())
	}
}

// sendBatch sends a request to the Server, with a 5 s timeout.
func (a *CoreNodeMetricsProvider) sendBatch(ctx context.Context, pbReq *pb.IngestMetricsRequest) error {
	pbReq.SetClusterName(a.clusterName)

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	slog.Debug("Sending metrics batch", "policies", len(pbReq.GetPolicyMetrics()))
	resp, err := a.grpcClient.IngestMetrics(ctx, pbReq)
	if err != nil {
		return err
	}
	slog.Debug("Batch sent", "success", resp.GetSuccess())
	return nil
}

// shouldScrape reports whether the metrics of a pod can be scraped: only a
// running pod has containers to collect metrics from. This is not an
// eligibility decision: whether a scraped sample is eventually considered
// (e.g. depending on the pod's readiness, or whether it is shutting down) is
// decided by the xAS Server, which knows the pod's lifecycle. See
// podutil.IsEligible.
func shouldScrape(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodRunning
}
