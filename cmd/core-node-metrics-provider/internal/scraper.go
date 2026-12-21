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
	"k8s.io/apimachinery/pkg/labels"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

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

// Config is the configuration the provider reads on each use, so that it picks
// up reloads.
type Config interface {
	// ReconcileInterval is the interval between two periodic reconciliations
	// of the scrape targets with the policies and their pods.
	ReconcileInterval() time.Duration
}

type CoreNodeMetricsProvider struct {
	cfg Config

	// podLister lists the pods of this node, from the cache of a pod informer.
	podLister      corelisters.PodLister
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

	// eventPolicies holds every policy in this cluster with a label selector,
	// regardless of metric provider, so pod lifecycle events are collected for
	// all managed workloads.
	eventPolicies atomic.Pointer[[]policySelector]
	eventDedup    *eventDedupCache

	// sender sends the requests of the scrapers to the Server.
	sender      *sender[*pb.IngestMetricsRequest]
	eventSender *sender[*pb.IngestEventsRequest]

	// reconcileRequests holds a pending request for a reconcile ahead of the
	// next periodic one. See RequestReconcile.
	reconcileRequests chan struct{}
}

func NewCoreNodeMetricsProvider(cfg Config, podLister corelisters.PodLister, providerLister listers.MetricProviderClassLister, serverAddress, nodeName, hostIP, clusterName string) (*CoreNodeMetricsProvider, error) {
	token, _ := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")

	conn, err := grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("creating the xAS Server client: %w", err)
	}
	client := pb.NewXASServerClient(conn)

	a := &CoreNodeMetricsProvider{
		cfg:            cfg,
		podLister:      podLister,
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
		kubelet:           newKubeletExporter(nodeName),
		eventDedup:        newEventDedupCache(maxNodeDedupKeys),
		reconcileRequests: make(chan struct{}, 1),
	}
	a.sender = newSender(sendQueueSize, sendFlushTimeout, a.sendBatch)
	a.eventSender = newSender(eventQueueSize, sendFlushTimeout, a.sendEvents)
	a.eventSender.onDropped = a.forgetEventRequest
	return a, nil
}

// Run runs one goroutine per scrape target, and reconciles the scrape targets
// with the policies and their pods every ReconcileInterval, and whenever a
// reconcile is requested, until the context is cancelled.
func (a *CoreNodeMetricsProvider) Run(ctx context.Context) {
	defer a.grpcConn.Close()

	// The senders outlive the scrapers: on shutdown, the scrapers are
	// stopped first, then the senders send what was queued.
	sendCtx, stopSending := context.WithCancel(context.WithoutCancel(ctx))
	sendingDone := make(chan struct{})
	go func() {
		defer close(sendingDone)
		a.sender.run(sendCtx)
	}()
	eventSendingDone := make(chan struct{})
	go func() {
		defer close(eventSendingDone)
		a.eventSender.run(sendCtx)
	}()
	defer func() {
		stopSending()
		<-sendingDone
		<-eventSendingDone
	}()

	scrapers := newScraperSet(a.scrapeAndSend)
	defer scrapers.stop()

	// A timer re-armed after each periodic reconcile, rather than a ticker,
	// so that a reloaded interval takes effect.
	timer := time.NewTimer(a.cfg.ReconcileInterval())
	defer timer.Stop()
	for {
		if err := a.reconcile(ctx, scrapers); err != nil && ctx.Err() == nil {
			slog.Error("Failed to reconcile the scrape targets", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			timer.Reset(a.cfg.ReconcileInterval())
		case <-a.reconcileRequests:
		}
	}
}

// RequestReconcile requests a reconcile of the scrape targets ahead of the
// next periodic one. It doesn't block: the requests made before the reconcile
// starts are merged into one.
func (a *CoreNodeMetricsProvider) RequestReconcile() {
	select {
	case a.reconcileRequests <- struct{}{}:
	default:
	}
}

// PodEventHandler returns the event handler of the pod informer: it inspects
// pods for OOMKilled lifecycle events and requests a reconcile when a pod
// changes in a way that affects scrape targets.
func (a *CoreNodeMetricsProvider) PodEventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if pod, ok := obj.(*corev1.Pod); ok {
				a.collectPodEvents(pod)
			}
			a.RequestReconcile()
		},
		UpdateFunc: func(oldObj, newObj any) {
			oldPod, ok1 := oldObj.(*corev1.Pod)
			newPod, ok2 := newObj.(*corev1.Pod)
			if ok2 {
				a.collectPodEvents(newPod)
			}
			if !ok1 || !ok2 || scrapeChanged(oldPod, newPod) {
				a.RequestReconcile()
			}
		},
		DeleteFunc: func(obj any) {
			if pod := podFromDeleteObj(obj); pod != nil {
				a.collectPodEvents(pod)
			}
			a.RequestReconcile()
		},
	}
}

func podFromDeleteObj(obj any) *corev1.Pod {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	pod, _ := obj.(*corev1.Pod)
	return pod
}

// scrapeChanged reports whether a pod changed in a way that affects its scrape
// targets: its labels (which policies select it), its phase (whether it's
// scraped), or its IP (its Prometheus endpoint).
func scrapeChanged(oldPod, newPod *corev1.Pod) bool {
	return !maps.Equal(oldPod.Labels, newPod.Labels) ||
		oldPod.Status.Phase != newPod.Status.Phase ||
		oldPod.Status.PodIP != newPod.Status.PodIP
}

// ClassEventHandler returns the event handler of the MetricProviderClass
// informer: it requests a reconcile on every change of a class.
func (a *CoreNodeMetricsProvider) ClassEventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { a.RequestReconcile() },
		UpdateFunc: func(any, any) { a.RequestReconcile() },
		DeleteFunc: func(any) { a.RequestReconcile() },
	}
}

// reconcile computes the scrape targets of the policies and their pods on this
// node, and makes the scrapers match them. On error, the scrapers are left
// unchanged.
func (a *CoreNodeMetricsProvider) reconcile(ctx context.Context, scrapers *scraperSet) error {
	slog.Debug("Reconciling scrape targets")

	// 1. Get Policies from Server
	listCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req := pb.ListPoliciesRequest_builder{ClusterName: new(a.clusterName)}.Build()
	pols, err := xasgrpc.ListAllPages(listCtx, req, a.grpcClient.ListPolicies, (*pb.ListPoliciesResponse).GetPolicies)
	if err != nil {
		return fmt.Errorf("listing policies: %w", err)
	}

	slog.Debug("Found policies", "count", len(pols))

	// 2. Group the metrics of the providers this binary implements by policy,
	// and collect label selectors for all policies so pod lifecycle events are
	// reported regardless of metric provider.
	var policies []*groupedPolicy
	var evPolicies []policySelector
	for _, pol := range pols {
		if pol.GetSelector() != "" {
			if sel, err := labels.Parse(pol.GetSelector()); err == nil {
				evPolicies = append(evPolicies, policySelector{
					namespace: pol.GetId().GetNamespace(),
					name:      pol.GetId().GetName(),
					selector:  sel,
				})
			} else {
				slog.Warn("Skipping invalid policy selector for lifecycle events", "namespace", pol.GetId().GetNamespace(), "policy", pol.GetId().GetName(), "selector", pol.GetSelector(), "error", err)
			}
		}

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
	a.eventPolicies.Store(&evPolicies)

	// Sweep existing pods on this node for lifecycle events that occurred
	// before this provider learned about their policy.
	a.sweepPolicyEvents(evPolicies)

	// 3. List the pods of each policy on this node. A policy whose selector
	// is invalid is skipped: it must not prevent scraping the others.
	var valid []*groupedPolicy
	for _, pol := range policies {
		pods, err := a.listPods(pol)
		if err != nil {
			slog.Error("Failed to list the pods of policy", "namespace", pol.Namespace, "policy", pol.Name, "error", err)
			continue
		}
		pol.Pods = pods
		valid = append(valid, pol)
	}

	// 4. Publish the receivers of each target, then run one goroutine per
	// target.
	rcv := a.buildReceivers(valid)
	a.receivers.Store(&rcv)
	scrapers.sync(ctx, slices.Collect(maps.Keys(rcv)))
	return nil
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
func (a *CoreNodeMetricsProvider) listPods(pol *groupedPolicy) ([]corev1.Pod, error) {
	selector, err := labels.Parse(pol.Selector)
	if err != nil {
		return nil, fmt.Errorf("parsing the selector %q: %w", pol.Selector, err)
	}
	pods, err := a.podLister.Pods(pol.Namespace).List(selector)
	if err != nil {
		return nil, err
	}
	slog.Debug("Found pods for policy", "policy", pol.Name, "count", len(pods))

	var scrapable []corev1.Pod
	for _, pod := range pods {
		if shouldScrape(pod) {
			scrapable = append(scrapable, *pod)
		}
	}
	return scrapable, nil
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
// several metrics of the same exporter, of one or several policies, is a
// single target, scraped at the scrape interval of its class.
func (a *CoreNodeMetricsProvider) buildReceivers(policies []*groupedPolicy) receivers {
	rcv := make(receivers)
	for _, pol := range policies {
		for _, m := range pol.Metrics {
			class, err := a.providerLister.Get(m.GetProvider())
			if err != nil {
				continue
			}
			interval := classScrapeInterval(class)

			switch class.Spec.Type {
			case "Kubelet":
				if a.hostIP == "" {
					continue
				}
				t := target{
					exporter: exporterKubelet,
					url:      endpointURL("https", a.hostIP, param(m, class, "port"), param(m, class, "path"), "10250", "/metrics/resource"),
					token:    a.token,
					interval: interval,
				}
				rcv[t] = append(rcv[t], metricUse{policy: pol, def: m, class: class, pods: pol.Pods})

			case "Prometheus":
				if param(m, class, "metric") == "" {
					continue
				}
				for _, pod := range pol.Pods {
					if pod.Status.PodIP == "" {
						// The pod has no IP yet: there is nothing to scrape.
						continue
					}
					t := target{
						exporter: exporterPrometheus,
						url:      endpointURL("http", pod.Status.PodIP, param(m, class, "port"), param(m, class, "path"), "8080", "/metrics"),
						interval: interval,
					}
					rcv[t] = append(rcv[t], metricUse{policy: pol, def: m, class: class, pods: []corev1.Pod{pod}})
				}

			default:
				slog.Warn("Unknown provider type for metric", "type", class.Spec.Type, "metric", m.GetName())
			}
		}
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
	if t.exporter == exporterKubelet {
		a.kubelet.recordMemoryWorkingSet(families, time.Now())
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

func (a *CoreNodeMetricsProvider) sendEvents(ctx context.Context, pbReq *pb.IngestEventsRequest) error {
	pbReq.SetClusterName(a.clusterName)

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	slog.Debug("Sending lifecycle events", "policies", len(pbReq.GetPolicyEvents()))
	resp, err := a.grpcClient.IngestEvents(ctx, pbReq)
	if err != nil {
		return err
	}
	slog.Debug("Lifecycle events sent", "accepted", resp.GetAccepted())
	return nil
}

func (a *CoreNodeMetricsProvider) forgetEventRequest(req *pb.IngestEventsRequest) {
	if a.eventDedup == nil {
		return
	}
	for _, batch := range req.GetPolicyEvents() {
		for _, evt := range batch.GetEvents() {
			a.eventDedup.forget(eventDedupKey(batch.GetNamespace(), batch.GetName(), evt.GetId()))
		}
	}
}

func (a *CoreNodeMetricsProvider) lastMemoryUsage(ns, pod, container string, oomAt, now time.Time) int64 {
	if a.kubelet == nil {
		return 0
	}
	return a.kubelet.lastMemoryUsage(ns, pod, container, oomAt, now)
}

func (a *CoreNodeMetricsProvider) collectPodEvents(pod *corev1.Pod) {
	if pod == nil || a.eventSender == nil || a.eventDedup == nil {
		return
	}
	polsPtr := a.eventPolicies.Load()
	if polsPtr == nil || len(*polsPtr) == 0 {
		return
	}

	var matched []policySelector
	podLabels := labels.Set(pod.Labels)
	for _, ps := range *polsPtr {
		if ps.namespace == pod.Namespace && ps.selector.Matches(podLabels) {
			matched = append(matched, ps)
		}
	}
	if len(matched) == 0 {
		return
	}

	now := time.Now()
	lastMem := func(ns, podName, container string, oomAt time.Time) int64 {
		return a.lastMemoryUsage(ns, podName, container, oomAt, now)
	}
	raw := extractPodEvents(pod, lastMem, now)
	if len(raw) == 0 {
		return
	}

	// Enqueue one request per policy so a NotFound error for a recently
	// deleted policy cannot abort or drop delivery for other live policies.
	for _, ps := range matched {
		var unseen []*pb.PodEvent
		for _, evt := range raw {
			if a.eventDedup.markSeen(eventDedupKey(ps.namespace, ps.name, evt.GetId())) {
				unseen = append(unseen, evt)
			}
		}
		if len(unseen) > 0 {
			a.eventSender.enqueue(pb.IngestEventsRequest_builder{
				PolicyEvents: []*pb.PolicyEventBatch{
					pb.PolicyEventBatch_builder{
						Namespace: new(ps.namespace),
						Name:      new(ps.name),
						Events:    unseen,
					}.Build(),
				},
			}.Build())
		}
	}
}

func (a *CoreNodeMetricsProvider) sweepPolicyEvents(pols []policySelector) {
	if a.podLister == nil || a.eventSender == nil || a.eventDedup == nil || len(pols) == 0 {
		return
	}
	for _, ps := range pols {
		pods, err := a.podLister.Pods(ps.namespace).List(ps.selector)
		if err != nil {
			continue
		}
		var unseen []*pb.PodEvent
		now := time.Now()
		lastMem := func(ns, podName, container string, oomAt time.Time) int64 {
			return a.lastMemoryUsage(ns, podName, container, oomAt, now)
		}
		for _, pod := range pods {
			for _, evt := range extractPodEvents(pod, lastMem, now) {
				if a.eventDedup.markSeen(eventDedupKey(ps.namespace, ps.name, evt.GetId())) {
					unseen = append(unseen, evt)
				}
			}
		}
		if len(unseen) > 0 {
			a.eventSender.enqueue(pb.IngestEventsRequest_builder{
				PolicyEvents: []*pb.PolicyEventBatch{
					pb.PolicyEventBatch_builder{
						Namespace: new(ps.namespace),
						Name:      new(ps.name),
						Events:    unseen,
					}.Build(),
				},
			}.Build())
		}
	}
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
