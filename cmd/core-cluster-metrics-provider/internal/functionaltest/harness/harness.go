package harness

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/httpclient"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/manager"
	fakeclientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned/fake"
	informers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/informers/externalversions"
)

const (
	defaultClusterName         = "test-cluster"
	defaultReconciliationDelay = 10 * time.Millisecond
	defaultPolicySyncInterval  = 25 * time.Millisecond
	cacheSyncTimeout           = 5 * time.Second
	shutdownTimeout            = 5 * time.Second
)

// Options customizes the functional test Harness.
type Options struct {
	ClusterName         string
	ReconciliationDelay time.Duration
	PolicySyncInterval  time.Duration
	MaxHTTPResponseSize int64
}

// Harness owns the System Under Test (core-cluster-metrics-provider Manager +
// Scrapers + Fetchers + Exporters) and its hermetic test doubles (FakeXASServer,
// FakePrometheus, and a fake Kubernetes clientset with a real
// SharedInformerFactory).
type Harness struct {
	ClusterName string
	Prometheus  *FakePrometheus
	XASServer   *FakeXASServer

	xasKubeClient *fakeclientset.Clientset
	factory       informers.SharedInformerFactory
	mgr           *manager.Manager
	cancel        context.CancelFunc
	done          chan struct{}
	started       bool
}

// New initializes a Harness with all collaborators wired together. Call
// Start(t) to launch the SUT (which registers shutdown with t.Cleanup so the
// SUT always stops before any test servers created before Start).
func New(t *testing.T, opts Options) *Harness {
	t.Helper()

	if opts.ClusterName == "" {
		opts.ClusterName = defaultClusterName
	}
	if opts.ReconciliationDelay == 0 {
		opts.ReconciliationDelay = defaultReconciliationDelay
	}
	if opts.PolicySyncInterval == 0 {
		opts.PolicySyncInterval = defaultPolicySyncInterval
	}

	prom := NewFakePrometheus(t)
	xasSrv := NewFakeXASServer(t)
	kubeClient := fakeclientset.NewSimpleClientset()
	factory := informers.NewSharedInformerFactory(kubeClient, 0)
	providerInformer := factory.XAS().V1().MetricProviderClasses()

	httpClient := httpclient.New(httpclient.Config{
		MaxResponseSize: opts.MaxHTTPResponseSize,
	})

	mgr, err := manager.New(
		&manager.Options{
			ClusterName:         opts.ClusterName,
			ReconciliationDelay: opts.ReconciliationDelay,
			PolicySyncInterval:  opts.PolicySyncInterval,
		},
		providerInformer,
		xasSrv.Client(),
		httpClient,
	)
	if err != nil {
		t.Fatalf("Initializing manager: %v", err)
	}

	return &Harness{
		ClusterName:   opts.ClusterName,
		Prometheus:    prom,
		XASServer:     xasSrv,
		xasKubeClient: kubeClient,
		factory:       factory,
		mgr:           mgr,
	}
}

// Start starts the SharedInformerFactory, waits for cache sync, launches the
// Manager in a background goroutine, and registers Stop with t.Cleanup.
func (h *Harness) Start(t *testing.T) {
	t.Helper()
	if h.started {
		t.Fatal("Harness.Start called more than once")
	}
	ctx, cancel := context.WithCancel(t.Context())
	h.factory.Start(ctx.Done())
	syncCtx, cancelSync := context.WithTimeout(ctx, cacheSyncTimeout)
	defer cancelSync()
	if !cache.WaitForNamedCacheSyncWithContext(syncCtx, h.factory.XAS().V1().MetricProviderClasses().Informer().HasSynced) {
		cancel()
		h.factory.Shutdown()
		t.Fatal("Timed out waiting for MetricProviderClass informer cache sync")
	}

	h.cancel = cancel
	h.done = make(chan struct{})
	h.started = true
	// Register cleanup on Start (LIFO) so Stop runs before any additional
	// test servers created between New and Start are closed.
	t.Cleanup(func() { h.Stop(t) })

	go func() {
		h.mgr.Run(ctx)
		close(h.done)
	}()
}

// Stop cancels the SUT context and waits for clean shutdown of both the
// Manager and the SharedInformerFactory. Safe to call multiple times.
func (h *Harness) Stop(t *testing.T) {
	t.Helper()
	if !h.started || h.cancel == nil {
		return
	}
	h.cancel()
	h.cancel = nil
	select {
	case <-h.done:
	case <-time.After(shutdownTimeout):
		t.Error("Timed out waiting for Manager to shut down")
	}
	h.factory.Shutdown()
}

// CreateMetricProviderClass creates a MetricProviderClass in the fake
// Kubernetes API (propagating through the real SharedInformer).
func (h *Harness) CreateMetricProviderClass(t *testing.T, class *xasv1.MetricProviderClass) *xasv1.MetricProviderClass {
	t.Helper()
	created, err := h.xasKubeClient.XASV1().MetricProviderClasses().Create(t.Context(), class, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Creating MetricProviderClass %q: %v", class.Name, err)
	}
	return created
}

// UpdateMetricProviderClass updates a MetricProviderClass in the fake
// Kubernetes API (triggering real informer update handlers).
func (h *Harness) UpdateMetricProviderClass(t *testing.T, class *xasv1.MetricProviderClass) *xasv1.MetricProviderClass {
	t.Helper()
	updated, err := h.xasKubeClient.XASV1().MetricProviderClasses().Update(t.Context(), class, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("Updating MetricProviderClass %q: %v", class.Name, err)
	}
	return updated
}

// DeleteMetricProviderClass deletes a MetricProviderClass from the fake
// Kubernetes API (triggering real informer delete handlers).
func (h *Harness) DeleteMetricProviderClass(t *testing.T, name string) {
	t.Helper()
	if err := h.xasKubeClient.XASV1().MetricProviderClasses().Delete(t.Context(), name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("Deleting MetricProviderClass %q: %v", name, err)
	}
}

// WaitForActiveScrapers blocks until the manager's active_scrapers Prometheus
// gauge total equals want or timeout elapses.
func (h *Harness) WaitForActiveScrapers(timeout time.Duration, want float64) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		got, err := activeScrapersTotal()
		if err != nil {
			return err
		}
		if got == want {
			return nil
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			return fmt.Errorf("timed out after %s waiting for active scrapers == %v (got %v)", timeout, want, got)
		}
	}
}

func activeScrapersTotal() (float64, error) {
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return 0, fmt.Errorf("gathering prometheus metrics: %w", err)
	}
	var total float64
	for _, mf := range families {
		if mf.GetName() != "xas_cluster_metrics_provider_manager_active_scrapers" {
			continue
		}
		for _, m := range mf.GetMetric() {
			total += m.GetGauge().GetValue()
		}
	}
	return total, nil
}
