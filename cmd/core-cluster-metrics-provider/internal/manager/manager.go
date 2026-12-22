// Package manager reconciles xAS ScalingPolicies and MetricProviderClasses into
// independent per-metric scraper goroutines.
package manager

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/workqueue"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
	xasinformers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/informers/externalversions/xas/v1"
	xaslisters "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

const (
	reconcileKey         = "reconcile-all"
	backoffBaseDelay     = 1 * time.Second
	backoffMaxDelay      = 1 * time.Minute
	fallbackSyncInterval = 5 * time.Second
)

// XASClient is the subset of pb.XASServerClient required by the Manager and
// its exporters.
type XASClient interface {
	exporter.IngestClient
	ListPolicies(ctx context.Context, in *pb.ListPoliciesRequest, opts ...grpc.CallOption) (*pb.ListPoliciesResponse, error)
}

type activeScraper struct {
	stop   context.CancelFunc
	policy policy.ID
	metric string
	owner  string
}

// Manager reconciles policies and MetricProviderClasses and manages the
// lifecycle of all active per-metric scrapers.
type Manager struct {
	options           *Options
	queue             workqueue.TypedRateLimitingInterface[string]
	scrapers          map[scrapingOptionsKey]activeScraper
	lastInvalidErrors map[string]string
	lastStartErrors   map[scrapingOptionsKey]string
	providerLister    xaslisters.MetricProviderClassLister
	xasClient         XASClient
	httpClient        *http.Client
	startJitterFn     func(time.Duration) time.Duration
	reconcileFailing  atomic.Bool
	wg                sync.WaitGroup
}

// New creates a Manager and registers event handlers on providerInformer.
func New(
	opts *Options,
	providerInformer xasinformers.MetricProviderClassInformer,
	xasClient XASClient,
	httpClient *http.Client,
) (*Manager, error) {
	if err := validateManagerOptions(opts); err != nil {
		return nil, err
	}
	if providerInformer == nil {
		return nil, fmt.Errorf("metric provider class informer is required")
	}
	if xasClient == nil {
		return nil, fmt.Errorf("xAS client is required")
	}
	if httpClient == nil {
		return nil, fmt.Errorf("HTTP client is required")
	}

	m := newManager(opts, providerInformer.Lister(), xasClient, httpClient)
	if err := m.registerEventHandlers(providerInformer); err != nil {
		m.queue.ShutDown()
		return nil, fmt.Errorf("registering MetricProviderClass event handlers: %w", err)
	}
	return m, nil
}

func newManager(
	opts *Options,
	providerLister xaslisters.MetricProviderClassLister,
	xasClient XASClient,
	httpClient *http.Client,
) *Manager {
	return &Manager{
		options: opts,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.NewTypedItemExponentialFailureRateLimiter[string](backoffBaseDelay, backoffMaxDelay),
			workqueue.TypedRateLimitingQueueConfig[string]{
				Name: "core-cluster-metrics-provider-manager",
			},
		),
		scrapers:          make(map[scrapingOptionsKey]activeScraper),
		lastInvalidErrors: make(map[string]string),
		lastStartErrors:   make(map[scrapingOptionsKey]string),
		providerLister:    providerLister,
		xasClient:         xasClient,
		httpClient:        httpClient,
		startJitterFn: func(period time.Duration) time.Duration {
			if period <= 0 {
				return 0
			}
			return rand.N(period)
		},
	}
}

// Run starts the policy sync loop and single-threaded reconciliation worker,
// blocking until ctx is cancelled and all active scrapers have exited.
func (m *Manager) Run(ctx context.Context) {
	ctx = log.CtxWithAttrs(ctx, log.ClusterAttr(m.options.ClusterName))
	var loopsWG sync.WaitGroup

	// Periodic policy sync & heartbeat: enqueues reconcileKey immediately and
	// every PolicySyncInterval when healthy. While reconcile is failing, the
	// workqueue rate limiter owns backoff retries so this loop does not defeat
	// exponential backoff. Uses a re-armed timer so reloaded intervals take
	// effect.
	loopsWG.Add(1)
	go func() {
		defer loopsWG.Done()
		if ctx.Err() != nil {
			return
		}
		if !m.reconcileFailing.Load() {
			m.queue.Add(reconcileKey)
		}
		timer := time.NewTimer(m.policySyncInterval())
		defer timer.Stop()
		for {
			select {
			case <-timer.C:
				if ctx.Err() != nil {
					return
				}
				if !m.reconcileFailing.Load() {
					m.queue.Add(reconcileKey)
				}
				timer.Reset(m.policySyncInterval())
			case <-ctx.Done():
				return
			}
		}
	}()

	// Single reconciliation worker (owns m.scrapers exclusively).
	loopsWG.Add(1)
	go func() {
		defer loopsWG.Done()
		wait.UntilWithContext(ctx, m.runWorker, time.Second)
	}()

	<-ctx.Done()
	m.queue.ShutDown()
	loopsWG.Wait()

	// Stop all active scrapers and wait for their goroutines to finish.
	for key, active := range m.scrapers {
		active.stop()
		delete(m.scrapers, key)
	}
	m.wg.Wait()
}

func (m *Manager) policySyncInterval() time.Duration {
	var d time.Duration
	if m.options.Config != nil {
		d = m.options.Config.PolicySyncInterval()
	} else {
		d = m.options.PolicySyncInterval
	}
	if d <= 0 {
		return fallbackSyncInterval
	}
	return d
}

func (m *Manager) reconciliationDelay() time.Duration {
	if m.options.Config != nil {
		return m.options.Config.ReconciliationDelay()
	}
	return m.options.ReconciliationDelay
}

func (m *Manager) enqueueReconcile() {
	if delay := m.reconciliationDelay(); delay > 0 {
		m.queue.AddAfter(reconcileKey, delay)
		return
	}
	m.queue.Add(reconcileKey)
}

func (m *Manager) runWorker(ctx context.Context) {
	for m.processNextWorkItem(ctx) {
	}
}

func (m *Manager) processNextWorkItem(ctx context.Context) bool {
	key, shutdown := m.queue.Get()
	if shutdown {
		return false
	}
	defer m.queue.Done(key)

	if err := m.reconcileAll(ctx); err != nil {
		if ctx.Err() != nil {
			return false
		}
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey)).
			ErrorContext(ctx, "Error reconciling metric scrapers", log.ErrAttr(err))
		m.reconcileFailing.Store(true)
		m.queue.AddRateLimited(key)
		return true
	}

	m.reconcileFailing.Store(false)
	m.queue.Forget(key)
	return true
}

func validateManagerOptions(opts *Options) error {
	if opts == nil {
		return fmt.Errorf("manager options are required")
	}
	if opts.ClusterName == "" {
		return fmt.Errorf("cluster name is required")
	}
	if opts.ScraperOptions != nil {
		if opts.ScraperOptions.Period <= 0 || opts.ScraperOptions.Timeout <= 0 {
			return fmt.Errorf("scraper period and timeout must be positive")
		}
		if opts.ScraperOptions.Timeout > opts.ScraperOptions.Period {
			return fmt.Errorf("scraper timeout (%s) must not exceed period (%s)", opts.ScraperOptions.Timeout, opts.ScraperOptions.Period)
		}
	}
	if opts.Config != nil {
		if opts.Config.PolicySyncInterval() <= 0 {
			return fmt.Errorf("policy sync interval must be positive")
		}
		if opts.Config.ReconciliationDelay() < 0 {
			return fmt.Errorf("reconciliation delay must not be negative")
		}
	} else {
		if opts.PolicySyncInterval <= 0 {
			return fmt.Errorf("policy sync interval must be positive")
		}
		if opts.ReconciliationDelay < 0 {
			return fmt.Errorf("reconciliation delay must not be negative")
		}
	}
	return nil
}
