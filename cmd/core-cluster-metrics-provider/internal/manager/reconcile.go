package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter/externalexporter"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter/podexporter"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/fetcher/promqlfetcher"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/scraper"
	xasgrpc "github.com/gke-labs/extensible-workload-autoscaler/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

const (
	listPoliciesTimeout = 15 * time.Second
	reconcileStatusOK   = "success"
	reconcileStatusErr  = "error"
)

// reconcileAll synchronizes the running scrapers with the current policies on
// xAS Server and MetricProviderClass resources in Kubernetes.
func (m *Manager) reconcileAll(ctx context.Context) error {
	start := time.Now()
	status := reconcileStatusOK
	recordMetrics := true
	defer func() {
		if recordMetrics {
			reconcilesTotal.WithLabelValues(status).Inc()
			reconcileDurationSeconds.Observe(time.Since(start).Seconds())
		}
	}()

	required, err := m.requiredScrapers(ctx)
	if err != nil {
		if ctx.Err() != nil {
			recordMetrics = false
			return err
		}
		status = reconcileStatusErr
		return err
	}
	if ctx.Err() != nil {
		recordMetrics = false
		return ctx.Err()
	}

	// Stop scrapers that are no longer required or whose configuration changed.
	for key, active := range m.scrapers {
		if _, ok := required[key]; !ok {
			metricCtx := log.CtxWithAttrs(ctx,
				policy.LogAttr(active.policy),
				log.MetricAttr(active.metric),
				log.OwnerAttr(active.owner),
			)
			slog.InfoContext(metricCtx, "Stopping metric scraper")
			active.stop()
			delete(m.scrapers, key)
		}
	}

	// Start scrapers that are newly required.
	currentStartErrors := make(map[scrapingOptionsKey]string)
	for key, opts := range required {
		if _, exists := m.scrapers[key]; exists {
			continue
		}
		metricCtx := log.CtxWithAttrs(ctx,
			policy.LogAttr(opts.Policy),
			log.MetricAttr(opts.Metric),
			log.OwnerAttr(opts.Owner),
		)
		stop, startErr := m.startScraper(metricCtx, opts)
		if startErr != nil {
			errMsg := startErr.Error()
			currentStartErrors[key] = errMsg
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
				WarnContext(metricCtx, "Error starting metric scraper, skipping", log.ErrAttr(startErr))
			if m.lastStartErrors[key] != errMsg {
				misconfiguredScraperErrorsTotal.WithLabelValues(startErr.errorType, startErr.fetcherType).Inc()
			}
			continue
		}
		slog.InfoContext(metricCtx, "Started metric scraper", "period", opts.Scraper.Period)
		m.scrapers[key] = activeScraper{
			stop:   stop,
			policy: opts.Policy,
			metric: opts.Metric,
			owner:  opts.Owner,
		}
	}
	m.lastStartErrors = currentStartErrors

	return nil
}

func (m *Manager) requiredScrapers(ctx context.Context) (map[scrapingOptionsKey]*scrapingOptions, error) {
	listCtx, cancel := context.WithTimeout(ctx, listPoliciesTimeout)
	defer cancel()

	req := pb.ListPoliciesRequest_builder{ClusterName: new(m.options.ClusterName)}.Build()
	pols, err := xasgrpc.ListAllPages(listCtx, req, m.xasClient.ListPolicies, (*pb.ListPoliciesResponse).GetPolicies)
	if err != nil {
		return nil, fmt.Errorf("listing policies from xAS server: %w", err)
	}

	required := make(map[scrapingOptionsKey]*scrapingOptions)
	currentInvalidErrors := make(map[string]string)

	for _, pol := range pols {
		policyID := policy.IDFromProto(pol.GetId())
		if policyID.Cluster == "" {
			policyID.Cluster = m.options.ClusterName
		}
		policyCtx := log.CtxWithAttrs(ctx, policy.LogAttr(policyID))
		for _, def := range policy.MetricDefinitions(pol) {
			metricCtx := log.CtxWithAttrs(policyCtx, log.MetricAttr(def.GetName()), log.OwnerAttr(def.GetOwner()))
			class, err := m.providerLister.Get(def.GetProvider())
			if err != nil {
				slog.DebugContext(metricCtx, "MetricProviderClass not found for metric", "providerClass", def.GetProvider())
				continue
			}

			so, err := buildScrapingOptions(m.options, policyID, def, class)
			if err != nil {
				id := metricErrorKey(policyID, def)
				errMsg := err.Error()
				currentInvalidErrors[id] = errMsg
				log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
					WarnContext(metricCtx, "Invalid metric configuration, skipping", "providerClass", def.GetProvider(), log.ErrAttr(err))
				if m.lastInvalidErrors[id] != errMsg {
					fetcherType := fetcherTypeUnknown
					var specErr *metricSpecError
					if errors.As(err, &specErr) && specErr.fetcherType != "" {
						fetcherType = specErr.fetcherType
					}
					misconfiguredScraperErrorsTotal.WithLabelValues(errorTypeInvalidMetricSpec, fetcherType).Inc()
				}
				continue
			}
			if so == nil {
				continue
			}
			required[so.key()] = so
		}
	}
	m.lastInvalidErrors = currentInvalidErrors

	return required, nil
}

func metricErrorKey(policyID policy.ID, def *pb.MetricDefinition) string {
	return fmt.Sprintf("%s/%s/%s", policyID, def.GetOwner(), def.GetName())
}

type scraperStartError struct {
	errorType   string
	fetcherType string
	err         error
}

func (e *scraperStartError) Error() string {
	return e.err.Error()
}

func (e *scraperStartError) Unwrap() error {
	return e.err
}

func (m *Manager) startScraper(ctx context.Context, opts *scrapingOptions) (context.CancelFunc, *scraperStartError) {
	f, startErr := m.newFetcher(opts.Fetcher)
	if startErr != nil {
		return nil, startErr
	}

	e, startErr := m.newExporter(opts.Exporter, string(f.Type()))
	if startErr != nil {
		return nil, startErr
	}

	s, err := scraper.New(opts.Scraper, f, e)
	if err != nil {
		return nil, &scraperStartError{
			errorType:   errorTypeScraperCreationError,
			fetcherType: string(f.Type()),
			err:         err,
		}
	}

	fetcherType := string(f.Type())
	activeScrapers.WithLabelValues(fetcherType).Inc()

	scraperCtx, cancel := context.WithCancel(ctx)
	jitter := m.startJitterFn(opts.Scraper.Period)
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer activeScrapers.WithLabelValues(fetcherType).Dec()
		if jitter > 0 {
			timer := time.NewTimer(jitter)
			select {
			case <-scraperCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		s.Run(scraperCtx)
	}()

	return cancel, nil
}

func (m *Manager) newFetcher(rawOpts any) (scraper.Fetcher, *scraperStartError) {
	switch opts := rawOpts.(type) {
	case *promqlfetcher.Options:
		f, err := promqlfetcher.New(m.httpClient, opts)
		if err != nil {
			return nil, &scraperStartError{
				errorType:   errorTypeFetcherCreationError,
				fetcherType: string(promqlfetcher.Type),
				err:         fmt.Errorf("creating promql fetcher: %w", err),
			}
		}
		return f, nil
	default:
		return nil, &scraperStartError{
			errorType:   errorTypeUnknownFetcherType,
			fetcherType: fetcherTypeUnknown,
			err:         fmt.Errorf("unknown fetcher options type %T", rawOpts),
		}
	}
}

func (m *Manager) newExporter(rawOpts any, fetcherType string) (scraper.Exporter, *scraperStartError) {
	switch opts := rawOpts.(type) {
	case *externalexporter.Options:
		e, err := externalexporter.New(m.xasClient, opts)
		if err != nil {
			return nil, &scraperStartError{
				errorType:   errorTypeExporterCreationError,
				fetcherType: fetcherType,
				err:         fmt.Errorf("creating external exporter: %w", err),
			}
		}
		return e, nil
	case *podexporter.Options:
		e, err := podexporter.New(m.xasClient, opts)
		if err != nil {
			return nil, &scraperStartError{
				errorType:   errorTypeExporterCreationError,
				fetcherType: fetcherType,
				err:         fmt.Errorf("creating pod exporter: %w", err),
			}
		}
		return e, nil
	default:
		return nil, &scraperStartError{
			errorType:   errorTypeUnknownExporterType,
			fetcherType: fetcherType,
			err:         fmt.Errorf("unknown exporter options type %T", rawOpts),
		}
	}
}
