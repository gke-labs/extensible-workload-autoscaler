package manager

import (
	"fmt"
	"maps"
	"slices"
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter/externalexporter"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter/podexporter"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/fetcher/promqlfetcher"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/scraper"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

const (
	providerTypePromQL = "PromQL"

	defaultScrapeInterval = 15 * time.Second
	defaultScrapeTimeout  = 15 * time.Second
	minScrapeInterval     = 1 * time.Second

	// Class-only configuration keys in MetricProviderClass.spec.config.
	paramURL            = "url"
	paramScrapeInterval = "scrapeInterval"
	paramScrapeTimeout  = "scrapeTimeout"

	// Class-default + per-metric override configuration keys.
	paramPodLabel       = "podLabel"
	paramNamespaceLabel = "namespaceLabel"
	paramClusterLabel   = "clusterLabel"

	// Per-metric only configuration keys in ScalingPolicy metric params.
	paramQuery = "query"
	paramType  = "type"

	metricTypeExternal = "External"
	metricTypePods     = "Pods"

	scopeGlobal = "Global"
	scopePod    = "Pod"

	opUtilization = "Utilization"
)

var (
	classOnlyParams     = []string{paramURL, paramScrapeInterval, paramScrapeTimeout}
	allowedClassConfigs = []string{paramURL, paramScrapeInterval, paramScrapeTimeout, paramPodLabel, paramNamespaceLabel, paramClusterLabel}
	allowedMetricParams = []string{paramQuery, paramType, paramPodLabel, paramNamespaceLabel, paramClusterLabel}
)

type metricSpecError struct {
	fetcherType string
	err         error
}

func (e *metricSpecError) Error() string {
	return e.err.Error()
}

func (e *metricSpecError) Unwrap() error {
	return e.err
}

func promqlSpecError(format string, args ...any) error {
	return &metricSpecError{
		fetcherType: string(promqlfetcher.Type),
		err:         fmt.Errorf(format, args...),
	}
}

// buildScrapingOptions builds the normalized scrapingOptions for a single
// MetricDefinition and its MetricProviderClass. It returns (nil, nil) when the
// MetricProviderClass type is not handled by this provider.
func buildScrapingOptions(
	opts *Options,
	policyID policy.ID,
	m *pb.MetricDefinition,
	class *xasv1.MetricProviderClass,
) (*scrapingOptions, error) {
	if class == nil || class.Spec.Type != providerTypePromQL {
		return nil, nil
	}

	return buildPromQLScrapingOptions(opts, policyID, m, class)
}

func buildPromQLScrapingOptions(
	opts *Options,
	policyID policy.ID,
	m *pb.MetricDefinition,
	class *xasv1.MetricProviderClass,
) (*scrapingOptions, error) {
	if policyID.Namespace == "" || policyID.Name == "" {
		return nil, promqlSpecError("policy namespace and name are required (got %q)", policyID)
	}
	if m.GetName() == "" {
		return nil, promqlSpecError("metric name is required")
	}

	params := m.GetParams()
	classCfg := class.Spec.Config

	if err := validatePromQLKeys(class.Name, m.GetName(), classCfg, params); err != nil {
		return nil, err
	}

	backendURL := classCfg[paramURL]
	if backendURL == "" {
		return nil, promqlSpecError("missing required %q in MetricProviderClass %q config", paramURL, class.Name)
	}
	if err := promqlfetcher.ValidateBackendURL(backendURL); err != nil {
		return nil, promqlSpecError("MetricProviderClass %q config %q: %w", class.Name, paramURL, err)
	}

	scraperOpts, err := resolveScraperOptions(opts.ScraperOptions, classCfg, class.Name)
	if err != nil {
		return nil, err
	}

	query := params[paramQuery]
	if query == "" {
		return nil, promqlSpecError("missing required %q parameter for metric %q", paramQuery, m.GetName())
	}

	metricType, err := resolvePromQLMetricType(m)
	if err != nil {
		return nil, err
	}

	if err := validatePromQLMetricIntent(m, metricType); err != nil {
		return nil, err
	}

	if metricType == metricTypeExternal {
		for _, labelKey := range []string{paramPodLabel, paramNamespaceLabel, paramClusterLabel} {
			if _, exists := params[labelKey]; exists {
				return nil, promqlSpecError("parameter %q cannot be set when type is %q", labelKey, metricTypeExternal)
			}
		}
	} else {
		if err := validatePodLabelParam(params, classCfg); err != nil {
			return nil, err
		}
	}

	fetcherOpts := buildPromQLFetcherOptions(policyID.Cluster, policyID.Namespace, backendURL, query, metricType, params, classCfg)
	exporterOpts := buildExporterOptions(policyID, m, metricType)

	return &scrapingOptions{
		Policy:   policyID,
		Metric:   m.GetName(),
		Owner:    m.GetOwner(),
		Scraper:  scraperOpts,
		Fetcher:  fetcherOpts,
		Exporter: exporterOpts,
	}, nil
}

func validatePromQLMetricIntent(m *pb.MetricDefinition, metricType string) error {
	if m.HasDistribution() {
		return promqlSpecError("promql provider does not support distribution intent for metric %q (compute percentiles in PromQL and use gauge)", m.GetName())
	}
	if m.HasRate() {
		return promqlSpecError("promql provider does not support rate intent for metric %q (compute rate in PromQL and use gauge)", m.GetName())
	}
	if m.GetDeprecatedDecayingDistribution().HasRate() {
		return promqlSpecError("promql provider does not support decaying distribution rate for metric %q (compute rate in PromQL instead)", m.GetName())
	}
	if len(m.GetLabel().GetFilter()) > 0 || len(m.GetLabel().GetDrop()) > 0 {
		return promqlSpecError("promql provider does not support metric label filtering for metric %q (filter labels within the PromQL query instead)", m.GetName())
	}
	for _, step := range m.GetAggregation().GetSeries() {
		if step.GetOp() == opUtilization {
			return promqlSpecError("promql provider does not support %s series aggregation for metric %q (compute utilization in PromQL instead)", opUtilization, m.GetName())
		}
		if lbl := step.GetLabel(); lbl != "" {
			if lbl != label.Pod {
				return promqlSpecError("promql provider does not emit label %q for metric %q (aggregate labels within the PromQL query instead)", lbl, m.GetName())
			}
			if metricType != metricTypePods {
				return promqlSpecError("series aggregation on %q requires metric type %q (got %q) for metric %q", label.Pod, metricTypePods, metricType, m.GetName())
			}
		}
	}
	return nil
}

func validatePodLabelParam(params, classCfg map[string]string) error {
	if v, ok := params[paramPodLabel]; ok {
		if v == "" {
			return promqlSpecError("parameter %q must not be empty when type is %q", paramPodLabel, metricTypePods)
		}
		return nil
	}
	if v, ok := classCfg[paramPodLabel]; ok && v == "" {
		return promqlSpecError("config %q must not be empty when type is %q", paramPodLabel, metricTypePods)
	}
	return nil
}

func validatePromQLKeys(className, metricName string, classCfg, params map[string]string) error {
	for _, key := range slices.Sorted(maps.Keys(classCfg)) {
		if !slices.Contains(allowedClassConfigs, key) {
			return promqlSpecError("unknown config key %q in MetricProviderClass %q", key, className)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(params)) {
		if slices.Contains(classOnlyParams, key) {
			return promqlSpecError("parameter %q can only be set in MetricProviderClass %q, not per-metric params", key, className)
		}
		if !slices.Contains(allowedMetricParams, key) {
			return promqlSpecError("unknown parameter %q for PromQL metric %q", key, metricName)
		}
	}
	return nil
}

func resolveScraperOptions(defaults *scraper.Options, classCfg map[string]string, className string) (*scraper.Options, error) {
	period := defaultScrapeInterval
	timeout := defaultScrapeTimeout
	if defaults != nil {
		period = defaults.Period
		timeout = defaults.Timeout
	}

	if raw := classCfg[paramScrapeInterval]; raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return nil, promqlSpecError("invalid %q %q in MetricProviderClass %q config: must be a positive duration", paramScrapeInterval, raw, className)
		}
		if d < minScrapeInterval {
			return nil, promqlSpecError("invalid %q %q in MetricProviderClass %q config: must be at least %s", paramScrapeInterval, raw, className, minScrapeInterval)
		}
		period = d
	}
	if raw := classCfg[paramScrapeTimeout]; raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return nil, promqlSpecError("invalid %q %q in MetricProviderClass %q config: must be a positive duration", paramScrapeTimeout, raw, className)
		}
		timeout = d
	} else {
		// When scrapeTimeout is omitted, clamp the default timeout to period so
		// classes configuring a shorter scrapeInterval (e.g. "5s") work cleanly.
		timeout = min(timeout, period)
	}
	if timeout > period {
		return nil, promqlSpecError("scrapeTimeout (%s) must not exceed scrapeInterval (%s) in MetricProviderClass %q", timeout, period, className)
	}

	return &scraper.Options{
		Period:  period,
		Timeout: timeout,
	}, nil
}

func resolvePromQLMetricType(m *pb.MetricDefinition) (string, error) {
	scope := m.GetScope()
	if scope != "" && scope != scopeGlobal && scope != scopePod {
		return "", promqlSpecError("promql provider does not support metric scope %q", scope)
	}

	hasPodSeriesAgg := false
	for _, step := range m.GetAggregation().GetSeries() {
		if step.GetLabel() == label.Pod {
			hasPodSeriesAgg = true
			break
		}
	}

	metricType := m.GetParams()[paramType]
	if metricType == "" {
		if scope == scopePod || hasPodSeriesAgg {
			metricType = metricTypePods
		} else {
			metricType = metricTypeExternal
		}
	}
	if metricType != metricTypeExternal && metricType != metricTypePods {
		return "", promqlSpecError("unsupported promql metric type %q: must be %q or %q", metricType, metricTypeExternal, metricTypePods)
	}
	if scope == scopePod && metricType == metricTypeExternal {
		return "", promqlSpecError("metric type %q is incompatible with scope %q", metricTypeExternal, scopePod)
	}
	return metricType, nil
}

func buildPromQLFetcherOptions(
	clusterName, namespace, backendURL, query, metricType string,
	params, classCfg map[string]string,
) *promqlfetcher.Options {
	opts := &promqlfetcher.Options{
		ClusterName: clusterName,
		Query:       query,
		Backend:     backendURL,
	}
	if metricType == metricTypePods {
		opts.Pod = &promqlfetcher.PodOptions{
			Namespace: namespace,
			Labels: promqlfetcher.Labels{
				PodName:     resolveParamWithDefault(params, classCfg, paramPodLabel, promqlfetcher.DefaultPodNameLabel),
				Namespace:   resolveOptionalLabelParam(params, classCfg, paramNamespaceLabel, promqlfetcher.DefaultNamespaceLabel),
				ClusterName: resolveOptionalLabelParam(params, classCfg, paramClusterLabel, promqlfetcher.DefaultClusterNameLabel),
			},
		}
	}
	return opts
}

func buildExporterOptions(policyID policy.ID, m *pb.MetricDefinition, metricType string) any {
	if metricType == metricTypePods {
		return &podexporter.Options{
			Type:       podexporter.ExporterType,
			Policy:     policyID,
			MetricName: m.GetName(),
			Owner:      m.GetOwner(),
		}
	}
	return &externalexporter.Options{
		Type:       externalexporter.ExporterType,
		Policy:     policyID,
		MetricName: m.GetName(),
		Owner:      m.GetOwner(),
	}
}

func resolveParamWithDefault(params, classCfg map[string]string, key, fallback string) string {
	if v := params[key]; v != "" {
		return v
	}
	if v := classCfg[key]; v != "" {
		return v
	}
	return fallback
}

// resolveOptionalLabelParam resolves an optional label parameter where an
// explicitly configured empty string ("") disables filtering on that label,
// overriding any class default or built-in fallback.
func resolveOptionalLabelParam(params, classCfg map[string]string, key, fallback string) string {
	if v, ok := params[key]; ok {
		return v
	}
	if v, ok := classCfg[key]; ok {
		return v
	}
	return fallback
}
