// Package promqlfetcher implements a metric fetcher that executes instant
// PromQL queries against a Prometheus-compatible HTTP API.
package promqlfetcher

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/prometheus/client_golang/api"
	prometheusv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	prommodel "github.com/prometheus/common/model"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/fetcher"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
)

const (
	// Type is the fetcher type label reported in self-observability metrics.
	Type fetcher.Type = "promql"

	// Default label names expected in PromQL vector results for pod metrics.
	DefaultPodNameLabel     = "pod"
	DefaultNamespaceLabel   = "namespace"
	DefaultClusterNameLabel = "cluster"
)

// Labels defines the Prometheus label names used to filter and identify pod
// samples returned by a PromQL query.
type Labels struct {
	PodName     string
	Namespace   string
	ClusterName string
}

// PodOptions configures pod-level sample extraction and scope label matching.
type PodOptions struct {
	Namespace string
	Labels    Labels
}

// Options configures a PromQL Fetcher. All fields are exported so
// ScrapingOptions.Key() hashes them deterministically.
type Options struct {
	ClusterName string
	Query       string
	// Pod is non-nil for per-pod metrics ("Pods") and nil for global metrics
	// ("External").
	Pod *PodOptions
	// Backend is the base URL of the Prometheus HTTP API (without /api/v1/query).
	Backend string
}

// Fetcher executes instant PromQL queries and converts responses into
// model.MetricPoints.
type Fetcher struct {
	options *Options
	api     prometheusv1.API
	clock   clock.Clock
}

// New creates a new PromQL Fetcher using the provided HTTP client and options.
func New(httpClient *http.Client, opts *Options) (*Fetcher, error) {
	return NewWithClock(httpClient, opts, clock.RealClock{})
}

// NewWithClock creates a new PromQL Fetcher with a custom clock for testing.
func NewWithClock(httpClient *http.Client, opts *Options, c clock.Clock) (*Fetcher, error) {
	if httpClient == nil {
		return nil, fmt.Errorf("HTTP client is required")
	}
	if err := validateOptions(opts); err != nil {
		return nil, err
	}
	client, err := api.NewClient(api.Config{
		Address: opts.Backend,
		Client:  httpClient,
	})
	if err != nil {
		return nil, fmt.Errorf("creating prometheus API client: %w", err)
	}
	if c == nil {
		c = clock.RealClock{}
	}
	return &Fetcher{
		options: opts,
		api:     prometheusv1.NewAPI(client),
		clock:   c,
	}, nil
}

// Type returns the fetcher type identifier.
func (f *Fetcher) Type() fetcher.Type {
	return Type
}

// FetchMetric executes the configured instant PromQL query and maps the result
// to model.MetricPoints.
func (f *Fetcher) FetchMetric(ctx context.Context) (model.MetricPoints, error) {
	val, warnings, err := f.api.Query(ctx, f.options.Query, f.clock.Now())
	if err != nil {
		return nil, fmt.Errorf("executing promql query: %w", sanitizeQueryError(err))
	}
	if len(warnings) > 0 {
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
			WarnContext(ctx, "Prometheus query returned warnings", "warnings", warnings)
	}
	return f.toMetricPoints(ctx, val)
}

func sanitizeQueryError(err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return err
	}
	parsed, _ := url.Parse(urlErr.URL)
	return &url.Error{
		Op:  urlErr.Op,
		URL: sanitizeURLForLog(parsed),
		Err: urlErr.Err,
	}
}

func (f *Fetcher) toMetricPoints(ctx context.Context, val prommodel.Value) (model.MetricPoints, error) {
	if f.options.Pod == nil {
		return f.toExternalPoints(val)
	}
	return f.toPodPoints(ctx, val)
}

func (f *Fetcher) toExternalPoints(val prommodel.Value) (model.MetricPoints, error) {
	switch v := val.(type) {
	case *prommodel.Scalar:
		if v == nil {
			return nil, fmt.Errorf("promql query returned nil scalar value")
		}
		fv := float64(v.Value)
		if !isFinite(fv) {
			return nil, fmt.Errorf("promql query returned non-finite scalar value: %v", fv)
		}
		return model.MetricPoints{{
			Timestamp: v.Timestamp.Time(),
			Value:     fv,
		}}, nil
	case prommodel.Vector:
		if len(v) == 0 {
			return nil, fmt.Errorf("external metrics must have scalar values, or a vector with one element (found an empty vector)")
		}
		if len(v) > 1 {
			return nil, fmt.Errorf("external metrics must have scalar values, or a vector with one element (found a vector with %d elements)", len(v))
		}
		if v[0] == nil {
			return nil, fmt.Errorf("promql query returned nil vector sample")
		}
		if v[0].Histogram != nil {
			return nil, fmt.Errorf("promql query returned native histogram sample; extract a scalar value in PromQL")
		}
		fv := float64(v[0].Value)
		if !isFinite(fv) {
			return nil, fmt.Errorf("promql query returned non-finite vector value: %v", fv)
		}
		return model.MetricPoints{{
			Timestamp: v[0].Timestamp.Time(),
			Value:     fv,
		}}, nil
	default:
		return nil, fmt.Errorf("unsupported prometheus value type: %T", val)
	}
}

func (f *Fetcher) toPodPoints(ctx context.Context, val prommodel.Value) (model.MetricPoints, error) {
	switch v := val.(type) {
	case *prommodel.Scalar:
		return nil, fmt.Errorf("unexpected scalar: pod metrics must be Prometheus vectors")
	case prommodel.Vector:
		if len(v) == 0 {
			return nil, nil
		}
		points := make(model.MetricPoints, 0, len(v))
		seenPods := make(map[string]bool, len(v))
		duplicatePods := make(map[string]bool)
		podLabel := prommodel.LabelName(f.options.Pod.Labels.PodName)

		for _, sample := range v {
			if sample == nil {
				continue
			}
			if !f.areLabelsMatching(ctx, sample.Metric) {
				continue
			}
			podName := string(sample.Metric[podLabel])
			if podName == "" {
				log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
					WarnContext(ctx, "Missing pod name label", "label", f.options.Pod.Labels.PodName)
				continue
			}
			podAttr := log.PodAttr(log.KRef(f.options.Pod.Namespace, podName))
			if seenPods[podName] {
				duplicatePods[podName] = true
				log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
					WarnContext(ctx, "Multiple metric points for the same pod: discarded", podAttr)
				continue
			}
			seenPods[podName] = true
			if sample.Histogram != nil {
				log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
					WarnContext(ctx, "Discarding promql native histogram sample", podAttr)
				continue
			}
			fv := float64(sample.Value)
			if !isFinite(fv) {
				log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
					WarnContext(ctx, "Discarding promql metric with non-finite value", podAttr, "value", fv)
				continue
			}
			points = append(points, &model.MetricPoint{
				Timestamp: sample.Timestamp.Time(),
				Value:     fv,
				PodName:   podName,
			})
		}

		if len(duplicatePods) > 0 {
			points = slices.DeleteFunc(points, func(p *model.MetricPoint) bool {
				return duplicatePods[p.PodName]
			})
		}
		return points, nil
	default:
		return nil, fmt.Errorf("unsupported prometheus value type: %T", val)
	}
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

// areLabelsMatching checks optional scope labels (namespace and cluster) if
// present on the sample, dropping mismatched samples. Samples that omit these
// labels are accepted.
func (f *Fetcher) areLabelsMatching(ctx context.Context, metric prommodel.Metric) bool {
	if nsLabel := f.options.Pod.Labels.Namespace; nsLabel != "" {
		if val, ok := metric[prommodel.LabelName(nsLabel)]; ok && string(val) != f.options.Pod.Namespace {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey, "label")).
				WarnContext(ctx, "Discarding promql metric due to label mismatch",
					"label", nsLabel, "got", string(val), "want", f.options.Pod.Namespace)
			return false
		}
	}
	if clLabel := f.options.Pod.Labels.ClusterName; clLabel != "" && f.options.ClusterName != "" {
		if val, ok := metric[prommodel.LabelName(clLabel)]; ok && string(val) != f.options.ClusterName {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey, "label")).
				WarnContext(ctx, "Discarding promql metric due to label mismatch",
					"label", clLabel, "got", string(val), "want", f.options.ClusterName)
			return false
		}
	}
	return true
}

func validateOptions(opts *Options) error {
	if opts == nil {
		return fmt.Errorf("promql fetcher options are required")
	}
	if opts.Query == "" {
		return fmt.Errorf("promql query is required")
	}
	if err := ValidateBackendURL(opts.Backend); err != nil {
		return err
	}
	if opts.Pod != nil {
		if opts.Pod.Namespace == "" {
			return fmt.Errorf("pod namespace is required for pod metrics")
		}
		if opts.Pod.Labels.PodName == "" {
			return fmt.Errorf("pod name label is required for pod metrics")
		}
	}
	return nil
}

// ValidateBackendURL validates that rawURL is a clean http or https base URL
// with a non-empty hostname and no embedded credentials, query, fragment, or
// opaque path. Error messages redact any sensitive URL components.
func ValidateBackendURL(rawURL string) error {
	if rawURL == "" {
		return fmt.Errorf("promql backend URL is required")
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" {
		return fmt.Errorf("invalid promql backend URL %q: must be an http or https base URL with a host and no credentials, query, or fragment", sanitizeURLForLog(u))
	}
	return nil
}

func sanitizeURLForLog(u *url.URL) string {
	if u == nil {
		return "<unparseable>"
	}
	sanitized := *u
	if sanitized.User != nil {
		sanitized.User = url.User("REDACTED")
	}
	sanitized.Opaque = ""
	sanitized.RawQuery = ""
	sanitized.ForceQuery = false
	sanitized.Fragment = ""
	sanitized.RawFragment = ""
	return sanitized.Redacted()
}
