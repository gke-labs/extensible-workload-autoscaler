package manager

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	errorTypeInvalidMetricSpec     = "invalid_metric_spec"
	errorTypeFetcherCreationError  = "fetcher_creation_error"
	errorTypeExporterCreationError = "exporter_creation_error"
	errorTypeUnknownFetcherType    = "unknown_fetcher_type"
	errorTypeUnknownExporterType   = "unknown_exporter_type"
	errorTypeScraperCreationError  = "scraper_creation_error"
	fetcherTypeUnknown             = "unknown"
)

var (
	reconcilesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "xas_cluster_metrics_provider_manager_reconciles_total",
			Help: "Total number of manager reconciliation runs by status.",
		},
		[]string{"status"},
	)

	activeScrapers = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "xas_cluster_metrics_provider_manager_active_scrapers",
			Help: "Current number of active metric scrapers by fetcher type.",
		},
		[]string{"fetcher_type"},
	)

	reconcileDurationSeconds = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "xas_cluster_metrics_provider_manager_reconcile_duration_seconds",
			Help:    "Duration of manager reconciliation runs in seconds.",
			Buckets: prometheus.DefBuckets,
		},
	)

	misconfiguredScraperErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "xas_cluster_metrics_provider_manager_misconfigured_scraper_errors_total",
			Help: "Total number of scraper configuration or creation errors.",
		},
		[]string{"error_type", "fetcher_type"},
	)
)
