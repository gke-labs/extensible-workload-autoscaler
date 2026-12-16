package scraper

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	scrapesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "xas_cluster_metrics_provider_scraper_scrapes_total",
			Help: "Total number of metric scrapes executed by status and fetcher type.",
		},
		[]string{"status", "fetcher_type"},
	)

	scrapeDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "xas_cluster_metrics_provider_scraper_scrape_duration_seconds",
			Help:    "Duration of a single metric scrape (fetch + export) in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"fetcher_type"},
	)

	parsedSamplesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "xas_cluster_metrics_provider_scraper_parsed_samples_total",
			Help: "Total number of metric samples parsed by scrapers.",
		},
		[]string{"fetcher_type"},
	)

	interScrapeIntervalSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "xas_cluster_metrics_provider_scraper_inter_scrape_interval_seconds",
			Help:    "Time elapsed between consecutive scrapes in seconds.",
			Buckets: []float64{1, 5, 10, 14, 14.9, 15.1, 16, 20, 30, 45, 60, 120},
		},
		[]string{"fetcher_type"},
	)
)
