// Package scraper runs periodic fetch-and-export loops for individual metrics.
package scraper

import (
	"context"
	"fmt"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/fetcher"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
)

const (
	statusSuccess = "success"
	statusError   = "error"
)

// Options configures a Scraper's cadence and timeout. All fields are exported
// so ScrapingOptions.Key() hashes them deterministically.
type Options struct {
	Period  time.Duration
	Timeout time.Duration
}

// Fetcher retrieves raw metric points from an upstream backend.
type Fetcher interface {
	Type() fetcher.Type
	FetchMetric(ctx context.Context) (model.MetricPoints, error)
}

// Exporter delivers fetched metric points to the xAS Server.
type Exporter interface {
	Export(ctx context.Context, points model.MetricPoints) error
}

// Scraper periodically fetches points from a Fetcher and sends them to an
// Exporter.
type Scraper struct {
	options  *Options
	fetcher  Fetcher
	exporter Exporter
}

// New creates a Scraper after validating its options and collaborators.
func New(opts *Options, f Fetcher, e Exporter) (*Scraper, error) {
	if opts == nil {
		return nil, fmt.Errorf("scraper options are required")
	}
	if opts.Period <= 0 {
		return nil, fmt.Errorf("scraper period must be positive (got %s)", opts.Period)
	}
	if opts.Timeout <= 0 {
		return nil, fmt.Errorf("scraper timeout must be positive (got %s)", opts.Timeout)
	}
	if opts.Timeout > opts.Period {
		return nil, fmt.Errorf("scraper timeout (%s) must not exceed period (%s)", opts.Timeout, opts.Period)
	}
	if f == nil {
		return nil, fmt.Errorf("fetcher is required")
	}
	if e == nil {
		return nil, fmt.Errorf("exporter is required")
	}
	return &Scraper{
		options:  opts,
		fetcher:  f,
		exporter: e,
	}, nil
}

// Run immediately scrapes once and then scrapes on every Period tick until ctx
// is cancelled.
func (s *Scraper) Run(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	fetcherType := string(s.fetcher.Type())

	ticker := time.NewTicker(s.options.Period)
	defer ticker.Stop()

	lastScrape := time.Now()
	s.scrape(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			interScrapeIntervalSeconds.WithLabelValues(fetcherType).Observe(now.Sub(lastScrape).Seconds())
			lastScrape = now
			s.scrape(ctx)
		}
	}
}

func (s *Scraper) scrape(ctx context.Context) {
	start := time.Now()
	status := statusSuccess
	recordMetrics := true
	fetcherType := string(s.fetcher.Type())

	defer func() {
		if recordMetrics {
			scrapesTotal.WithLabelValues(status, fetcherType).Inc()
			scrapeDurationSeconds.WithLabelValues(fetcherType).Observe(time.Since(start).Seconds())
		}
	}()

	scrapeCtx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()

	points, err := s.fetcher.FetchMetric(scrapeCtx)
	if err != nil {
		if ctx.Err() != nil {
			recordMetrics = false
			return
		}
		status = statusError
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
			ErrorContext(ctx, "Error fetching metrics", log.ErrAttr(err))
		return
	}

	if len(points) > 0 {
		parsedSamplesTotal.WithLabelValues(fetcherType).Add(float64(len(points)))
	}

	if err := s.exporter.Export(scrapeCtx, points); err != nil {
		if ctx.Err() != nil {
			recordMetrics = false
			return
		}
		status = statusError
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.MetricKey, log.OwnerKey)).
			ErrorContext(ctx, "Error exporting metrics", log.ErrAttr(err))
	}
}
