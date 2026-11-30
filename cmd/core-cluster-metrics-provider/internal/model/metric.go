// Package model defines the internal metric data structures shared between
// fetchers, scrapers, and exporters.
package model

import "time"

// MetricPoints is a slice of MetricPoint values produced by a fetcher.
type MetricPoints []*MetricPoint

// MetricPoint represents a single fetched metric sample.
type MetricPoint struct {
	Timestamp time.Time
	Value     float64
	// PodName is empty for external (global) metrics and non-empty for
	// per-pod metrics.
	PodName string
}

// IsPodValue reports whether this point is associated with a specific pod.
func (p *MetricPoint) IsPodValue() bool {
	return p.PodName != ""
}
