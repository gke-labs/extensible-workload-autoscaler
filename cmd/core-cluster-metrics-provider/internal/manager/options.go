package manager

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/scraper"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// Config is the configuration the manager reads on each use, so that it picks
// up reloads.
type Config interface {
	// PolicySyncInterval is the interval between periodic policy syncs from
	// the xAS Server.
	PolicySyncInterval() time.Duration
	// ReconciliationDelay is the debounce delay before reconciling after
	// MetricProviderClass updates.
	ReconciliationDelay() time.Duration
}

// Options configures the Manager's defaults and reconciliation cadence.
type Options struct {
	ClusterName         string
	ScraperOptions      *scraper.Options
	ReconciliationDelay time.Duration
	PolicySyncInterval  time.Duration
	Config              Config
}

// scrapingOptionsKey uniquely identifies a desired scraper configuration via
// its canonical JSON encoding, avoiding hash collisions.
type scrapingOptionsKey string

// scrapingOptions holds the complete, normalized configuration for a single
// metric scraper. All fields (and nested Fetcher/Exporter options) are exported
// so key() captures every change via json.Marshal.
type scrapingOptions struct {
	Policy   policy.ID
	Metric   string
	Owner    string
	Scraper  *scraper.Options
	Fetcher  any
	Exporter any
}

// key returns the canonical JSON representation of so as a map key.
func (so *scrapingOptions) key() scrapingOptionsKey {
	data, err := json.Marshal(so)
	if err != nil {
		panic(fmt.Sprintf("failed to marshal scrapingOptions: %v", err))
	}
	return scrapingOptionsKey(data)
}
