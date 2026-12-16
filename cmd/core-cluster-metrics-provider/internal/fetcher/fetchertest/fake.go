// Package fetchertest provides test doubles for metric fetchers.
package fetchertest

import (
	"context"
	"sync"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/fetcher"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/model"
)

// FakeFetcher is a thread-safe fake fetcher for unit tests.
type FakeFetcher struct {
	FetcherType fetcher.Type

	mu      sync.Mutex
	calls   int
	fetchFn func(ctx context.Context) (model.MetricPoints, error)
}

func NewFakeFetcher(t fetcher.Type, fn func(ctx context.Context) (model.MetricPoints, error)) *FakeFetcher {
	return &FakeFetcher{
		FetcherType: t,
		fetchFn:     fn,
	}
}

func (f *FakeFetcher) Type() fetcher.Type {
	return f.FetcherType
}

func (f *FakeFetcher) FetchMetric(ctx context.Context) (model.MetricPoints, error) {
	f.mu.Lock()
	f.calls++
	fn := f.fetchFn
	f.mu.Unlock()
	if fn == nil {
		return nil, nil
	}
	return fn(ctx)
}

func (f *FakeFetcher) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}
