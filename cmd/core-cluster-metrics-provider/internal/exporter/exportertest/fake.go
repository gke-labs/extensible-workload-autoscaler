// Package exportertest provides test doubles for metric exporters and the
// xAS Server ingest client.
package exportertest

import (
	"context"
	"sync"

	"google.golang.org/grpc"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/model"
)

// FakeExporter is a thread-safe fake exporter for unit tests.
type FakeExporter struct {
	mu       sync.Mutex
	received []model.MetricPoints
	exportFn func(ctx context.Context, points model.MetricPoints) error
}

func NewFakeExporter(fn func(ctx context.Context, points model.MetricPoints) error) *FakeExporter {
	return &FakeExporter{exportFn: fn}
}

func (e *FakeExporter) Export(ctx context.Context, points model.MetricPoints) error {
	e.mu.Lock()
	e.received = append(e.received, points)
	fn := e.exportFn
	e.mu.Unlock()
	if fn != nil {
		return fn(ctx, points)
	}
	return nil
}

func (e *FakeExporter) Received() []model.MetricPoints {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]model.MetricPoints, len(e.received))
	copy(out, e.received)
	return out
}

// FakeIngestClient is a thread-safe fake exporter.IngestClient for unit tests.
type FakeIngestClient struct {
	mu       sync.Mutex
	requests []*pb.IngestMetricsRequest
	err      error
}

func NewFakeIngestClient(err error) *FakeIngestClient {
	return &FakeIngestClient{err: err}
}

func (c *FakeIngestClient) IngestMetrics(_ context.Context, in *pb.IngestMetricsRequest, _ ...grpc.CallOption) (*pb.IngestMetricsResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = append(c.requests, in)
	if c.err != nil {
		return nil, c.err
	}
	return pb.IngestMetricsResponse_builder{Success: new(true)}.Build(), nil
}

func (c *FakeIngestClient) Requests() []*pb.IngestMetricsRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*pb.IngestMetricsRequest, len(c.requests))
	copy(out, c.requests)
	return out
}
