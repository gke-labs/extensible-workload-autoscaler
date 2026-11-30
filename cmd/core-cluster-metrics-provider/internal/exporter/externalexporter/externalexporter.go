// Package externalexporter exports global (non-pod) metric points to the xAS
// Server.
package externalexporter

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// ExporterType identifies this exporter in ScrapingOptions hashing.
const ExporterType = "External"

// Options configures an External Exporter. All fields are exported so
// ScrapingOptions.Key() hashes them deterministically.
type Options struct {
	Type       string
	Policy     policy.ID
	MetricName string
	Owner      string
}

// Exporter sends global (policy-wide) metric points to the xAS Server.
type Exporter struct {
	client  exporter.IngestClient
	options *Options
	clock   clock.Clock
}

// New creates a new External Exporter using the real system clock.
func New(client exporter.IngestClient, opts *Options) (*Exporter, error) {
	return NewWithClock(client, opts, clock.RealClock{})
}

// NewWithClock creates a new External Exporter with a custom clock for testing.
func NewWithClock(client exporter.IngestClient, opts *Options, c clock.Clock) (*Exporter, error) {
	if client == nil {
		return nil, fmt.Errorf("ingest client is required")
	}
	if opts == nil {
		return nil, fmt.Errorf("external exporter options are required")
	}
	if opts.Policy.Cluster == "" || opts.Policy.Namespace == "" || opts.Policy.Name == "" || opts.MetricName == "" {
		return nil, fmt.Errorf("policy cluster/namespace/name and metricName are required")
	}
	if c == nil {
		c = clock.RealClock{}
	}
	return &Exporter{
		client:  client,
		options: opts,
		clock:   c,
	}, nil
}

// Export validates that no point is associated with a pod and pushes the
// samples to xAS Server as a policy-wide (empty PodName) batch.
func (e *Exporter) Export(ctx context.Context, points model.MetricPoints) error {
	if len(points) == 0 {
		return nil
	}

	samples := make([]*pb.MetricSample, 0, len(points))
	for _, p := range points {
		if p == nil {
			continue
		}
		if p.IsPodValue() {
			return fmt.Errorf("external metrics must not be associated with a pod (got %q)", p.PodName)
		}
		sample := pb.MetricSample_builder{
			Name:  new(e.options.MetricName),
			Gauge: new(p.Value),
		}.Build()
		if e.options.Owner != "" {
			sample.SetOwner(e.options.Owner)
		}
		if !p.Timestamp.IsZero() {
			sample.SetTimestamp(timestamppb.New(p.Timestamp))
		}
		samples = append(samples, sample)
	}
	if len(samples) == 0 {
		return nil
	}

	req := pb.IngestMetricsRequest_builder{
		ClusterName: new(e.options.Policy.Cluster),
		Timestamp:   timestamppb.New(e.clock.Now()),
		PolicyMetrics: []*pb.PolicyMetricBatch{
			pb.PolicyMetricBatch_builder{
				Namespace: new(e.options.Policy.Namespace),
				Name:      new(e.options.Policy.Name),
				Batches: []*pb.MetricBatch{
					pb.MetricBatch_builder{
						Samples: samples,
					}.Build(),
				},
			}.Build(),
		},
	}.Build()

	if _, err := e.client.IngestMetrics(ctx, req); err != nil {
		return fmt.Errorf("ingesting external metric %q: %w", e.options.MetricName, err)
	}
	return nil
}
