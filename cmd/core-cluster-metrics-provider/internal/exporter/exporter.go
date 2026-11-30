// Package exporter defines shared types and client interfaces used by metric
// exporters to push scraped points to the xAS Server.
package exporter

import (
	"context"

	"google.golang.org/grpc"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

// IngestClient is the subset of pb.XASServerClient needed by exporters.
type IngestClient interface {
	IngestMetrics(ctx context.Context, in *pb.IngestMetricsRequest, opts ...grpc.CallOption) (*pb.IngestMetricsResponse, error)
}
