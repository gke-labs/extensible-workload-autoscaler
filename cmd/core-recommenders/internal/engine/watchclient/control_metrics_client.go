package watchclient

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/watch"
)

// ControlMetricsClient implements a client watching ControlMetrics updates.
// Not thread-safe.
type ControlMetricsClient struct {
	connection *watch.Connection[pb.ControlMetricsEvent]
}

// NewControlMetricsClient creates a new client using a given UAS connection.
func NewControlMetricsClient(c *grpc.ClientConn, clusterName string) *ControlMetricsClient {
	return &ControlMetricsClient{
		connection: watch.NewConnection(c, clusterName, openControlMetricsStream),
	}
}

// Run starts this client that listens for control metrics updates and pushes
// them to a channel. It reconnects on failure.
func (c *ControlMetricsClient) Run(ctx context.Context, ch chan *pb.ControlMetricsEvent) {
	slog.InfoContext(ctx, "ControlMetrics watch client started")
	defer slog.InfoContext(ctx, "ControlMetrics watch client stopped")
	defer c.connection.Close()

	for {
		resp, err := c.connection.Recv(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey)).
				ErrorContext(ctx, "Error receiving event from xAS Server stream", log.ErrAttr(err))
			continue
		}
		ch <- resp
	}
}

// openStream uses a gRPC connection to create a server-streaming connection
// used to receive control metrics for the given cluster.
func openControlMetricsStream(ctx context.Context, grpcClient *grpc.ClientConn, clusterName string) (pb.XASServer_WatchControlMetricsClient, error) {
	serverClient := pb.NewXASServerClient(grpcClient)
	req := pb.WatchControlMetricsRequest_builder{
		ClusterName: new(clusterName),
	}.Build()
	return serverClient.WatchControlMetrics(ctx, req)
}
