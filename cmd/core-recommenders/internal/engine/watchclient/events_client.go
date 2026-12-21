package watchclient

import (
	"context"
	"log/slog"
	"math"
	"time"

	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/util/wait"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/watch"
)

var defaultReconnectBackoff = wait.Backoff{
	Duration: 100 * time.Millisecond,
	Factor:   2.0,
	Jitter:   0.1,
	Cap:      10 * time.Second,
	Steps:    math.MaxInt,
}

// EventWatchMessage wraps a WatchEvents stream message or marks a stream
// disconnect so the consumer stages the next initial snapshot before replacing
// its active cache.
type EventWatchMessage struct {
	Reset bool
	Msg   *pb.WatchEventsResponse
}

// EventsClient implements a client watching pod lifecycle events for a cluster.
// Not thread-safe.
type EventsClient struct {
	connection *watch.Connection[pb.WatchEventsResponse]
	backoff    wait.Backoff
}

// NewEventsClient creates a new client using a given xAS Server connection.
func NewEventsClient(c *grpc.ClientConn, clusterName string) *EventsClient {
	return &EventsClient{
		connection: watch.NewConnection(c, clusterName, openEventsStream),
		backoff:    defaultReconnectBackoff,
	}
}

// Run listens for pod lifecycle event updates and sends them to ch,
// reconnecting with exponential backoff on stream errors until ctx is cancelled.
func (c *EventsClient) Run(ctx context.Context, ch chan<- EventWatchMessage) {
	slog.Info("PodEvents watch client started")
	defer slog.Info("PodEvents watch client stopped")

	baseBackoff := c.backoff
	if baseBackoff.Duration <= 0 {
		baseBackoff = defaultReconnectBackoff
	}
	curBackoff := baseBackoff
	receivedSinceReset := false

	for {
		resp, err := c.connection.Recv(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Error("Error receiving pod event from xAS Server stream", "error", err)
			if receivedSinceReset {
				receivedSinceReset = false
				select {
				case ch <- EventWatchMessage{Reset: true}:
				case <-ctx.Done():
					return
				}
			}
			timer := time.NewTimer(curBackoff.Step())
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return
			}
			continue
		}
		curBackoff = baseBackoff
		receivedSinceReset = true
		select {
		case ch <- EventWatchMessage{Msg: resp}:
		case <-ctx.Done():
			return
		}
	}
}

func openEventsStream(ctx context.Context, grpcClient *grpc.ClientConn, clusterName string) (pb.XASServer_WatchEventsClient, error) {
	serverClient := pb.NewXASServerClient(grpcClient)
	req := pb.WatchEventsRequest_builder{
		ClusterName: new(clusterName),
	}.Build()
	return serverClient.WatchEvents(ctx, req)
}
