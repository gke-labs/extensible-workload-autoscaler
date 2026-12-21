package grpc_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	servergrpc "github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
)

func TestReadinessInterceptorsAndServingCtxShutdown(t *testing.T) {
	lis := bufconn.Listen(bufSizeFunctional)
	var ready atomic.Bool
	servingCtx, cancelServing := context.WithCancel(t.Context())
	defer cancelServing()

	memStore := store.NewMemoryStoreWithClock(clock.RealClock{})
	s := grpc.NewServer(
		grpc.UnaryInterceptor(servergrpc.UnaryReadinessInterceptor(&ready)),
		grpc.StreamInterceptor(servergrpc.StreamReadinessInterceptor(&ready)),
	)
	pb.RegisterXASServerServer(s, servergrpc.NewServer(memStore, clock.RealClock{}, servergrpc.WithServingContext(servingCtx)))
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(func() { s.Stop() })

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewXASServerClient(conn)

	// While not ready: reads, writes, and watches all fail with Unavailable.
	if _, err := client.ListPolicies(t.Context(), pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build()); status.Code(err) != codes.Unavailable {
		t.Errorf("ListPolicies(not ready) code = %v, want Unavailable", status.Code(err))
	}
	watchNotReady, err := client.WatchControlMetrics(t.Context(), pb.WatchControlMetricsRequest_builder{ClusterName: new("c1")}.Build())
	if err == nil {
		_, err = watchNotReady.Recv()
	}
	if status.Code(err) != codes.Unavailable {
		t.Errorf("WatchControlMetrics(not ready) code = %v, want Unavailable", status.Code(err))
	}
	evWatchNotReady, err := client.WatchEvents(t.Context(), pb.WatchEventsRequest_builder{ClusterName: new("c1")}.Build())
	if err == nil {
		_, err = evWatchNotReady.Recv()
	}
	if status.Code(err) != codes.Unavailable {
		t.Errorf("WatchEvents(not ready) code = %v, want Unavailable", status.Code(err))
	}

	// Mark ready: RPCs succeed and all watch streams open.
	ready.Store(true)
	if _, err := client.ListPolicies(t.Context(), pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build()); err != nil {
		t.Fatalf("ListPolicies(ready) error = %v", err)
	}
	cmStream, err := client.WatchControlMetrics(t.Context(), pb.WatchControlMetricsRequest_builder{ClusterName: new("c1")}.Build())
	if err != nil {
		t.Fatalf("WatchControlMetrics(ready) error = %v", err)
	}
	if _, err := cmStream.Header(); err != nil {
		t.Fatalf("cmStream.Header() error = %v", err)
	}
	recStream, err := client.WatchArbitratedRecommendations(t.Context(), pb.WatchArbitratedRecommendationsRequest_builder{ClusterName: new("c1")}.Build())
	if err != nil {
		t.Fatalf("WatchArbitratedRecommendations(ready) error = %v", err)
	}
	if _, err := recStream.Header(); err != nil {
		t.Fatalf("recStream.Header() error = %v", err)
	}
	evStream, err := client.WatchEvents(t.Context(), pb.WatchEventsRequest_builder{ClusterName: new("c1")}.Build())
	if err != nil {
		t.Fatalf("WatchEvents(ready) error = %v", err)
	}
	if _, err := evStream.Header(); err != nil {
		t.Fatalf("evStream.Header() error = %v", err)
	}
	if synced, err := evStream.Recv(); err != nil || synced.WhichEvent() != pb.WatchEventsResponse_Synced_case {
		t.Fatalf("evStream.Recv(initial synced) = (%v, %v), want Synced", synced, err)
	}

	// Simulate shutdown: mark not-ready and cancel servingCtx. New RPCs must
	// fail with Unavailable and open watch streams must terminate promptly
	// with Unavailable rather than hanging GracefulStop.
	ready.Store(false)
	cancelServing()

	if _, err := client.ListPolicies(t.Context(), pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build()); status.Code(err) != codes.Unavailable {
		t.Errorf("ListPolicies(shutting down) code = %v, want Unavailable", status.Code(err))
	}
	if _, err := cmStream.Recv(); status.Code(err) != codes.Unavailable {
		t.Errorf("WatchControlMetrics after servingCtx cancel code = %v, want Unavailable", status.Code(err))
	}
	if _, err := recStream.Recv(); status.Code(err) != codes.Unavailable {
		t.Errorf("WatchArbitratedRecommendations after servingCtx cancel code = %v, want Unavailable", status.Code(err))
	}
	if _, err := evStream.Recv(); status.Code(err) != codes.Unavailable {
		t.Errorf("WatchEvents after servingCtx cancel code = %v, want Unavailable", status.Code(err))
	}
}
