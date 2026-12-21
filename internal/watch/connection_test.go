package watch_test

import (
	"context"
	"net"
	"testing"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/watch"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

func TestRecvShutdownClientConnFailsFast(t *testing.T) {
	grpcConn, err := grpc.NewClient(
		"passthrough:///unused",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() = %v, want nil", err)
	}
	if err := grpcConn.Close(); err != nil {
		t.Fatalf("grpcConn.Close() = %v, want nil", err)
	}

	openCalled := false
	conn := watch.NewConnection(grpcConn, "test-cluster", func(ctx context.Context, c *grpc.ClientConn, clusterName string) (grpc.ServerStreamingClient[int], error) {
		openCalled = true
		return nil, nil
	})

	if _, err := conn.Recv(t.Context()); err == nil {
		t.Fatal("Recv() error = nil, want non-nil error for shut down ClientConn")
	}
	if openCalled {
		t.Error("openStream was called, want it not to be called for shut down ClientConn")
	}
}

func TestRecvClientConnClosedWhileConnectingFailsFast(t *testing.T) {
	dialStarted := make(chan struct{}, 1)
	grpcConn, err := grpc.NewClient(
		"passthrough:///unused",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			select {
			case dialStarted <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() = %v, want nil", err)
	}
	t.Cleanup(func() {
		_ = grpcConn.Close()
	})

	// Trigger transition into Connecting before calling Recv.
	grpcConn.Connect()
	<-dialStarted
	if got := grpcConn.GetState(); got != connectivity.Connecting {
		t.Fatalf("grpcConn.GetState() = %v, want %v", got, connectivity.Connecting)
	}

	conn := watch.NewConnection(grpcConn, "test-cluster", func(ctx context.Context, c *grpc.ClientConn, clusterName string) (grpc.ServerStreamingClient[int], error) {
		t.Error("openStream was called unexpectedly")
		return nil, nil
	})

	errCh := make(chan error, 1)
	go func() {
		_, err := conn.Recv(t.Context())
		errCh <- err
	}()

	if err := grpcConn.Close(); err != nil {
		t.Fatalf("grpcConn.Close() = %v, want nil", err)
	}

	if err := <-errCh; err == nil {
		t.Fatal("Recv() error = nil, want non-nil error when ClientConn closes while connecting")
	}
}
