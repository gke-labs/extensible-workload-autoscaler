package watch_test

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/watch"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

type fakeStream[T any] struct {
	grpc.ServerStreamingClient[T]
	ctx      context.Context
	msgs     []T
	blocking chan struct{}
}

func (s *fakeStream[T]) Recv() (*T, error) {
	if len(s.msgs) > 0 {
		msg := s.msgs[0]
		s.msgs = s.msgs[1:]
		return &msg, nil
	}
	if s.blocking != nil {
		select {
		case s.blocking <- struct{}{}:
		default:
		}
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func newIdleClientConn(t *testing.T) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(
		"passthrough:///unused",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() = %v, want nil", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	return conn
}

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

func TestConnectionClose(t *testing.T) {
	grpcConn := newIdleClientConn(t)

	var streamCtxs []context.Context
	conn := watch.NewConnection(grpcConn, "test-cluster", func(ctx context.Context, _ *grpc.ClientConn, _ string) (grpc.ServerStreamingClient[int], error) {
		streamCtxs = append(streamCtxs, ctx)
		return &fakeStream[int]{ctx: ctx, msgs: []int{len(streamCtxs)}}, nil
	})

	// Closing before any stream is open is a safe no-op.
	conn.Close()

	got, err := conn.Recv(t.Context())
	if err != nil {
		t.Fatalf("Recv() error = %v, want nil", err)
	}
	if *got != 1 {
		t.Errorf("Recv() = %d, want 1", *got)
	}
	if err := streamCtxs[0].Err(); err != nil {
		t.Errorf("first stream ctx.Err() before Close = %v, want nil", err)
	}

	// Close cancels the active stream context and is idempotent.
	conn.Close()
	conn.Close()
	if !errors.Is(streamCtxs[0].Err(), context.Canceled) {
		t.Errorf("first stream ctx.Err() after Close = %v, want %v", streamCtxs[0].Err(), context.Canceled)
	}

	// Recv opens a new stream after Close.
	got, err = conn.Recv(t.Context())
	if err != nil {
		t.Fatalf("Recv() after Close error = %v, want nil", err)
	}
	if *got != 2 {
		t.Errorf("Recv() after Close = %d, want 2", *got)
	}
	conn.Close()
	if !errors.Is(streamCtxs[1].Err(), context.Canceled) {
		t.Errorf("second stream ctx.Err() after Close = %v, want %v", streamCtxs[1].Err(), context.Canceled)
	}
}

func TestInitializeStreamCancelsFailedAttemptContext(t *testing.T) {
	grpcConn := newIdleClientConn(t)

	var attemptCtxs []context.Context
	attempts := 0
	conn := watch.NewConnection(grpcConn, "test-cluster", func(ctx context.Context, _ *grpc.ClientConn, _ string) (grpc.ServerStreamingClient[int], error) {
		attempts++
		attemptCtxs = append(attemptCtxs, ctx)
		if attempts == 1 {
			return nil, errors.New("transient open error")
		}
		return &fakeStream[int]{ctx: ctx, msgs: []int{42}}, nil
	})
	defer conn.Close()

	got, err := conn.Recv(t.Context())
	if err != nil {
		t.Fatalf("Recv() error = %v, want nil", err)
	}
	if *got != 42 {
		t.Errorf("Recv() = %d, want 42", *got)
	}
	if len(attemptCtxs) != 2 {
		t.Fatalf("openStream attempts = %d, want 2", len(attemptCtxs))
	}
	if !errors.Is(attemptCtxs[0].Err(), context.Canceled) {
		t.Errorf("failed attempt ctx.Err() = %v, want %v", attemptCtxs[0].Err(), context.Canceled)
	}
	if err := attemptCtxs[1].Err(); err != nil {
		t.Errorf("active stream ctx.Err() = %v, want nil", err)
	}
}

func TestRecvPerCallContextCancellationDoesNotBreakStream(t *testing.T) {
	grpcConn := newIdleClientConn(t)

	openCalls := 0
	conn := watch.NewConnection(grpcConn, "test-cluster", func(ctx context.Context, _ *grpc.ClientConn, _ string) (grpc.ServerStreamingClient[int], error) {
		openCalls++
		return &fakeStream[int]{ctx: ctx, msgs: []int{1, 2}}, nil
	})
	defer conn.Close()

	firstCtx, cancelFirst := context.WithCancel(t.Context())
	got, err := conn.Recv(firstCtx)
	if err != nil {
		t.Fatalf("first Recv() error = %v, want nil", err)
	}
	if *got != 1 {
		t.Errorf("first Recv() = %d, want 1", *got)
	}

	// Ending the first call's context after Recv returns must not tear down
	// the persistent stream.
	cancelFirst()

	got, err = conn.Recv(t.Context())
	if err != nil {
		t.Fatalf("second Recv() error = %v, want nil", err)
	}
	if *got != 2 {
		t.Errorf("second Recv() = %d, want 2", *got)
	}
	if openCalls != 1 {
		t.Errorf("openStream calls = %d, want 1", openCalls)
	}
}

func TestRecvCancelledContextUnblocksInFlightRecv(t *testing.T) {
	grpcConn := newIdleClientConn(t)

	blocking := make(chan struct{}, 1)
	var streamCtx context.Context
	conn := watch.NewConnection(grpcConn, "test-cluster", func(ctx context.Context, _ *grpc.ClientConn, _ string) (grpc.ServerStreamingClient[int], error) {
		streamCtx = ctx
		return &fakeStream[int]{ctx: ctx, msgs: []int{1}, blocking: blocking}, nil
	})
	defer conn.Close()

	if _, err := conn.Recv(t.Context()); err != nil {
		t.Fatalf("first Recv() error = %v, want nil", err)
	}

	secondCtx, cancelSecond := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() {
		_, err := conn.Recv(secondCtx)
		errCh <- err
	}()

	<-blocking
	cancelSecond()

	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Errorf("second Recv() error = %v, want %v", err, context.Canceled)
	}
	if !errors.Is(streamCtx.Err(), context.Canceled) {
		t.Errorf("stream ctx.Err() = %v, want %v", streamCtx.Err(), context.Canceled)
	}
}

func TestRecvAlreadyCancelledContextReturnsImmediately(t *testing.T) {
	grpcConn := newIdleClientConn(t)

	conn := watch.NewConnection(grpcConn, "test-cluster", func(ctx context.Context, _ *grpc.ClientConn, _ string) (grpc.ServerStreamingClient[int], error) {
		return &fakeStream[int]{ctx: ctx, msgs: []int{1}}, nil
	})
	defer conn.Close()

	if _, err := conn.Recv(t.Context()); err != nil {
		t.Fatalf("first Recv() error = %v, want nil", err)
	}

	cancelledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := conn.Recv(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Errorf("Recv(cancelledCtx) error = %v, want %v", err, context.Canceled)
	}
}
