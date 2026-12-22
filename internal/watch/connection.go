package watch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"k8s.io/apimachinery/pkg/util/wait"
)

// Connection is a self-healing server-streaming gRPC connection to xAS Server
// that delivers messages of type T. Not thread-safe.
//
// Callers must call Close when finished to release any active stream and its
// associated context.
type Connection[T any] struct {
	grpcClient         *grpc.ClientConn
	clusterName        string
	createStreamClient ClientCreate[T]

	// Stream and its context cancel function. Can be nil if the streamClient
	// connection is not established.
	streamClient grpc.ServerStreamingClient[T]
	streamCancel context.CancelFunc
}

// ClientCreate creates a streaming client receiving messages of type T.
type ClientCreate[T any] func(ctx context.Context, grpcClient *grpc.ClientConn, clusterName string) (grpc.ServerStreamingClient[T], error)

// NewConnection creates a streaming connection to xAS Server that handles
// reconnections in case of failure. Callers must call Close when finished.
func NewConnection[T any](c *grpc.ClientConn, clusterName string, openStream ClientCreate[T]) *Connection[T] {
	return &Connection[T]{
		grpcClient:         c,
		clusterName:        clusterName,
		createStreamClient: openStream,
	}
}

// Recv receives a *T from a stream. This function creates a stream if one is
// not set up yet.
//
// If any error occurs when receiving the request, this function closes the
// stream and returns an error. This function can then be called again to
// recreate the stream connection.
func (c *Connection[T]) Recv(ctx context.Context) (*T, error) {
	if c.streamClient == nil {
		if err := c.initializeStream(ctx); err != nil {
			return nil, fmt.Errorf("error creating UAS streaming client: %w", err)
		}
	}
	resp, err := c.streamClient.Recv()
	if err != nil {
		c.terminateStream()
		if errors.Is(err, io.EOF) {
			return nil, errors.New("stream has been gracefully closed by server")
		}
		return nil, fmt.Errorf("error reading stream: %w", err)
	}
	return resp, nil
}

// Close terminates any active stream and releases its associated context.
// Close is idempotent and safe to call even when no stream is open.
func (c *Connection[T]) Close() {
	c.terminateStream()
}

// initializeStream creates a new stream. Once created, it can be closed using
// [Connection.Close] or [terminateStream].
//
// This function keeps retrying to create the client until it succeeds or the
// given context is canceled (in which case it returns an error).
func (c *Connection[T]) initializeStream(ctx context.Context) error {
	backoff := wait.Backoff{
		Steps:    math.MaxInt, // Only stop retrying when ctx is canceled
		Duration: 10 * time.Millisecond,
		Factor:   2.0,
		Jitter:   0.1,
		Cap:      10 * time.Minute, // Retry at least every 10m
	}

	createStream := func(attemptCtx context.Context) (done bool, err error) {
		if err := waitForConnection(attemptCtx, c.grpcClient); err != nil {
			return false, fmt.Errorf("could not get connection established: %w", err)
		}
		streamCtx, streamCancel := context.WithCancel(attemptCtx)
		succeeded := false
		defer func() {
			if !succeeded {
				streamCancel()
			}
		}()
		s, err := c.createStreamClient(streamCtx, c.grpcClient, c.clusterName)
		if err != nil {
			slog.Warn("Error creating xAS Server streaming client; retrying", "error", err)
			return false, nil
		}
		c.streamClient = s
		c.streamCancel = streamCancel
		succeeded = true
		return true, nil
	}

	return wait.ExponentialBackoffWithContext(ctx, backoff, createStream)
}

func (c *Connection[T]) terminateStream() {
	c.streamClient = nil
	if c.streamCancel != nil {
		c.streamCancel()
		c.streamCancel = nil
	}
}

// waitForConnection blocks until the connection of the given gRPC client is
// ready or idle. Returns an error if the connection is shut down or the
// provided context is cancelled.
func waitForConnection(ctx context.Context, grpcClient *grpc.ClientConn) error {
	state := grpcClient.GetState()
	for state != connectivity.Ready && state != connectivity.Idle {
		if state == connectivity.Shutdown {
			return errors.New("gRPC client connection is shut down")
		}
		slog.Info("Waiting for connection to xAS Server to be ready", "state", state)
		if !grpcClient.WaitForStateChange(ctx, state) {
			return ctx.Err() // Context expired
		}
		state = grpcClient.GetState()
	}
	return nil
}
