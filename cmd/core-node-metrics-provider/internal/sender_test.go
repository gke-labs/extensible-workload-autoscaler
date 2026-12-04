package internal

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

func testRequest(name string) *pb.IngestMetricsRequest {
	return pb.IngestMetricsRequest_builder{ClusterName: new(name)}.Build()
}

// recordingSend records the names of the requests sent, in order.
type recordingSend struct {
	mu    sync.Mutex
	names []string
	// block, if set, blocks every send until it is closed.
	block chan struct{}
}

func (r *recordingSend) send(ctx context.Context, req *pb.IngestMetricsRequest) error {
	if r.block != nil {
		select {
		case <-r.block:
		case <-ctx.Done():
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.names = append(r.names, req.GetClusterName())
	return nil
}

func (r *recordingSend) sent() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.names...)
}

// TestSenderDropsOldest checks that a full queue drops its oldest request.
func TestSenderDropsOldest(t *testing.T) {
	rec := &recordingSend{}
	s := newSender(2, time.Second, rec.send)
	for _, name := range []string{"a", "b", "c"} {
		s.enqueue(testRequest(name)) // Must not block.
	}
	if got := s.dropped.Load(); got != 1 {
		t.Errorf("dropped = %d, want 1", got)
	}

	// Shutting down flushes what's left: b and c, in order.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s.run(ctx)
	if got, want := rec.sent(), []string{"b", "c"}; !slices.Equal(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
}

// TestSenderSendsInOrder checks that queued requests are sent in order, and
// that enqueueing doesn't wait for a slow send. It runs in a synctest bubble:
// if enqueue blocked, the bubble would deadlock and the test fail.
func TestSenderSendsInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recordingSend{block: make(chan struct{})}
		s := newSender(10, time.Second, rec.send)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.run(ctx)
		}()

		// The first send blocks; enqueueing the others must not.
		for _, name := range []string{"a", "b", "c"} {
			s.enqueue(testRequest(name))
		}

		close(rec.block)
		synctest.Wait()
		if got, want := rec.sent(), []string{"a", "b", "c"}; !slices.Equal(got, want) {
			t.Errorf("sent %v, want %v", got, want)
		}
		cancel()
		<-done
	})
}

// TestSenderSendsQueuedOnShutdown checks that a request queued when the sender
// is stopped is sent, even when sends fail on a cancelled context (as gRPC
// calls do). run is called many times, since its select picks between the
// cancelled context and the queued request at random.
func TestSenderSendsQueuedOnShutdown(t *testing.T) {
	for range 100 {
		sent := 0
		s := newSender(1, time.Second, func(ctx context.Context, _ *pb.IngestMetricsRequest) error {
			if err := ctx.Err(); err != nil {
				return status.FromContextError(err).Err()
			}
			sent++
			return nil
		})
		s.enqueue(testRequest("a"))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		s.run(ctx)
		if sent != 1 {
			t.Fatalf("sent %d requests, want 1", sent)
		}
	}
}

// TestSenderRetries checks which errors are retried, and how many times. It
// runs in a synctest bubble, whose fake clock makes the backoff delays
// instant.
func TestSenderRetries(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "")
	tests := []struct {
		name      string
		errs      []error // The error of each send; nil once exhausted.
		wantSends int
	}{
		{name: "success", wantSends: 1},
		{name: "unavailable, then success", errs: []error{unavailable, unavailable}, wantSends: 3},
		{name: "deadline exceeded, then success", errs: []error{status.Error(codes.DeadlineExceeded, "")}, wantSends: 2},
		{name: "not found is not retried", errs: []error{status.Error(codes.NotFound, "policy not found")}, wantSends: 1},
		{name: "invalid argument is not retried", errs: []error{status.Error(codes.InvalidArgument, "")}, wantSends: 1},
		{
			name:      "gives up after the last attempt",
			errs:      []error{unavailable, unavailable, unavailable, unavailable, unavailable, unavailable},
			wantSends: defaultRetryBackoff.Steps,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sends := 0
				s := newSender(1, time.Second, func(ctx context.Context, req *pb.IngestMetricsRequest) error {
					sends++
					if sends <= len(tc.errs) {
						return tc.errs[sends-1]
					}
					return nil
				})
				s.sendWithRetry(t.Context(), testRequest("a"))
				if sends != tc.wantSends {
					t.Errorf("sent %d times, want %d", sends, tc.wantSends)
				}
			})
		})
	}
}

// TestSenderRetryStopsOnCancel checks that retries stop when the context is
// cancelled.
func TestSenderRetryStopsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		sends := 0
		s := newSender(1, time.Second, func(context.Context, *pb.IngestMetricsRequest) error {
			sends++
			cancel()
			return status.Error(codes.Unavailable, "")
		})
		s.sendWithRetry(ctx, testRequest("a"))
		if sends != 1 {
			t.Errorf("sent %d times, want 1", sends)
		}
	})
}

// TestSenderShutdownLogs checks that a request dropped on shutdown isn't
// logged as an error, while a failed send is.
func TestSenderShutdownLogs(t *testing.T) {
	tests := []struct {
		name      string
		shutdown  bool // Whether the send cancels the context, as a shutdown would.
		err       error
		wantError bool
	}{
		{name: "shutdown_during_retries", shutdown: true, err: status.Error(codes.Unavailable, "")},
		{name: "send_canceled_by_shutdown", shutdown: true, err: status.Error(codes.Canceled, "")},
		{name: "non_retryable_error", err: status.Error(codes.InvalidArgument, ""), wantError: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs bytes.Buffer
				prev := slog.Default()
				slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
				t.Cleanup(func() { slog.SetDefault(prev) })
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := newSender(1, time.Second, func(context.Context, *pb.IngestMetricsRequest) error {
					if tc.shutdown {
						cancel()
					}
					return tc.err
				})

				s.sendWithRetry(ctx, testRequest("a"))

				if got := strings.Contains(logs.String(), "level=ERROR"); got != tc.wantError {
					t.Errorf("logged an error: %v, want %v; logs: %q", got, tc.wantError, logs.String())
				}
			})
		})
	}
}
