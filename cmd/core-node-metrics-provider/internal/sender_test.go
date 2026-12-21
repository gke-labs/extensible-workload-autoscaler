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

// TestSenderDropsOldest checks that a full queue drops its oldest request and
// notifies onDropped with the evicted item.
func TestSenderDropsOldest(t *testing.T) {
	rec := &recordingSend{}
	s := newSender(2, time.Second, rec.send)
	var dropped []string
	s.onDropped = func(req *pb.IngestMetricsRequest) {
		dropped = append(dropped, req.GetClusterName())
	}
	for _, name := range []string{"a", "b", "c"} {
		s.enqueue(testRequest(name)) // Must not block.
	}
	if got := s.dropped.Load(); got != 1 {
		t.Errorf("dropped = %d, want 1", got)
	}
	if !slices.Equal(dropped, []string{"a"}) {
		t.Errorf("onDropped = %v, want [a]", dropped)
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
		name        string
		errs        []error // The error of each send; nil once exhausted.
		wantSends   int
		wantDropped bool
	}{
		{name: "success", wantSends: 1},
		{name: "unavailable_then_success", errs: []error{unavailable, unavailable}, wantSends: 3},
		{name: "deadline_exceeded_then_success", errs: []error{status.Error(codes.DeadlineExceeded, "")}, wantSends: 2},
		{name: "not_found_not_retried", errs: []error{status.Error(codes.NotFound, "policy not found")}, wantSends: 1, wantDropped: true},
		{name: "invalid_argument_not_retried", errs: []error{status.Error(codes.InvalidArgument, "")}, wantSends: 1, wantDropped: true},
		{
			name:        "gives_up_after_last_attempt",
			errs:        []error{unavailable, unavailable, unavailable, unavailable, unavailable, unavailable},
			wantSends:   defaultRetryBackoff.Steps,
			wantDropped: true,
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
				var dropped []*pb.IngestMetricsRequest
				s.onDropped = func(req *pb.IngestMetricsRequest) {
					dropped = append(dropped, req)
				}
				req := testRequest("a")
				s.sendWithRetry(t.Context(), req)
				if sends != tc.wantSends {
					t.Errorf("Sent %d times, want %d", sends, tc.wantSends)
				}
				wantDroppedCount := 0
				if tc.wantDropped {
					wantDroppedCount = 1
				}
				if len(dropped) != wantDroppedCount {
					t.Errorf("onDropped called %d times, want %d", len(dropped), wantDroppedCount)
				}
				if tc.wantDropped && len(dropped) == 1 && dropped[0] != req {
					t.Errorf("onDropped got %v, want %v", dropped[0], req)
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
		dropped := 0
		s.onDropped = func(*pb.IngestMetricsRequest) {
			dropped++
		}
		s.sendWithRetry(ctx, testRequest("a"))
		if sends != 1 {
			t.Errorf("Sent %d times, want 1", sends)
		}
		if dropped != 1 {
			t.Errorf("onDropped called %d times on cancel, want 1", dropped)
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
