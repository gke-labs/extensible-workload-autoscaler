package internal

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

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

func (r *recordingSend) send(ctx context.Context, req *pb.IngestMetricsRequest) {
	if r.block != nil {
		select {
		case <-r.block:
		case <-ctx.Done():
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.names = append(r.names, req.GetClusterName())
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
		s := newSender(1, time.Second, func(ctx context.Context, _ *pb.IngestMetricsRequest) {
			if ctx.Err() == nil {
				sent++
			}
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
