package internal

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

// sender sends the IngestMetrics requests of the scrapers from a single
// goroutine, so that scraping never waits on the Server. The requests wait in
// a bounded queue: when it's full, the oldest request is dropped.
type sender struct {
	send         func(ctx context.Context, req *pb.IngestMetricsRequest)
	queue        chan *pb.IngestMetricsRequest
	flushTimeout time.Duration
	dropped      atomic.Int64
}

func newSender(queueSize int, flushTimeout time.Duration, send func(ctx context.Context, req *pb.IngestMetricsRequest)) *sender {
	return &sender{
		send:         send,
		queue:        make(chan *pb.IngestMetricsRequest, queueSize),
		flushTimeout: flushTimeout,
	}
}

// enqueue queues a request without blocking. If the queue is full, the oldest
// request is dropped to make room. It is safe for concurrent use.
func (s *sender) enqueue(req *pb.IngestMetricsRequest) {
	for {
		select {
		case s.queue <- req:
			return
		default:
		}
		select {
		case <-s.queue:
			n := s.dropped.Add(1)
			slog.Warn("Send queue full: dropped the oldest request", "droppedTotal", n)
		default:
		}
	}
}

// run sends the queued requests, in order, until the context is cancelled.
// It then sends the requests left in the queue, for up to flushTimeout.
func (s *sender) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			s.flush()
			return
		case req := <-s.queue:
			if ctx.Err() != nil {
				// Shutting down: send the request with the rest of the
				// queue, rather than with the cancelled context.
				s.flush(req)
				return
			}
			s.send(ctx, req)
		}
	}
}

// flush sends the given requests, then the requests left in the queue, for up
// to flushTimeout.
func (s *sender) flush(first ...*pb.IngestMetricsRequest) {
	ctx, cancel := context.WithTimeout(context.Background(), s.flushTimeout)
	defer cancel()
	for _, req := range first {
		s.send(ctx, req)
	}
	for ctx.Err() == nil {
		select {
		case req := <-s.queue:
			s.send(ctx, req)
		default:
			return
		}
	}
	if n := len(s.queue); n > 0 {
		slog.Warn("Shutting down: dropped the requests not sent in time", "count", n)
	}
}
