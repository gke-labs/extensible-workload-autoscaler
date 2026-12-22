package internal

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/wait"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
)

// defaultRetryBackoff is the backoff of the retries of a failed send: the
// delay doubles from 500 ms, plus up to 20% jitter, and a request is given up
// after 5 sends (Steps), i.e. after about 8 s of retries.
var defaultRetryBackoff = wait.Backoff{
	Duration: 500 * time.Millisecond,
	Factor:   2,
	Jitter:   0.2,
	Steps:    5,
}

// retryable reports whether a failed send may succeed if retried: the
// Server is unavailable or overloaded, or the send timed out. Other errors,
// e.g. an unknown policy, would fail again.
func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}

// sender sends the IngestMetrics requests of the scrapers from a single
// goroutine, so that scraping never waits on the Server. The requests wait in
// a bounded queue: when it's full, the oldest request is dropped.
//
// A send that fails with a retryable error is retried with exponential
// backoff, up to a number of attempts.
type sender struct {
	send         func(ctx context.Context, req *pb.IngestMetricsRequest) error
	queue        chan *pb.IngestMetricsRequest
	flushTimeout time.Duration
	backoff      wait.Backoff
	dropped      atomic.Int64
}

func newSender(queueSize int, flushTimeout time.Duration, send func(ctx context.Context, req *pb.IngestMetricsRequest) error) *sender {
	return &sender{
		send:         send,
		queue:        make(chan *pb.IngestMetricsRequest, queueSize),
		flushTimeout: flushTimeout,
		backoff:      defaultRetryBackoff,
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
			log.OnceEvery(10*time.Minute).Warn("Send queue full, dropped oldest request", "droppedTotal", n)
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
			s.flush(ctx)
			return
		case req := <-s.queue:
			if ctx.Err() != nil {
				// Shutting down: send the request with the rest of the
				// queue, rather than with the cancelled context.
				s.flush(ctx, req)
				return
			}
			s.sendWithRetry(ctx, req)
		}
	}
}

// sendWithRetry sends a request, retrying it with s.backoff while the error
// is retryable, until the last attempt or until the context is done.
func (s *sender) sendWithRetry(ctx context.Context, req *pb.IngestMetricsRequest) {
	logCtx := ctx
	if pms := req.GetPolicyMetrics(); len(pms) == 1 {
		logCtx = log.CtxWithAttrs(ctx, log.PolicyAttr(log.KRef(pms[0].GetNamespace(), pms[0].GetName())))
	}
	attempts := 0
	err := wait.ExponentialBackoffWithContext(logCtx, s.backoff, func(ctx context.Context) (bool, error) {
		attempts++
		err := s.send(ctx, req)
		switch {
		case err == nil:
			return true, nil
		case retryable(err):
			slog.DebugContext(ctx, "Send failed with a retryable error", "attempt", attempts, log.ErrAttr(err))
			return false, nil
		default:
			return false, err
		}
	})
	// A request dropped on shutdown isn't a failure.
	if err != nil && ctx.Err() == nil {
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
			ErrorContext(logCtx, "Failed to send batch", "attempts", attempts, log.ErrAttr(err))
	}
}

// flush sends the given requests, then the requests left in the queue, for up
// to flushTimeout.
func (s *sender) flush(ctx context.Context, first ...*pb.IngestMetricsRequest) {
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.flushTimeout)
	defer cancel()
	for _, req := range first {
		s.sendWithRetry(flushCtx, req)
	}
	for flushCtx.Err() == nil {
		select {
		case req := <-s.queue:
			s.sendWithRetry(flushCtx, req)
		default:
			return
		}
	}
	if n := len(s.queue); n > 0 {
		slog.WarnContext(flushCtx, "Shutting down, dropped requests not sent in time", "count", n)
	}
}
