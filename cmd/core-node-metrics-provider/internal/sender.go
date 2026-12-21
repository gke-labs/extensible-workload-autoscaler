package internal

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/wait"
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

// sender sends queued requests from a single goroutine, so that producers
// (scrapers, event handlers) never wait on the Server. Requests wait in a
// bounded queue: when it's full, the oldest request is dropped.
//
// A send that fails with a retryable error is retried with exponential
// backoff, up to a number of attempts.
type sender[T any] struct {
	send         func(ctx context.Context, req T) error
	onDropped    func(req T)
	queue        chan T
	flushTimeout time.Duration
	backoff      wait.Backoff
	dropped      atomic.Int64
}

func newSender[T any](queueSize int, flushTimeout time.Duration, send func(ctx context.Context, req T) error) *sender[T] {
	return &sender[T]{
		send:         send,
		queue:        make(chan T, queueSize),
		flushTimeout: flushTimeout,
		backoff:      defaultRetryBackoff,
	}
}

// enqueue queues a request without blocking. If the queue is full, the oldest
// request is dropped to make room. It is safe for concurrent use.
func (s *sender[T]) enqueue(req T) {
	for {
		select {
		case s.queue <- req:
			return
		default:
		}
		select {
		case old := <-s.queue:
			n := s.dropped.Add(1)
			slog.Warn("Send queue full: dropped the oldest request", "droppedTotal", n)
			if s.onDropped != nil {
				s.onDropped(old)
			}
		default:
		}
	}
}

// run sends the queued requests, in order, until the context is cancelled.
// It then sends the requests left in the queue, for up to flushTimeout.
func (s *sender[T]) run(ctx context.Context) {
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
			s.sendWithRetry(ctx, req)
		}
	}
}

// sendWithRetry sends a request, retrying it with s.backoff while the error
// is retryable, until the last attempt or until the context is done.
func (s *sender[T]) sendWithRetry(ctx context.Context, req T) {
	attempts := 0
	err := wait.ExponentialBackoffWithContext(ctx, s.backoff, func(ctx context.Context) (bool, error) {
		attempts++
		err := s.send(ctx, req)
		switch {
		case err == nil:
			return true, nil
		case retryable(err):
			slog.Debug("Send failed with a retryable error", "attempt", attempts, "error", err)
			return false, nil
		default:
			return false, err
		}
	})
	// A request dropped on shutdown isn't a failure.
	if err != nil {
		if ctx.Err() == nil {
			slog.Error("Failed to send batch", "attempts", attempts, "error", err)
		}
		if s.onDropped != nil {
			s.onDropped(req)
		}
	}
}

// flush sends the given requests, then the requests left in the queue, for up
// to flushTimeout.
func (s *sender[T]) flush(first ...T) {
	ctx, cancel := context.WithTimeout(context.Background(), s.flushTimeout)
	defer cancel()
	for _, req := range first {
		s.sendWithRetry(ctx, req)
	}
	for ctx.Err() == nil {
		select {
		case req := <-s.queue:
			s.sendWithRetry(ctx, req)
		default:
			return
		}
	}
	if n := len(s.queue); n > 0 {
		slog.Warn("Shutting down: dropped the requests not sent in time", "count", n)
	}
}
