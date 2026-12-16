package throttle

import (
	"context"
	"log/slog"

	"golang.org/x/time/rate"
)

// handler wraps a slog.Handler and rate limits the log entries.
type handler struct {
	base slog.Handler
	r    *rate.Limiter
}

// NewHandler creates a new handler that rate limits log entries using the provided Limiter.
func NewHandler(base slog.Handler, r *rate.Limiter) slog.Handler {
	return &handler{
		base: base,
		r:    r,
	}
}

// Enabled returns true if the base handler is enabled for the given level.
func (h *handler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

// Handle calls the base handler's Handle method if the rate limiter allows it.
func (h *handler) Handle(ctx context.Context, rec slog.Record) error {
	if !h.r.Allow() {
		return nil
	}
	return h.base.Handle(ctx, rec)
}

// WithAttrs returns a new handler with the given attributes, preserving the rate limiter.
func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &handler{
		base: h.base.WithAttrs(attrs),
		r:    h.r,
	}
}

// WithGroup returns a new handler with the given group name, preserving the rate limiter.
func (h *handler) WithGroup(name string) slog.Handler {
	return &handler{
		base: h.base.WithGroup(name),
		r:    h.r,
	}
}
