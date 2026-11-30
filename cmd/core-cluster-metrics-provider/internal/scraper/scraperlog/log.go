// Package scraperlog provides per-scraper structured logging with rate
// limiting so repetitive scrape or query warnings do not flood logs.
package scraperlog

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
)

// LogPeriod is the minimum interval between repeated warning logs of the same
// message for a single scraper instance.
const LogPeriod = 10 * time.Minute

type contextKey int

const (
	attrsKey contextKey = iota
	throttlerKey
)

// WithAttrs returns a derived context carrying structured slog attributes that
// are automatically attached to logs emitted via this package.
func WithAttrs(ctx context.Context, attrs ...slog.Attr) context.Context {
	existing := AttrsFromContext(ctx)
	combined := make([]slog.Attr, 0, len(existing)+len(attrs))
	combined = append(combined, existing...)
	combined = append(combined, attrs...)
	return context.WithValue(ctx, attrsKey, combined)
}

// AttrsFromContext extracts structured slog attributes attached via WithAttrs.
func AttrsFromContext(ctx context.Context) []slog.Attr {
	if attrs, ok := ctx.Value(attrsKey).([]slog.Attr); ok {
		return attrs
	}
	return nil
}

// WithThrottler attaches a per-scraper warning throttler to ctx.
func WithThrottler(ctx context.Context, period time.Duration, c clock.Clock) context.Context {
	if c == nil {
		c = clock.RealClock{}
	}
	return context.WithValue(ctx, throttlerKey, &throttler{
		period:   period,
		clock:    c,
		lastSeen: make(map[string]time.Time),
	})
}

// WarnThrottled logs a warning message with any context attributes attached,
// suppressing repeated logs of the same msg within the scraper's LogPeriod
// unless debug logging is enabled.
func WarnThrottled(ctx context.Context, msg string, args ...any) {
	logger := slog.Default()
	if !logger.Enabled(ctx, slog.LevelWarn) {
		return
	}
	if !logger.Enabled(ctx, slog.LevelDebug) {
		if t, ok := ctx.Value(throttlerKey).(*throttler); ok && !t.allow(msg) {
			return
		}
	}
	attrs := AttrsFromContext(ctx)
	allArgs := make([]any, 0, len(attrs)+len(args))
	for _, a := range attrs {
		allArgs = append(allArgs, a)
	}
	allArgs = append(allArgs, args...)
	logger.WarnContext(ctx, msg, allArgs...)
}

type throttler struct {
	period time.Duration
	clock  clock.Clock

	mu       sync.Mutex
	lastSeen map[string]time.Time
}

func (t *throttler) allow(key string) bool {
	if t.period <= 0 {
		return true
	}
	now := t.clock.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	if last, ok := t.lastSeen[key]; ok && now.Sub(last) < t.period {
		return false
	}
	t.lastSeen[key] = now
	return true
}
