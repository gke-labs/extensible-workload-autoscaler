package throttle

import (
	"context"
	"encoding/binary"
	"hash/fnv"
	"log/slog"
	"sync"
	"time"
)

const (
	cleanupInterval        = 5 * time.Minute
	defaultMaxCacheEntries = 100000
)

var (
	callSiteParamKey = callSiteParamKeyType{}
)

// callSiteParamKeyType is a unique type used for the [callSiteParam] context key.
type callSiteParamKeyType struct{}

// callSiteMap is a map of call sites to their expiration times. No logging is performed for a call
// site until the expiration time.
type callSiteMap struct {
	mu sync.RWMutex
	// Map a call site to its expiration time, i.e. there won't be any log for this call site until
	// this time. (The call site is actually a [bucket] which may encompass more than one call site.)
	expireTimes map[bucket]time.Time
	lastCleanup time.Time
	maxEntries  int
}

func newCallSiteCache(maxEntries int) *callSiteMap {
	return &callSiteMap{
		expireTimes: make(map[bucket]time.Time),
		maxEntries:  maxEntries,
	}
}

func (m *callSiteMap) expireTime(b bucket) (time.Time, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.expireTimes[b]
	return v, ok
}

// store records that no more log entries for bucket b will be logged until d from now.
func (m *callSiteMap) store(b bucket, now time.Time, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()

	needsCleanup := now.Sub(m.lastCleanup) >= cleanupInterval
	if needsCleanup {
		m.cleanupLocked(now)
	}

	_, exists := m.expireTimes[b]
	if !exists && len(m.expireTimes) >= m.maxEntries {
		// Cache is full. We'll degrade and skip throttling for this bucket.
		return
	}

	m.expireTimes[b] = now.Add(d)
}

// cleanupLocked cleans expired entries from the cache. The caller must lock
// the mutex, `m.mu.Lock()`, before calling this method.
func (m *callSiteMap) cleanupLocked(now time.Time) {
	newEntries := make(map[bucket]time.Time)
	for k, v := range m.expireTimes {
		if now.Before(v) {
			newEntries[k] = v
		}
	}
	m.expireTimes = newEntries
	m.lastCleanup = now
}

// callSiteParams holds all the user-provided parameters for callsite throttling.
type callSiteParams struct {
	d        time.Duration // The minimal time interval between log entries
	matchers []Matcher     // The matchers used to select throttled log entries
}

// callSiteHandler is a [slog.Handler] that throttles log entries per call site.
//
// Log entries are bucketed using the provided matchers: logs in the same bucket are throttled
// together. If no matcher is provided, a unique bucket is used (i.e. log entries for the same
// call site are throttled unconditionally (e.g. regardless of log level, message, or attributes).
//
// Since matching relies on hashing, collisions can theoretically (but not practically) occur.
//
// The purpose of this handler is only to register the call site parameters in the context. For
// throttling to actually occur, the downstream handler chain must include [callSiteBaseHandler]
// to pick it up. Other handlers may be inserted in between to add attributes to the log record:
// those attributes will be taken into account by the throttler.
type callSiteHandler struct {
	base   slog.Handler
	params callSiteParams
}

// callSiteBaseHandler is a [slog.Handler] that throttles log entries per call site.
//
// It reads the throttling parameters from the context: those should have been added by a preceding
// [callSiteHandler].
type callSiteBaseHandler struct {
	base  slog.Handler
	cache *callSiteMap
}

// NewCallSiteHandler creates a new handler that throttles log entries per call site.
//
// The log entries that should be throttled together are identified by the matchers. Log entries
// that are bucketed together by all matchers are throttled together.
func NewCallSiteHandler(base slog.Handler, d time.Duration, matchers ...Matcher) slog.Handler {
	return &callSiteHandler{
		base: base,
		params: callSiteParams{
			d:        d,
			matchers: matchers,
		},
	}
}

// Handle adds the throttling parameters to the context. If configured, it'll be picked up by a
// [callSiteBaseHandler] downstream for throttling to occur.
func (h *callSiteHandler) Handle(ctx context.Context, rec slog.Record) error {
	ctx = context.WithValue(ctx, callSiteParamKey, h.params)
	return h.base.Handle(ctx, rec)
}

// WithAttrs returns a new handler with the given attributes, preserving the throttler.
func (h *callSiteHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &callSiteHandler{
		base:   h.base.WithAttrs(attrs),
		params: h.params,
	}
}

// WithGroup returns a new handler with the given group name, preserving the throttler.
func (h *callSiteHandler) WithGroup(name string) slog.Handler {
	return &callSiteHandler{
		base:   h.base.WithGroup(name),
		params: h.params,
	}
}

// Enabled returns true if the base handler is enabled for the given level.
func (h *callSiteHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

// NewCallSiteBaseHandler creates a new handler that throttles log entries per call site. It reads
// throttling parameters provided by an upstream [callSiteHandler].
//
// Since only attributes added by handlers preceding this one are taken into account for
// throttling, this handler should be placed near the bottom of the handler chain.
func NewCallSiteBaseHandler(base slog.Handler) slog.Handler {
	return &callSiteBaseHandler{base, newCallSiteCache(defaultMaxCacheEntries)}
}

// Handle calls the base handler if the required duration has passed for this call site.
func (h *callSiteBaseHandler) Handle(ctx context.Context, rec slog.Record) error {
	pc := rec.PC
	tp, ok := ctx.Value(callSiteParamKey).(callSiteParams)

	if pc != 0 && ok { // PC can be zero if the counter is not available
		now := rec.Time

		// Per slog.Handler doc, time must be ignored if it is zero.
		if now.IsZero() {
			now = time.Now()
		}

		// Compute the hash of the call site and the buckets computed by matchers.
		fh := fnv.New64()
		fh.Write(uint64ToBytes(uint64(pc)))
		for _, m := range tp.matchers {
			fh.Write(uint64ToBytes(uint64(m(rec))))
		}
		hash := bucket(fh.Sum64())

		if expireTime, ok := h.cache.expireTime(hash); ok {
			if now.Before(expireTime) {
				return nil
			}
		}
		h.cache.store(hash, now, tp.d)
	}
	return h.base.Handle(ctx, rec)
}

// WithAttrs returns a new handler with the given attributes, preserving the throttler.
func (h *callSiteBaseHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &callSiteBaseHandler{h.base.WithAttrs(attrs), h.cache}
}

// WithGroup returns a new handler with the given group name, preserving the throttler.
func (h *callSiteBaseHandler) WithGroup(name string) slog.Handler {
	return &callSiteBaseHandler{h.base.WithGroup(name), h.cache}
}

// Enabled returns true if the base handler is enabled for the given level.
func (h *callSiteBaseHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

func uint64ToBytes(u uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, u)
	return b
}
