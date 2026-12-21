package throttle

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"
)

// fooHandler adds a 'foo' attribute to log records. The log message provides the attribute value.
type fooHandler struct {
	base slog.Handler
}

func (h fooHandler) Handle(ctx context.Context, rec slog.Record) error {
	rec.AddAttrs(slog.String("foo", rec.Message))
	return h.base.Handle(ctx, rec)
}

func (h fooHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &fooHandler{h.base.WithAttrs(attrs)}
}

func (h fooHandler) WithGroup(name string) slog.Handler {
	return &fooHandler{h.base.WithGroup(name)}
}

func (h fooHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

func setupLogger(d time.Duration, matchers ...Matcher) (*slog.Logger, *bytes.Buffer) {
	buf := new(bytes.Buffer)
	th := slog.NewTextHandler(buf, nil)
	bh := NewCallSiteBaseHandler(th)
	h := NewCallSiteHandler(bh, d, matchers...)
	return slog.New(h), buf
}

func TestCallSiteHandler_Throttled(t *testing.T) {
	logger, buf := setupLogger(time.Hour)

	for range 1000 {
		logger.Info("msg")
	}

	got := bytes.Count(buf.Bytes(), []byte("\n"))
	if got > 1 {
		t.Fatalf("Expected 1 log, got %d", got)
	}
}

func TestCallSiteHandlerWithAttr_Throttled(t *testing.T) {
	// Build a logger with a fooHandler in the middle of the chain. This handler adds a 'foo'
	// attribute to log entries. A log throttler matches this attribute.
	buf := new(bytes.Buffer)
	th := slog.NewTextHandler(buf, nil)
	bh := NewCallSiteBaseHandler(th)
	fh := fooHandler{bh}
	h := NewCallSiteHandler(fh, time.Hour, MatchAttrs("foo"))
	logger := slog.New(h)

	for range 10 {
		logger.Info("bar") // fooHandler will add a foo=bar attribute
		logger.Info("baz") // fooHandler will add a foo=baz attribute
	}

	// Expect two log entries: one with a 'foo=bar' attribute, one with 'foo=baz'.
	got := bytes.Count(buf.Bytes(), []byte("\n"))
	if got != 2 {
		t.Fatalf("Expected 2 logs, got %d", got)
	}
}

func TestCallSiteHandler_NotThrottled(t *testing.T) {
	// Duration of 0 means no throttling
	logger, buf := setupLogger(0)

	for range 1000 {
		logger.Info("msg")
	}

	got := bytes.Count(buf.Bytes(), []byte("\n"))
	if got != 1000 {
		t.Fatalf("Expected 1000 logs, got %d", got)
	}
}

func TestCallSiteHandler_Matchers(t *testing.T) {
	testCases := []struct {
		name     string
		matchers []Matcher
		records  []slog.Record
		wantHits int
	}{
		{
			name:     "no_matcher",
			matchers: nil,
			records: []slog.Record{
				slog.NewRecord(time.Now(), slog.LevelInfo, "msg1", 100),
				slog.NewRecord(time.Now(), slog.LevelInfo, "msg2", 100),
				slog.NewRecord(time.Now(), slog.LevelError, "msg1", 100),
			},
			wantHits: 1, // Throttled completely by call site (i.e. regardless of message/level)
		},
		{
			name:     "one_matcher",
			matchers: []Matcher{MatchMessage()},
			records: []slog.Record{
				slog.NewRecord(time.Now(), slog.LevelInfo, "msg1", 100),
				slog.NewRecord(time.Now(), slog.LevelInfo, "msg2", 100),
				slog.NewRecord(time.Now(), slog.LevelError, "msg1", 100),
				slog.NewRecord(time.Now(), slog.LevelInfo, "msg3", 100),
				slog.NewRecord(time.Now(), slog.LevelWarn, "msg2", 100),
			},
			wantHits: 3, // msg1, msg2, msg3 are in distinct buckets
		},
		{
			name:     "two_matchers",
			matchers: []Matcher{MatchLevel(), MatchMessage()},
			records: []slog.Record{
				slog.NewRecord(time.Now(), slog.LevelInfo, "foo", 100),
				slog.NewRecord(time.Now(), slog.LevelInfo, "foo", 100),
				slog.NewRecord(time.Now(), slog.LevelWarn, "foo", 100),
				slog.NewRecord(time.Now(), slog.LevelInfo, "bar", 100),
			},
			wantHits: 3, // (info/foo), (warn/foo), (info/bar) are in distinct buckets
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			logger, buf := setupLogger(time.Hour, tc.matchers...)

			for _, r := range tc.records {
				logger.Handler().Handle(context.Background(), r)
			}

			got := bytes.Count(buf.Bytes(), []byte("\n"))
			if got != tc.wantHits {
				t.Errorf("Expected %d logs, got %d", tc.wantHits, got)
			}
		})
	}
}

func TestCallSiteCache_Cleanup(t *testing.T) {
	start := time.Now()
	cache := newCallSiteCache(defaultMaxCacheEntries)
	period := 1 * time.Minute
	b := bucket(1234)

	expire := start.Add(period)
	cache.store(b, start, period)
	gotExpire := cache.expireTimes[b]
	if gotExpire != expire {
		t.Fatalf("Unexpected expire time, want %v, got %v", expire, gotExpire)
	}

	// Fast forward 2 minutes: cleanup time not hit.
	cache.store(b+1, start.Add(2*time.Minute), period)
	if _, ok := cache.expireTimes[b]; !ok {
		t.Fatalf("Entry should not be cleaned up")
	}

	// Fast forward 1 hour: ensure cleanup is due.
	cache.store(b+2, start.Add(time.Hour), period)
	if _, ok := cache.expireTimes[b]; ok {
		t.Fatalf("Expected entry to be cleaned up")
	}
}

func TestCallSiteCache_MaxEntries(t *testing.T) {
	const maxEntries = 1000
	cache := newCallSiteCache(maxEntries)
	now := time.Now()
	period := time.Hour

	// Try to store 2000 unique entries
	for i := 0; i < 2000; i++ {
		cache.store(bucket(i), now, period)
	}

	if got := len(cache.expireTimes); got > maxEntries {
		t.Errorf("Cache grew to %d entries, expected it to be capped at %d", got, maxEntries)
	}
}
