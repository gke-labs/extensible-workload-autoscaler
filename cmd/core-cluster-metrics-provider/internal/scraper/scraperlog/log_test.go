package scraperlog

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
)

func TestThrottler(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	fakeClock := &clock.FakeClock{CurrentTime: now}
	ctx := WithThrottler(t.Context(), LogPeriod, fakeClock)
	th := ctx.Value(throttlerKey).(*throttler)

	if !th.allow("msg-a") {
		t.Fatal("First call should be allowed")
	}
	if th.allow("msg-a") {
		t.Fatal("Immediate repeat should be throttled")
	}
	if !th.allow("msg-b") {
		t.Fatal("Distinct message should be allowed")
	}

	fakeClock.Advance(LogPeriod - time.Second)
	if th.allow("msg-a") {
		t.Fatal("Call before period elapses should be throttled")
	}

	fakeClock.Advance(time.Second)
	if !th.allow("msg-a") {
		t.Fatal("Call at period boundary should be allowed")
	}
}

func TestWithAttrsAndAttrsFromContext(t *testing.T) {
	if got := AttrsFromContext(t.Context()); got != nil {
		t.Errorf("AttrsFromContext(empty) = %v, want nil", got)
	}

	ctx1 := WithAttrs(t.Context(), slog.String("metric", "qps"))
	ctx2 := WithAttrs(ctx1, slog.String("owner", "vpa"))

	if got := AttrsFromContext(ctx1); len(got) != 1 || got[0].Key != "metric" {
		t.Errorf("AttrsFromContext(ctx1) = %v, want [metric=qps]", got)
	}
	if got := AttrsFromContext(ctx2); len(got) != 2 || got[0].Key != "metric" || got[1].Key != "owner" {
		t.Errorf("AttrsFromContext(ctx2) = %v, want [metric=qps owner=vpa]", got)
	}
}

func TestWarnThrottled(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("throttles_at_warn_level_and_attaches_context_attrs", func(t *testing.T) {
		var buf bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
		defer slog.SetDefault(prev)

		fakeClock := &clock.FakeClock{CurrentTime: now}
		ctx := WithAttrs(WithThrottler(t.Context(), LogPeriod, fakeClock), slog.String("metric", "rps"))

		WarnThrottled(ctx, "scrape failed", "attempt", 1)
		WarnThrottled(ctx, "scrape failed", "attempt", 2)
		fakeClock.Advance(LogPeriod)
		WarnThrottled(ctx, "scrape failed", "attempt", 3)

		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("Got %d log lines, want 2:\n%s", len(lines), buf.String())
		}
		if !strings.Contains(lines[0], "metric=rps") || !strings.Contains(lines[0], "attempt=1") {
			t.Errorf("First log line = %q, want metric=rps and attempt=1", lines[0])
		}
		if !strings.Contains(lines[1], "attempt=3") {
			t.Errorf("Second log line = %q, want attempt=3", lines[1])
		}
	})

	t.Run("bypasses_throttling_at_debug_level", func(t *testing.T) {
		var buf bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		defer slog.SetDefault(prev)

		fakeClock := &clock.FakeClock{CurrentTime: now}
		ctx := WithThrottler(t.Context(), LogPeriod, fakeClock)

		WarnThrottled(ctx, "scrape failed")
		WarnThrottled(ctx, "scrape failed")

		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("Got %d log lines at debug level, want 2:\n%s", len(lines), buf.String())
		}
	})

	t.Run("does_not_record_throttle_state_when_warn_disabled", func(t *testing.T) {
		var buf bytes.Buffer
		level := new(slog.LevelVar)
		level.Set(slog.LevelError)
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: level})))
		defer slog.SetDefault(prev)

		fakeClock := &clock.FakeClock{CurrentTime: now}
		ctx := WithThrottler(t.Context(), LogPeriod, fakeClock)

		WarnThrottled(ctx, "scrape failed", "attempt", 1)
		if buf.Len() != 0 {
			t.Fatalf("Expected no logs while at ERROR level, got %q", buf.String())
		}

		// Reloading to WARN should emit immediately without being suppressed.
		level.Set(slog.LevelWarn)
		WarnThrottled(ctx, "scrape failed", "attempt", 2)
		if !strings.Contains(buf.String(), "attempt=2") {
			t.Errorf("Logs = %q, want attempt=2 after enabling WARN level", buf.String())
		}
	})
}
