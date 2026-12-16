package throttle

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"golang.org/x/time/rate"
)

func TestRateLimiterHandler(t *testing.T) {
	buf := new(bytes.Buffer)
	base := slog.NewTextHandler(buf, nil)

	// Set a rate limiter that allows a burst of 10 messages.
	limiter := rate.NewLimiter(0, 10)
	h := NewHandler(base, limiter)
	logger := slog.New(h)

	logger.Info("Should be logged")

	// Reconfigure the same limiter to drop future logs.
	limiter.SetBurst(0)

	logger.Info("Should be dropped")

	out := buf.String()

	if numLogs := strings.Count(out, "\n"); numLogs != 1 {
		t.Errorf("Expected 1 log message, but got %d", numLogs)
	}
	if !strings.Contains(out, "Should be logged") {
		t.Errorf("Expected first message to be logged, but got: %q", out)
	}
}
