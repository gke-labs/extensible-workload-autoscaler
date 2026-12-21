package log

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"golang.org/x/time/rate"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
)

func TestInitOptions(t *testing.T) {
	tests := []struct {
		name         string
		opts         []InitOption
		lowerEnabled slog.Level
	}{
		{
			name:         "default",
			opts:         []InitOption{},
			lowerEnabled: slog.LevelInfo,
		},
		{
			name:         "level_info",
			opts:         []InitOption{WithLevel(slog.LevelInfo)},
			lowerEnabled: slog.LevelInfo,
		},
		{
			name:         "level_debug",
			opts:         []InitOption{WithLevel(slog.LevelDebug)},
			lowerEnabled: slog.LevelDebug,
		},
		{
			name:         "level_warn",
			opts:         []InitOption{WithLevel(slog.LevelWarn)},
			lowerEnabled: slog.LevelWarn,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			Init(tt.opts...)
			logger := slog.Default()
			ctx := context.Background()

			if !logger.Enabled(ctx, tt.lowerEnabled) {
				t.Errorf("Expected level %v to be enabled", tt.lowerEnabled)
			}
			if logger.Enabled(ctx, tt.lowerEnabled-1) {
				t.Errorf("Expected level %v to be disabled", tt.lowerEnabled-1)
			}
		})
	}
}

func TestWithDynamicLevel(t *testing.T) {
	oldDefault := slog.Default()
	t.Cleanup(func() {
		slog.SetDefault(oldDefault)
	})

	var level slog.LevelVar
	level.Set(slog.LevelWarn)
	Init(WithLevel(&level))

	logger := slog.Default()
	ctx := t.Context()

	if logger.Enabled(ctx, slog.LevelInfo) {
		t.Errorf("Expected level %v to be disabled", slog.LevelInfo)
	}
	if !logger.Enabled(ctx, slog.LevelWarn) {
		t.Errorf("Expected level %v to be enabled", slog.LevelWarn)
	}

	level.Set(slog.LevelDebug)
	if !logger.Enabled(ctx, slog.LevelDebug) {
		t.Errorf("Expected level %v to be enabled after update", slog.LevelDebug)
	}
}

func TestWithRateLimiter(t *testing.T) {
	oldStdout := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	defer func() { os.Stdout = oldStdout }()

	// Set a rate limiter that allows no more than 1 messages.
	limiter := rate.NewLimiter(0, 1)
	Init(WithRateLimiter(limiter))

	slog.Info("Should be logged")
	slog.Info("Should be dropped")

	w.Close()
	var buf bytes.Buffer
	io.Copy(&buf, r)

	if numLogs := bytes.Count(buf.Bytes(), []byte("\n")); numLogs != 1 {
		t.Errorf("Expected 1 log message, but got %d", numLogs)
	}
}

func TestOnceEvery(t *testing.T) {
	oldStdout := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	defer func() { os.Stdout = oldStdout }()

	Init()

	for range 10 {
		// Set the duration to time.Hour so it throttles.
		OnceEvery(time.Hour).Info("Should be logged only once")
	}

	w.Close()
	var buf bytes.Buffer
	io.Copy(&buf, r)

	if numLogs := bytes.Count(buf.Bytes(), []byte("\n")); numLogs != 1 {
		t.Errorf("Expected 1 log message, but got %d", numLogs)
	}
}

func TestOnceEveryWithMatchers(t *testing.T) {
	oldStdout := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	defer func() { os.Stdout = oldStdout }()

	Init()

	for _, msg := range []string{"msg1", "msg2", "msg1", "msg2"} {
		// Set the duration to time.Hour so it throttles.
		OnceEvery(time.Hour, throttle.MatchMessage()).Info(msg)
	}

	w.Close()
	var buf bytes.Buffer
	io.Copy(&buf, r)

	if numLogs := bytes.Count(buf.Bytes(), []byte("\n")); numLogs != 2 {
		t.Errorf("Expected 2 log messages, but got %d", numLogs)
	}
}

func TestWithWriter(t *testing.T) {
	var buf bytes.Buffer
	Init(WithWriter(&buf))

	slog.Info("test message")

	if buf.Len() == 0 {
		t.Errorf("Expected log to be written to buffer, but buffer is empty")
	}
	if !bytes.Contains(buf.Bytes(), []byte("test message")) {
		t.Errorf("Expected log to contain 'test message', got: %s", buf.String())
	}
}

func TestOnceEveryWithContextualAttributes(t *testing.T) {
	var buf bytes.Buffer
	Init(WithWriter(&buf))

	ctx1 := CtxWithAttrs(context.Background(), slog.String("tenant", "tenant1"))
	ctx2 := CtxWithAttrs(context.Background(), slog.String("tenant", "tenant2"))

	logger := OnceEvery(time.Hour, throttle.MatchAttrs("tenant"))

	// Send both logs twice; this should cause each to be throttled
	// independently.
	for _, ctx := range []context.Context{ctx1, ctx1, ctx2, ctx2} {
		logger.InfoContext(ctx, "message")
	}

	numLogs := bytes.Count(buf.Bytes(), []byte("\n"))
	if numLogs != 2 {
		t.Errorf("numLogs = %d, want 2 (one per tenant).\nOutput: %s", numLogs, buf.String())
	}
}
