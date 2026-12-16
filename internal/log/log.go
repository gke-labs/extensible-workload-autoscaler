// Package log implements structured logging for xAS components.
package log

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"golang.org/x/time/rate"
	"k8s.io/klog/v2"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
)

// InitOptions contains configuration for the logger.
type InitOptions struct {
	level       slog.Leveler
	rateLimiter *rate.Limiter
	writer      io.Writer
}

// InitOption is a function that configures Options.
type InitOption func(*InitOptions)

// WithLevel sets the minimum log level. The handler calls level.Level() for
// each log, so a level that changes at runtime takes effect.
func WithLevel(level slog.Leveler) InitOption {
	return func(opts *InitOptions) {
		opts.level = level
	}
}

// WithRateLimiter sets a rate limiter that limits the global amount of log
// entries.
func WithRateLimiter(r *rate.Limiter) InitOption {
	return func(opts *InitOptions) {
		opts.rateLimiter = r
	}
}

// WithWriter sets w as the logger's writer (instead of stdout).
func WithWriter(w io.Writer) InitOption {
	return func(opts *InitOptions) {
		opts.writer = w
	}
}

// Init configures the default slog logger to write JSON to stdout.
func Init(opts ...InitOption) {
	options := InitOptions{
		level:  slog.LevelInfo,
		writer: os.Stdout,
	}
	for _, opt := range opts {
		opt(&options)
	}

	var handler slog.Handler = slog.NewJSONHandler(options.writer, handlerOptions(options.level))
	if options.rateLimiter != nil {
		handler = throttle.NewHandler(handler, options.rateLimiter)
	}
	handler = throttle.NewCallSiteBaseHandler(handler)
	logger := slog.New(NewCtxHandler(handler))
	slog.SetDefault(logger)

	// Make sure client-go logs are logged through slog.
	klog.SetSlogLogger(logger)
}

// handlerOptions returns reasonable slog options for a given log level. It
// renames some JSON fields to commonly accepted ones, and renders durations
// properly.
func handlerOptions(level slog.Leveler) *slog.HandlerOptions {
	return &slog.HandlerOptions{
		Level: level,
		// Use 'message' instead of the default 'msg', and 'severity' instead of the default 'level'.
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			switch a.Key {
			case slog.MessageKey:
				a.Key = "message"
			case slog.LevelKey:
				a.Key = "severity"
			}

			// Durations are formatted as a string using protobuf's JSON encoding,
			// i.e. fractional seconds followed by 's'.
			if a.Value.Kind() == slog.KindDuration {
				a.Value = slog.StringValue(fmt.Sprintf("%gs", a.Value.Duration().Seconds()))
			}

			return a
		},
	}
}

// OnceEvery returns a logger that logs at most once per given duration
// at the specific call site.
//
// Example:
//
//	OnceEvery(time.Minute).Info("Logged at most once per minute")
//
//	OnceEvery(time.Minute, throttle.MatchAttrs("id")).
//	  Info("Logged at most once per minute for the same id")
func OnceEvery(d time.Duration, matchers ...throttle.Matcher) *slog.Logger {
	h := throttle.NewCallSiteHandler(slog.Default().Handler(), d, matchers...)
	return slog.New(h)
}
