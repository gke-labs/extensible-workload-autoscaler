package logging

import (
	"log/slog"
	"os"
)

// Setup configures the default slog logger to output JSON in a format to standard output.
func Setup(debug bool) {
	level := slog.LevelInfo
	if debug {
		level = slog.LevelDebug
	}
	SetupLevel(level)
}

// SetupLevel is like Setup with a minimum level. The handler calls
// level.Level() for each log, so a level that changes at runtime takes effect.
func SetupLevel(level slog.Leveler) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)
}
