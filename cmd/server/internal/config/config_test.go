package config

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/config/configpb"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/configfile"
)

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		wantErr bool
	}{
		{name: "complete", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n"},
		{name: "complete as json", data: `{"log_level": "INFO", "grpc_port": 8080, "metrics_port": 9090, "calculate_interval": "10s"}`},
		{name: "unknown field", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\nnope: 1\n"},
		{name: "empty", data: "", wantErr: true},
		{name: "missing log_level", data: "grpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "empty log_level", data: "logLevel: \"\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "bad log_level", data: "logLevel: \"LOUD\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "lowercase log_level", data: "logLevel: \"debug\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "unknown log_level number", data: "logLevel: 7\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "log_level number", data: "logLevel: 1\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n"},
		{name: "missing grpc_port", data: "logLevel: \"INFO\"\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "zero grpc_port", data: "logLevel: \"INFO\"\ngrpcPort: 0\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "too large grpc_port", data: "logLevel: \"INFO\"\ngrpcPort: 65536\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "missing metrics_port", data: "logLevel: \"INFO\"\ngrpcPort: 8080\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "zero metrics_port", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 0\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "too large metrics_port", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 65536\ncalculateInterval: \"10s\"\n", wantErr: true},
		{name: "missing calculate_interval", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\n", wantErr: true},
		{name: "zero calculate_interval", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"0s\"\n", wantErr: true},
		{name: "negative calculate_interval", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"-1s\"\n", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := configfile.Parse([]byte(tc.data), validate)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("Parse() error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

func TestGettersFollowReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := Load(path)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if got := p.CalculateInterval(); got != 10*time.Second {
		t.Errorf("CalculateInterval() = %v, want 10s", got)
	}
	if got := p.Level(); got != slog.LevelInfo {
		t.Errorf("Level() = %v, want info", got)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: p}))
	logger.Debug("before the reload")

	if err := os.WriteFile(path, []byte("logLevel: \"DEBUG\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"20s\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p.Reload()
	if got := p.CalculateInterval(); got != 20*time.Second {
		t.Errorf("CalculateInterval() = %v, want 20s", got)
	}
	if got := p.Level(); got != slog.LevelDebug {
		t.Errorf("Level() = %v, want debug", got)
	}
	logger.Debug("after the reload")
	if got := logs.String(); strings.Contains(got, "before the reload") || !strings.Contains(got, "after the reload") {
		t.Errorf("Logs = %q, want only the debug log after the reload", got)
	}
}

// TestLevelHandlesEveryLogLevel checks that every LogLevel but the
// unspecified one is accepted by validate and handled by Level, which panics
// on the levels it doesn't handle.
func TestLevelHandlesEveryLogLevel(t *testing.T) {
	for name, n := range configpb.LogLevel_value {
		if configpb.LogLevel(n) == configpb.LogLevel_LOG_LEVEL_UNSPECIFIED {
			continue
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(strings.ReplaceAll("logLevel: \"NAME\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n", "NAME", name)), 0o600); err != nil {
				t.Fatal(err)
			}
			p, err := Load(path)
			if err != nil {
				t.Fatalf("Load() = %v", err)
			}
			p.Level()
		})
	}
}

// TestLevelDoesNotAllocate checks that Level, called for each log, doesn't
// allocate.
func TestLevelDoesNotAllocate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := Load(path)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if allocs := testing.AllocsPerRun(100, func() { p.Level() }); allocs != 0 {
		t.Errorf("Level() allocates %v times, want 0", allocs)
	}
}
