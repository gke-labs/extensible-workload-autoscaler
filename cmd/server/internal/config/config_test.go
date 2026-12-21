package config

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
		{name: "valid_event_retention", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\neventRetention: \"43200s\"\n"},
		{name: "zero_event_retention", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\neventRetention: \"0s\"\n", wantErr: true},
		{name: "negative_event_retention", data: "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\neventRetention: \"-5s\"\n", wantErr: true},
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

func TestValidatePersistence(t *testing.T) {
	base := "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n"
	validCommon := "  numShards: 64\n  checkpointInterval: \"120s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"604800s\"\n"

	for _, tc := range []struct {
		name    string
		pers    string
		wantErr bool
	}{
		{
			name: "filesystem_valid",
			pers: "persistence:\n" + validCommon + "  filesystem:\n    path: \"/var/lib/xas\"\n",
		},
		{
			name: "gcs_valid",
			pers: "persistence:\n" + validCommon + "  gcs:\n    bucket: \"my-bucket\"\n    prefix: \"xas/prod\"\n",
		},
		{
			name: "gcs_valid_http_endpoint",
			pers: "persistence:\n" + validCommon + "  gcs:\n    bucket: \"my-bucket\"\n    endpoint: \"http://fake-gcs-server:4443\"\n",
		},
		{
			name: "gcs_valid_https_endpoint",
			pers: "persistence:\n" + validCommon + "  gcs:\n    bucket: \"my-bucket\"\n    endpoint: \"https://storage.googleapis.com\"\n",
		},
		{
			name: "num_shards_min_boundary",
			pers: "persistence:\n  numShards: 1\n  checkpointInterval: \"120s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
		},
		{
			name: "num_shards_max_boundary",
			pers: "persistence:\n  numShards: 1024\n  checkpointInterval: \"120s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
		},
		{
			name:    "missing_backend",
			pers:    "persistence:\n" + validCommon,
			wantErr: true,
		},
		{
			name:    "filesystem_missing_path",
			pers:    "persistence:\n" + validCommon + "  filesystem: {}\n",
			wantErr: true,
		},
		{
			name:    "num_shards_zero",
			pers:    "persistence:\n  numShards: 0\n  checkpointInterval: \"120s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "num_shards_too_large",
			pers:    "persistence:\n  numShards: 1025\n  checkpointInterval: \"120s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "missing_checkpoint_interval",
			pers:    "persistence:\n  numShards: 16\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "zero_checkpoint_interval",
			pers:    "persistence:\n  numShards: 16\n  checkpointInterval: \"0s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "negative_checkpoint_interval",
			pers:    "persistence:\n  numShards: 16\n  checkpointInterval: \"-5s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "missing_orphan_retention",
			pers:    "persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "zero_orphan_retention",
			pers:    "persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n  orphanRetention: \"0s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "negative_orphan_retention",
			pers:    "persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n  orphanRetention: \"-1s\"\n  histogramIdleRetention: \"604800s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "missing_histogram_idle_retention",
			pers:    "persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n  orphanRetention: \"3600s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "zero_histogram_idle_retention",
			pers:    "persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"0s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "negative_histogram_idle_retention",
			pers:    "persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"-1s\"\n  filesystem:\n    path: \"/tmp\"\n",
			wantErr: true,
		},
		{
			name:    "gcs_missing_bucket",
			pers:    "persistence:\n" + validCommon + "  gcs:\n    prefix: \"xas/prod\"\n",
			wantErr: true,
		},
		{
			name:    "gcs_invalid_endpoint_scheme",
			pers:    "persistence:\n" + validCommon + "  gcs:\n    bucket: \"my-bucket\"\n    endpoint: \"ftp://example.com\"\n",
			wantErr: true,
		},
		{
			name:    "gcs_invalid_endpoint_no_host",
			pers:    "persistence:\n" + validCommon + "  gcs:\n    bucket: \"my-bucket\"\n    endpoint: \"http://\"\n",
			wantErr: true,
		},
		{
			name:    "gcs_invalid_endpoint_not_a_url",
			pers:    "persistence:\n" + validCommon + "  gcs:\n    bucket: \"my-bucket\"\n    endpoint: \"not-a-url\"\n",
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := configfile.Parse([]byte(base+tc.pers), validate)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("Parse() error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

func TestPersistenceGettersSurviveReloadRemoval(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	withPers := "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n" +
		"persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n" +
		"  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"172800s\"\n" +
		"  filesystem:\n    path: \"/tmp/xas\"\n"
	if err := os.WriteFile(path, []byte(withPers), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got := p.CheckpointInterval(); got != 2*time.Minute {
		t.Fatalf("CheckpointInterval() = %v, want 2m", got)
	}

	// Reload with updated reloadable values.
	updated := strings.ReplaceAll(withPers, "120s", "300s")
	if err := os.WriteFile(path, []byte(updated), 0o600); err != nil {
		t.Fatal(err)
	}
	p.Reload()
	if got := p.CheckpointInterval(); got != 5*time.Minute {
		t.Errorf("CheckpointInterval() after update = %v, want 5m", got)
	}

	// Reload removing persistence section: cached values must be retained so
	// running goroutines never observe 0 intervals or 0 retention.
	withoutPers := "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n"
	if err := os.WriteFile(path, []byte(withoutPers), 0o600); err != nil {
		t.Fatal(err)
	}
	p.Reload()
	if got := p.CheckpointInterval(); got != 5*time.Minute {
		t.Errorf("CheckpointInterval() after removal = %v, want 5m", got)
	}
	if got := p.OrphanRetention(); got != time.Hour {
		t.Errorf("OrphanRetention() after removal = %v, want 1h", got)
	}
	if got := p.HistogramIdleRetention(); got != 48*time.Hour {
		t.Errorf("HistogramIdleRetention() after removal = %v, want 48h", got)
	}
}

func TestPersistenceGettersDoNotAllocate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	withPers := "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n" +
		"persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n" +
		"  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"172800s\"\n" +
		"  filesystem:\n    path: \"/tmp/xas\"\n"
	if err := os.WriteFile(path, []byte(withPers), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = p.CheckpointInterval()
		_ = p.OrphanRetention()
		_ = p.HistogramIdleRetention()
		_ = p.EventRetention()
	}); allocs != 0 {
		t.Errorf("Hot-path persistence getters allocate %v times, want 0", allocs)
	}
}

func TestEventRetentionReload(t *testing.T) {
	base := "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n"
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(base), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got := p.EventRetention(); got != 0 {
		t.Errorf("EventRetention() unset = %v, want 0", got)
	}

	if err := os.WriteFile(path, []byte(base+"eventRetention: \"21600s\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p.Reload()
	if got := p.EventRetention(); got != 6*time.Hour {
		t.Errorf("EventRetention() after reload = %v, want 6h", got)
	}

	if err := os.WriteFile(path, []byte(base), 0o600); err != nil {
		t.Fatal(err)
	}
	p.Reload()
	if got := p.EventRetention(); got != 0 {
		t.Errorf("EventRetention() after clearing = %v, want 0", got)
	}
}

func TestPersistenceReloadEdgeCases(t *testing.T) {
	base := "logLevel: \"INFO\"\ngrpcPort: 8080\nmetricsPort: 9090\ncalculateInterval: \"10s\"\n"

	t.Run("enabling_persistence_on_reload_keeps_getters_zero", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(base), 0o600); err != nil {
			t.Fatal(err)
		}
		p, err := Load(path)
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		withPers := base + "persistence:\n  numShards: 16\n  checkpointInterval: \"60s\"\n" +
			"  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"172800s\"\n" +
			"  filesystem:\n    path: \"/tmp/xas\"\n"
		if err := os.WriteFile(path, []byte(withPers), 0o600); err != nil {
			t.Fatal(err)
		}
		p.Reload()
		if got := p.CheckpointInterval(); got != 0 {
			t.Errorf("CheckpointInterval() = %v, want 0", got)
		}
		if got := p.OrphanRetention(); got != 0 {
			t.Errorf("OrphanRetention() = %v, want 0", got)
		}
		if got := p.HistogramIdleRetention(); got != 0 {
			t.Errorf("HistogramIdleRetention() = %v, want 0", got)
		}
	})

	t.Run("changing_startup_fields_still_applies_reloadable_updates", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		initial := base + "persistence:\n  numShards: 16\n  checkpointInterval: \"60s\"\n" +
			"  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"172800s\"\n" +
			"  filesystem:\n    path: \"/tmp/xas\"\n"
		if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
			t.Fatal(err)
		}
		p, err := Load(path)
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		changed := base + "persistence:\n  numShards: 32\n  checkpointInterval: \"90s\"\n" +
			"  orphanRetention: \"7200s\"\n  histogramIdleRetention: \"86400s\"\n" +
			"  gcs:\n    bucket: \"other\"\n"
		if err := os.WriteFile(path, []byte(changed), 0o600); err != nil {
			t.Fatal(err)
		}
		p.Reload()
		if got := p.CheckpointInterval(); got != 90*time.Second {
			t.Errorf("CheckpointInterval() = %v, want 90s", got)
		}
		if got := p.OrphanRetention(); got != 2*time.Hour {
			t.Errorf("OrphanRetention() = %v, want 2h", got)
		}
		if got := p.HistogramIdleRetention(); got != 24*time.Hour {
			t.Errorf("HistogramIdleRetention() = %v, want 24h", got)
		}
	})

	t.Run("concurrent_reload_and_getters_race_free", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		cfgA := base + "persistence:\n  numShards: 16\n  checkpointInterval: \"60s\"\n" +
			"  orphanRetention: \"3600s\"\n  histogramIdleRetention: \"172800s\"\n" +
			"  filesystem:\n    path: \"/tmp/xas\"\n"
		cfgB := base + "persistence:\n  numShards: 16\n  checkpointInterval: \"120s\"\n" +
			"  orphanRetention: \"7200s\"\n  histogramIdleRetention: \"86400s\"\n" +
			"  filesystem:\n    path: \"/tmp/xas\"\n"
		if err := os.WriteFile(path, []byte(cfgA), 0o600); err != nil {
			t.Fatal(err)
		}
		p, err := Load(path)
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}

		var wg sync.WaitGroup
		wg.Go(func() {
			for i := range 20 {
				content := cfgA
				if i%2 == 1 {
					content = cfgB
				}
				if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
					t.Errorf("WriteFile() error = %v", err)
					return
				}
				p.Reload()
			}
		})
		for range 4 {
			wg.Go(func() {
				for range 100 {
					ci := p.CheckpointInterval()
					if ci != 60*time.Second && ci != 120*time.Second {
						t.Errorf("CheckpointInterval() = %v, want 60s or 120s", ci)
					}
					_ = p.OrphanRetention()
					_ = p.HistogramIdleRetention()
				}
			})
		}
		wg.Wait()
	})
}
