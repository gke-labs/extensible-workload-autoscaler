package config

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/config/configpb"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/configfile"
)

const validConfigYAML = `serverAddress: "xas-server:80"
clusterName: "default"
logLevel: "INFO"
policySyncInterval: "5s"
reconciliationDelay: "5s"
maxHttpResponseSize: 5242880
`

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		wantErr bool
	}{
		{name: "complete", data: validConfigYAML},
		{name: "complete_with_metrics_port", data: validConfigYAML + "metricsPort: 8200\n"},
		{name: "zero_reconciliation_delay", data: strings.ReplaceAll(validConfigYAML, `reconciliationDelay: "5s"`, `reconciliationDelay: "0s"`)},
		{name: "complete_as_json", data: `{"server_address": "xas-server:80", "cluster_name": "default", "log_level": "INFO", "policy_sync_interval": "5s", "reconciliation_delay": "5s", "max_http_response_size": 5242880, "metrics_port": 8200}`},
		{name: "unknown_field", data: validConfigYAML + "nope: 1\n"},
		{name: "empty", data: "", wantErr: true},
		{name: "missing_server_address", data: strings.ReplaceAll(validConfigYAML, "serverAddress: \"xas-server:80\"\n", ""), wantErr: true},
		{name: "empty_server_address", data: strings.ReplaceAll(validConfigYAML, `"xas-server:80"`, `""`), wantErr: true},
		{name: "missing_cluster_name", data: strings.ReplaceAll(validConfigYAML, "clusterName: \"default\"\n", ""), wantErr: true},
		{name: "empty_cluster_name", data: strings.ReplaceAll(validConfigYAML, `"default"`, `""`), wantErr: true},
		{name: "missing_log_level", data: strings.ReplaceAll(validConfigYAML, "logLevel: \"INFO\"\n", ""), wantErr: true},
		{name: "empty_log_level", data: strings.ReplaceAll(validConfigYAML, `"INFO"`, `""`), wantErr: true},
		{name: "bad_log_level", data: strings.ReplaceAll(validConfigYAML, `"INFO"`, `"LOUD"`), wantErr: true},
		{name: "lowercase_log_level", data: strings.ReplaceAll(validConfigYAML, `"INFO"`, `"debug"`), wantErr: true},
		{name: "unknown_log_level_number", data: strings.ReplaceAll(validConfigYAML, `"INFO"`, `7`), wantErr: true},
		{name: "log_level_number", data: strings.ReplaceAll(validConfigYAML, `"INFO"`, `1`)},
		{name: "with_kubeconfig", data: validConfigYAML + "kubeconfig: \"kubeconfig.yaml\"\n"},
		{name: "empty_kubeconfig", data: validConfigYAML + "kubeconfig: \"\"\n", wantErr: true},
		{name: "missing_policy_sync_interval", data: strings.ReplaceAll(validConfigYAML, "policySyncInterval: \"5s\"\n", ""), wantErr: true},
		{name: "zero_policy_sync_interval", data: strings.ReplaceAll(validConfigYAML, `policySyncInterval: "5s"`, `policySyncInterval: "0s"`), wantErr: true},
		{name: "negative_policy_sync_interval", data: strings.ReplaceAll(validConfigYAML, `policySyncInterval: "5s"`, `policySyncInterval: "-1s"`), wantErr: true},
		{name: "missing_reconciliation_delay", data: strings.ReplaceAll(validConfigYAML, "reconciliationDelay: \"5s\"\n", ""), wantErr: true},
		{name: "negative_reconciliation_delay", data: strings.ReplaceAll(validConfigYAML, `reconciliationDelay: "5s"`, `reconciliationDelay: "-1s"`), wantErr: true},
		{name: "missing_max_http_response_size", data: strings.ReplaceAll(validConfigYAML, "maxHttpResponseSize: 5242880\n", ""), wantErr: true},
		{name: "zero_max_http_response_size", data: strings.ReplaceAll(validConfigYAML, "maxHttpResponseSize: 5242880", "maxHttpResponseSize: 0"), wantErr: true},
		{name: "negative_max_http_response_size", data: strings.ReplaceAll(validConfigYAML, "maxHttpResponseSize: 5242880", "maxHttpResponseSize: -1"), wantErr: true},
		{name: "zero_metrics_port", data: validConfigYAML + "metricsPort: 0\n", wantErr: true},
		{name: "negative_metrics_port", data: validConfigYAML + "metricsPort: -1\n", wantErr: true},
		{name: "out_of_range_metrics_port", data: validConfigYAML + "metricsPort: 70000\n", wantErr: true},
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
	if err := os.WriteFile(path, []byte(validConfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := Load(path)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if got := p.PolicySyncInterval(); got != 5*time.Second {
		t.Errorf("PolicySyncInterval() = %v, want 5s", got)
	}
	if got := p.ReconciliationDelay(); got != 5*time.Second {
		t.Errorf("ReconciliationDelay() = %v, want 5s", got)
	}
	if got := p.Level(); got != slog.LevelInfo {
		t.Errorf("Level() = %v, want info", got)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: p}))
	logger.Debug("before the reload")

	reloaded := `serverAddress: "xas-server:80"
clusterName: "default"
logLevel: "DEBUG"
policySyncInterval: "20s"
reconciliationDelay: "10s"
maxHttpResponseSize: 5242880
`
	if err := os.WriteFile(path, []byte(reloaded), 0o600); err != nil {
		t.Fatal(err)
	}
	p.Reload()
	if got := p.PolicySyncInterval(); got != 20*time.Second {
		t.Errorf("PolicySyncInterval() = %v, want 20s", got)
	}
	if got := p.ReconciliationDelay(); got != 10*time.Second {
		t.Errorf("ReconciliationDelay() = %v, want 10s", got)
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
			if err := os.WriteFile(path, []byte(strings.ReplaceAll(validConfigYAML, "INFO", name)), 0o600); err != nil {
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
	if err := os.WriteFile(path, []byte(validConfigYAML), 0o600); err != nil {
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
