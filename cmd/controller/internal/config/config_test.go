package config

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/controller/internal/config/configpb"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/configfile"
)

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		wantErr bool
	}{
		{name: "complete", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\n"},
		{name: "complete as json", data: `{"server_address": "xas-server:80", "cluster_name": "default", "log_level": "INFO", "poll_interval": "10s"}`},
		{name: "unknown field", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\nnope: 1\n"},
		{name: "empty", data: "", wantErr: true},
		{name: "missing server_address", data: "clusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\n", wantErr: true},
		{name: "empty server_address", data: "serverAddress: \"\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\n", wantErr: true},
		{name: "missing cluster_name", data: "serverAddress: \"xas-server:80\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\n", wantErr: true},
		{name: "empty cluster_name", data: "serverAddress: \"xas-server:80\"\nclusterName: \"\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\n", wantErr: true},
		{name: "missing log_level", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\npollInterval: \"10s\"\n", wantErr: true},
		{name: "empty log_level", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"\"\npollInterval: \"10s\"\n", wantErr: true},
		{name: "bad log_level", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"LOUD\"\npollInterval: \"10s\"\n", wantErr: true},
		{name: "lowercase log_level", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"debug\"\npollInterval: \"10s\"\n", wantErr: true},
		{name: "unknown log_level number", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: 7\npollInterval: \"10s\"\n", wantErr: true},
		{name: "log_level number", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: 1\npollInterval: \"10s\"\n"},
		{name: "with kubeconfig", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\nkubeconfig: \"kubeconfig.yaml\"\n"},
		{name: "empty kubeconfig", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\nkubeconfig: \"\"\n", wantErr: true},
		{name: "missing poll_interval", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\n", wantErr: true},
		{name: "zero poll_interval", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"0s\"\n", wantErr: true},
		{name: "negative poll_interval", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"-1s\"\n", wantErr: true},
		{name: "complete webhook", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\nwebhook:\n  bindAddress: \":9443\"\n  certFile: \"tls.crt\"\n  keyFile: \"tls.key\"\n"},
		{name: "webhook missing bind_address", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\nwebhook:\n  certFile: \"tls.crt\"\n  keyFile: \"tls.key\"\n", wantErr: true},
		{name: "webhook missing cert_file", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\nwebhook:\n  bindAddress: \":9443\"\n  keyFile: \"tls.key\"\n", wantErr: true},
		{name: "webhook missing key_file", data: "serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\nwebhook:\n  bindAddress: \":9443\"\n  certFile: \"tls.crt\"\n", wantErr: true},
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
	if err := os.WriteFile(path, []byte("serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := Load(path)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if got := p.PollInterval(); got != 10*time.Second {
		t.Errorf("PollInterval() = %v, want 10s", got)
	}
	if got := p.Level(); got != slog.LevelInfo {
		t.Errorf("Level() = %v, want info", got)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: p}))
	logger.Debug("before the reload")

	if err := os.WriteFile(path, []byte("serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"DEBUG\"\npollInterval: \"20s\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p.Reload()
	if got := p.PollInterval(); got != 20*time.Second {
		t.Errorf("PollInterval() = %v, want 20s", got)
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
			if err := os.WriteFile(path, []byte(strings.ReplaceAll("serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"NAME\"\npollInterval: \"10s\"\n", "NAME", name)), 0o600); err != nil {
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
	if err := os.WriteFile(path, []byte("serverAddress: \"xas-server:80\"\nclusterName: \"default\"\nlogLevel: \"INFO\"\npollInterval: \"10s\"\n"), 0o600); err != nil {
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
