// Package config holds the configuration of the core cluster metrics provider: its validation
// and the getters of the reloadable fields.
//
// Every field except the explicitly optional ones (kubeconfig, metrics_port)
// is required: the config file is the whole configuration, with no defaults in
// the code. Consumers depend on small interfaces they define themselves that
// Provider satisfies: a value read through a getter on each use picks up
// reloads. The values read once at startup, from Current, don't.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/config/configpb"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/configfile"
)

// Provider holds the current configuration, re-read from its file by Run. It
// is safe for concurrent use.
type Provider struct {
	*configfile.File[*configpb.Config]
}

// Load reads the configuration from path.
func Load(path string) (*Provider, error) {
	f, err := configfile.Load(path, validate)
	if err != nil {
		return nil, err
	}
	return &Provider{f}, nil
}

func validate(cfg *configpb.Config) error {
	var errs []error
	if cfg.GetServerAddress() == "" {
		errs = append(errs, errors.New("server_address: required"))
	}
	if cfg.GetClusterName() == "" {
		errs = append(errs, errors.New("cluster_name: required"))
	}
	switch cfg.GetLogLevel() {
	case configpb.LogLevel_DEBUG, configpb.LogLevel_INFO, configpb.LogLevel_WARN, configpb.LogLevel_ERROR:
	case configpb.LogLevel_LOG_LEVEL_UNSPECIFIED:
		errs = append(errs, errors.New("log_level: required"))
	default:
		// Enums are open: an unknown number parses.
		errs = append(errs, fmt.Errorf("log_level: unknown level %d", cfg.GetLogLevel()))
	}
	if cfg.HasKubeconfig() && cfg.GetKubeconfig() == "" {
		errs = append(errs, errors.New("kubeconfig: must not be empty if set"))
	}
	if !cfg.HasPolicySyncInterval() {
		errs = append(errs, errors.New("policy_sync_interval: required"))
	} else if err := configfile.CheckPositiveDuration(cfg.GetPolicySyncInterval()); err != nil {
		errs = append(errs, fmt.Errorf("policy_sync_interval: %w", err))
	}
	if !cfg.HasReconciliationDelay() {
		errs = append(errs, errors.New("reconciliation_delay: required"))
	} else {
		d := cfg.GetReconciliationDelay()
		if err := d.CheckValid(); err != nil {
			errs = append(errs, fmt.Errorf("reconciliation_delay: %w", err))
		} else if d.AsDuration() < 0 {
			errs = append(errs, errors.New("reconciliation_delay: must not be negative"))
		}
	}
	if !cfg.HasMaxHttpResponseSize() {
		errs = append(errs, errors.New("max_http_response_size: required"))
	} else if cfg.GetMaxHttpResponseSize() <= 0 {
		errs = append(errs, errors.New("max_http_response_size: must be positive"))
	}
	if cfg.HasMetricsPort() {
		if p := cfg.GetMetricsPort(); p < 1 || p > 65535 {
			errs = append(errs, fmt.Errorf("metrics_port: %d is not a valid port", p))
		}
	}
	return errors.Join(errs...)
}

// Level returns the minimum level of the logs. Provider is a slog.Leveler:
// the logger calls Level for each log, so a reloaded level takes effect. It
// must not allocate.
func (p *Provider) Level() slog.Level {
	switch l := p.Current().GetLogLevel(); l {
	case configpb.LogLevel_DEBUG:
		return slog.LevelDebug
	case configpb.LogLevel_INFO:
		return slog.LevelInfo
	case configpb.LogLevel_WARN:
		return slog.LevelWarn
	case configpb.LogLevel_ERROR:
		return slog.LevelError
	default:
		// Unreachable: validate rejects the other values, at startup and on
		// reload. A level missing above is a bug.
		panic(fmt.Sprintf("unhandled log level %v", l))
	}
}

func (p *Provider) PolicySyncInterval() time.Duration {
	return p.Current().GetPolicySyncInterval().AsDuration()
}

func (p *Provider) ReconciliationDelay() time.Duration {
	return p.Current().GetReconciliationDelay().AsDuration()
}
