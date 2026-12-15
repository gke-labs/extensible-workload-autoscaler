// Package config holds the configuration of the core node metrics provider: its validation
// and the getters of the reloadable fields.
//
// Every field is required: the config file is the whole configuration, with
// no defaults in the code. Consumers depend on small interfaces they define
// themselves that Provider satisfies: a value read through a getter on each
// use picks up reloads. The values read once at startup, from Current, don't.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-node-metrics-provider/internal/config/configpb"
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
	if !cfg.HasReconcileInterval() {
		errs = append(errs, errors.New("reconcile_interval: required"))
	} else if err := configfile.CheckPositiveDuration(cfg.GetReconcileInterval()); err != nil {
		errs = append(errs, fmt.Errorf("reconcile_interval: %w", err))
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

func (p *Provider) ReconcileInterval() time.Duration {
	return p.Current().GetReconcileInterval().AsDuration()
}
