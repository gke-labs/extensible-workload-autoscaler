// Package config holds the configuration of the xAS Server: its validation
// and the getters of the reloadable fields.
//
// Core server fields are required; the config file is the whole configuration.
// The optional persistence block enables durable checkpoints when present (with
// optional gcs.prefix and gcs.endpoint fields), and optional event_retention
// overrides the 24h default pod lifecycle event retention window. Consumers
// depend on small interfaces they define themselves that Provider satisfies: a
// value read through a getter on each use picks up reloads. The values read
// once at startup, from Current, don't.
package config

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/config/configpb"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/configfile"
)

const maxNumShards = 1024

// persistenceReloadable caches the last valid reloadable persistence values so
// removing persistence on a live config reload never returns zero intervals or
// wipes hydrated orphans.
type persistenceReloadable struct {
	checkpointInterval     time.Duration
	orphanRetention        time.Duration
	histogramIdleRetention time.Duration
}

// Provider holds the current configuration, re-read from its file by Run. It
// is safe for concurrent use.
type Provider struct {
	*configfile.File[*configpb.Config]

	initialPers *configpb.Persistence

	lastCfg  atomic.Pointer[configpb.Config]
	lastPers atomic.Pointer[persistenceReloadable]

	mu sync.Mutex
}

// Load reads the configuration from path.
func Load(path string) (*Provider, error) {
	f, err := configfile.Load(path, validate)
	if err != nil {
		return nil, err
	}
	p := &Provider{File: f}
	if cur := f.Current(); cur.HasPersistence() {
		p.initialPers = proto.CloneOf(cur.GetPersistence())
	}
	p.syncPersistenceCache()
	return p, nil
}

func validate(cfg *configpb.Config) error {
	var errs []error
	switch cfg.GetLogLevel() {
	case configpb.LogLevel_DEBUG, configpb.LogLevel_INFO, configpb.LogLevel_WARN, configpb.LogLevel_ERROR:
	case configpb.LogLevel_LOG_LEVEL_UNSPECIFIED:
		errs = append(errs, errors.New("log_level: required"))
	default:
		// Enums are open: an unknown number parses.
		errs = append(errs, fmt.Errorf("log_level: unknown level %d", cfg.GetLogLevel()))
	}
	if !cfg.HasGrpcPort() {
		errs = append(errs, errors.New("grpc_port: required"))
	} else if p := cfg.GetGrpcPort(); p < 1 || p > 65535 {
		errs = append(errs, fmt.Errorf("grpc_port: %d is not a valid port", p))
	}
	if !cfg.HasMetricsPort() {
		errs = append(errs, errors.New("metrics_port: required"))
	} else if p := cfg.GetMetricsPort(); p < 1 || p > 65535 {
		errs = append(errs, fmt.Errorf("metrics_port: %d is not a valid port", p))
	}
	if !cfg.HasCalculateInterval() {
		errs = append(errs, errors.New("calculate_interval: required"))
	} else if err := configfile.CheckPositiveDuration(cfg.GetCalculateInterval()); err != nil {
		errs = append(errs, fmt.Errorf("calculate_interval: %w", err))
	}
	if cfg.HasPersistence() {
		errs = append(errs, validatePersistence(cfg.GetPersistence())...)
	}
	if cfg.HasEventRetention() {
		if err := configfile.CheckPositiveDuration(cfg.GetEventRetention()); err != nil {
			errs = append(errs, fmt.Errorf("event_retention: %w", err))
		}
	}
	return errors.Join(errs...)
}

func validatePersistence(p *configpb.Persistence) []error {
	var errs []error
	if !p.HasNumShards() || p.GetNumShards() < 1 || p.GetNumShards() > maxNumShards {
		errs = append(errs, fmt.Errorf("persistence.num_shards: must be between 1 and %d", maxNumShards))
	}
	if !p.HasCheckpointInterval() {
		errs = append(errs, errors.New("persistence.checkpoint_interval: required"))
	} else if err := configfile.CheckPositiveDuration(p.GetCheckpointInterval()); err != nil {
		errs = append(errs, fmt.Errorf("persistence.checkpoint_interval: %w", err))
	}
	if !p.HasOrphanRetention() {
		errs = append(errs, errors.New("persistence.orphan_retention: required"))
	} else if err := configfile.CheckPositiveDuration(p.GetOrphanRetention()); err != nil {
		errs = append(errs, fmt.Errorf("persistence.orphan_retention: %w", err))
	}
	if !p.HasHistogramIdleRetention() {
		errs = append(errs, errors.New("persistence.histogram_idle_retention: required"))
	} else if err := configfile.CheckPositiveDuration(p.GetHistogramIdleRetention()); err != nil {
		errs = append(errs, fmt.Errorf("persistence.histogram_idle_retention: %w", err))
	}

	switch p.WhichBackend() {
	case configpb.Persistence_Filesystem_case:
		if p.GetFilesystem().GetPath() == "" {
			errs = append(errs, errors.New("persistence.filesystem.path: required"))
		}
	case configpb.Persistence_Gcs_case:
		if p.GetGcs().GetBucket() == "" {
			errs = append(errs, errors.New("persistence.gcs.bucket: required"))
		}
		if ep := p.GetGcs().GetEndpoint(); ep != "" {
			u, err := url.Parse(ep)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				errs = append(errs, fmt.Errorf("persistence.gcs.endpoint: must be an http or https URL with host, got %q", ep))
			}
		}
	default:
		errs = append(errs, errors.New("persistence.backend: one of filesystem or gcs is required"))
	}
	return errs
}

// Run re-reads the configuration file every interval until ctx is done.
func (p *Provider) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			p.Reload()
		case <-ctx.Done():
			return
		}
	}
}

// Reload re-reads the configuration file and updates the persistence cache
// immediately so warnings about ignored startup-only changes are logged even
// when persistence was disabled at startup.
func (p *Provider) Reload() {
	p.File.Reload()
	p.syncPersistenceCache()
}

// syncPersistenceCache returns the latest valid reloadable persistence
// settings with a lock-free, zero-allocation fast path when the underlying
// Config pointer has not changed. On reload, it updates the cache and logs a
// warning once if persistence was added, removed, or startup-only fields changed.
func (p *Provider) syncPersistenceCache() *persistenceReloadable {
	cur := p.Current()
	if cur == p.lastCfg.Load() {
		return p.lastPers.Load()
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	cur = p.Current()
	if cur == p.lastCfg.Load() {
		return p.lastPers.Load()
	}

	if cur.HasPersistence() {
		pc := cur.GetPersistence()
		if p.initialPers == nil {
			slog.Warn("Ignoring persistence enabled on config reload; restart required")
			p.lastCfg.Store(cur)
			return nil
		}
		if startupPersistenceChanged(p.initialPers, pc) {
			slog.Warn("Ignoring changes to startup-only persistence fields (num_shards, backend) on config reload; restart required")
		}
		next := &persistenceReloadable{
			checkpointInterval:     pc.GetCheckpointInterval().AsDuration(),
			orphanRetention:        pc.GetOrphanRetention().AsDuration(),
			histogramIdleRetention: pc.GetHistogramIdleRetention().AsDuration(),
		}
		p.lastPers.Store(next)
		p.lastCfg.Store(cur)
		return next
	}

	if p.initialPers != nil {
		slog.Warn("Ignoring removal of persistence on config reload; retaining last valid persistence settings until restart")
	}
	p.lastCfg.Store(cur)
	return p.lastPers.Load()
}

func startupPersistenceChanged(a, b *configpb.Persistence) bool {
	if a.GetNumShards() != b.GetNumShards() || a.WhichBackend() != b.WhichBackend() {
		return true
	}
	switch a.WhichBackend() {
	case configpb.Persistence_Filesystem_case:
		return !proto.Equal(a.GetFilesystem(), b.GetFilesystem())
	case configpb.Persistence_Gcs_case:
		return !proto.Equal(a.GetGcs(), b.GetGcs())
	}
	return false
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

func (p *Provider) CalculateInterval() time.Duration {
	return p.Current().GetCalculateInterval().AsDuration()
}

// CheckpointInterval returns the reloadable flush interval, retaining the last
// valid value if persistence was removed from the reloaded config.
func (p *Provider) CheckpointInterval() time.Duration {
	if pr := p.syncPersistenceCache(); pr != nil {
		return pr.checkpointInterval
	}
	return 0
}

// OrphanRetention returns the reloadable orphan hydrated state retention window.
func (p *Provider) OrphanRetention() time.Duration {
	if pr := p.syncPersistenceCache(); pr != nil {
		return pr.orphanRetention
	}
	return 0
}

// HistogramIdleRetention returns the reloadable upper-bound idle retention for
// durable decaying histograms.
func (p *Provider) HistogramIdleRetention() time.Duration {
	if pr := p.syncPersistenceCache(); pr != nil {
		return pr.histogramIdleRetention
	}
	return 0
}

// EventRetention returns the reloadable retention window for pod lifecycle
// events, or 0 when unset (consumers apply their default).
func (p *Provider) EventRetention() time.Duration {
	if cur := p.Current(); cur.HasEventRetention() {
		return cur.GetEventRetention().AsDuration()
	}
	return 0
}
