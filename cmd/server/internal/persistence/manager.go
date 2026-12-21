package persistence

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/metrics"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/persistence/checkpointpb"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
)

const (
	hydrateMaxConcurrency    = 8
	checkpointMaxConcurrency = 8
	hydrateTransientRetries  = 3
	hydrateRetryBackoff      = 100 * time.Millisecond
)

// CheckpointIntervalConfig provides the reloadable flush interval to Manager.
type CheckpointIntervalConfig interface {
	CheckpointInterval() time.Duration
}

// Manager coordinates metadata validation, startup hydration, and periodic
// whole-object checkpointing across all virtual shards.
type Manager struct {
	blob      BlobStore
	memStore  *store.MemoryStore
	cfg       CheckpointIntervalConfig
	clock     clock.Clock
	numShards uint32
}

// NewManager creates a persistence Manager for memStore backed by blob.
func NewManager(blob BlobStore, memStore *store.MemoryStore, cfg CheckpointIntervalConfig, clk clock.Clock) *Manager {
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &Manager{
		blob:      blob,
		memStore:  memStore,
		cfg:       cfg,
		clock:     clk,
		numShards: memStore.NumShards(),
	}
}

// EnsureMetadata verifies <prefix>/metadata.pb matches this deployment's
// num_shards, schema_version, and hash_version, creating it on first startup.
func (m *Manager) EnsureMetadata(ctx context.Context) error {
	for range 4 {
		data, err := m.getWithRetry(ctx, metadataKey)
		if errors.Is(err, ErrNotFound) {
			meta := checkpointpb.StoreMetadata_builder{
				SchemaVersion: new(SchemaVersion),
				NumShards:     new(m.numShards),
				HashVersion:   new(HashVersion),
			}.Build()
			raw, mErr := proto.Marshal(meta)
			if mErr != nil {
				return fmt.Errorf("marshaling store metadata: %w", mErr)
			}
			putErr := m.blob.PutIfNotExists(ctx, metadataKey, raw)
			if errors.Is(putErr, ErrPreconditionFailed) {
				continue
			}
			if putErr != nil {
				return fmt.Errorf("writing store metadata: %w", putErr)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading store metadata: %w", err)
		}

		var meta checkpointpb.StoreMetadata
		if err := proto.Unmarshal(data, &meta); err != nil {
			return fmt.Errorf("unmarshaling store metadata: %w", err)
		}
		if meta.GetSchemaVersion() != SchemaVersion {
			return fmt.Errorf("incompatible store schema_version %d, want %d", meta.GetSchemaVersion(), SchemaVersion)
		}
		if meta.GetHashVersion() != HashVersion {
			return fmt.Errorf("incompatible store hash_version %d, want %d", meta.GetHashVersion(), HashVersion)
		}
		if meta.GetNumShards() != m.numShards {
			return fmt.Errorf("store num_shards mismatch: metadata has %d, config has %d", meta.GetNumShards(), m.numShards)
		}
		return nil
	}
	return errors.New("exceeded retries initializing store metadata")
}

// Hydrate loads durable virtual shard state objects across all virtual shards
// in parallel. Transient I/O errors are retried and fail hydration if
// persistent so the server never boots empty and overwrites persisted history.
func (m *Manager) Hydrate(ctx context.Context) (store.RestoreStats, error) {
	var (
		wg       sync.WaitGroup
		sem      = make(chan struct{}, hydrateMaxConcurrency)
		statsMu  sync.Mutex
		total    store.RestoreStats
		firstErr error
		errOnce  sync.Once
	)

	hCtx, cancel := context.WithCancel(ctx)
	defer cancel()

HydrateLoop:
	for id := range m.numShards {
		select {
		case <-hCtx.Done():
			break HydrateLoop
		case sem <- struct{}{}:
		}
		if hCtx.Err() != nil {
			<-sem
			break
		}
		vshardID := id
		wg.Go(func() {
			defer func() { <-sem }()

			st, err := m.hydrateShard(hCtx, vshardID)
			if err != nil {
				errOnce.Do(func() {
					firstErr = fmt.Errorf("hydrating vshard %d: %w", vshardID, err)
					cancel()
				})
				return
			}
			statsMu.Lock()
			total.Policies += st.Policies
			total.Histograms += st.Histograms
			total.Events += st.Events
			statsMu.Unlock()
		})
	}
	wg.Wait()

	if firstErr != nil {
		return store.RestoreStats{}, firstErr
	}
	if err := ctx.Err(); err != nil {
		return store.RestoreStats{}, err
	}
	metrics.RecordRecovered(total.Histograms, total.Events)
	return total, nil
}

func (m *Manager) hydrateShard(ctx context.Context, vshardID uint32) (store.RestoreStats, error) {
	key := vshardKey(vshardID)
	data, err := m.getWithRetry(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return store.RestoreStats{}, nil
	}
	if err != nil {
		return store.RestoreStats{}, fmt.Errorf("reading %q: %w", key, err)
	}

	var cp checkpointpb.VShardCheckpoint
	if err := decodeGzipProto(data, &cp); err != nil {
		return store.RestoreStats{}, fmt.Errorf("decoding %q: %w", key, err)
	}
	policies, err := protoToPolicies(&cp, vshardID)
	if err != nil {
		return store.RestoreStats{}, fmt.Errorf("parsing %q: %w", key, err)
	}
	return m.memStore.RestoreShard(vshardID, policies), nil
}

func (m *Manager) getWithRetry(ctx context.Context, key string) ([]byte, error) {
	var (
		data    []byte
		lastErr error
	)
	backoff := wait.Backoff{
		Steps:    hydrateTransientRetries,
		Duration: hydrateRetryBackoff,
		Factor:   2.0,
	}
	err := wait.ExponentialBackoffWithContext(ctx, backoff, func(ctx context.Context) (bool, error) {
		d, err := m.blob.Get(ctx, key)
		if err == nil {
			data = d
			return true, nil
		}
		if errors.Is(err, ErrNotFound) || ctx.Err() != nil {
			return false, err
		}
		lastErr = err
		return false, nil
	})
	if err != nil {
		if errors.Is(err, wait.ErrWaitTimeout) && lastErr != nil {
			return nil, lastErr
		}
		return nil, err
	}
	return data, nil
}

// RunCheckpointer runs the periodic checkpointing loop until ctx is cancelled,
// re-arming its timer after each cycle so reloaded intervals take effect.
func (m *Manager) RunCheckpointer(ctx context.Context) {
	timer := time.NewTimer(m.cfg.CheckpointInterval())
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := m.CheckpointAll(ctx); err != nil && ctx.Err() == nil {
				slog.Error("Periodic checkpoint cycle encountered errors", "error", err)
			}
			timer.Reset(m.cfg.CheckpointInterval())
		}
	}
}

// CheckpointAll flushes every dirty virtual shard in parallel with bounded
// concurrency.
func (m *Manager) CheckpointAll(ctx context.Context) error {
	var (
		wg    sync.WaitGroup
		sem   = make(chan struct{}, checkpointMaxConcurrency)
		errMu sync.Mutex
		errs  []error
	)

CheckpointLoop:
	for id := range m.numShards {
		if ctx.Err() != nil {
			break
		}
		if !m.memStore.ShouldCheckpoint(id) {
			continue
		}
		select {
		case <-ctx.Done():
			break CheckpointLoop
		case sem <- struct{}{}:
		}
		if ctx.Err() != nil {
			<-sem
			break
		}
		vshardID := id
		wg.Go(func() {
			defer func() { <-sem }()

			if err := m.CheckpointShard(ctx, vshardID); err != nil {
				errMu.Lock()
				errs = append(errs, fmt.Errorf("vshard %d: %w", vshardID, err))
				errMu.Unlock()
			}
		})
	}
	wg.Wait()

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return ctx.Err()
}

// CheckpointShard overwrites vshardID's single durable state object (or
// deletes it when the vshard holds no durable state).
func (m *Manager) CheckpointShard(ctx context.Context, vshardID uint32) error {
	start := m.clock.Now()
	snap := m.memStore.SnapshotShard(vshardID)
	key := vshardKey(vshardID)

	if len(snap.Policies) == 0 {
		if err := m.blob.Delete(ctx, key); err != nil {
			if !errors.Is(ctx.Err(), context.Canceled) {
				metrics.RecordCheckpoint(false /* success */, m.clock.Now().Sub(start), 0)
			}
			return fmt.Errorf("deleting empty vshard state %q: %w", key, err)
		}
		m.memStore.MarkCheckpointed(vshardID, snap.DirtyVersion)
		metrics.RecordCheckpoint(true /* success */, m.clock.Now().Sub(start), 0)
		return nil
	}

	cpProto := snapshotToProto(snap)
	payload, err := encodeGzipProto(cpProto)
	if err != nil {
		metrics.RecordCheckpoint(false /* success */, m.clock.Now().Sub(start), 0)
		return fmt.Errorf("encoding checkpoint: %w", err)
	}
	if err := m.blob.Put(ctx, key, payload); err != nil {
		if !errors.Is(ctx.Err(), context.Canceled) {
			metrics.RecordCheckpoint(false /* success */, m.clock.Now().Sub(start), 0)
		}
		return fmt.Errorf("writing checkpoint %q: %w", key, err)
	}

	m.memStore.MarkCheckpointed(vshardID, snap.DirtyVersion)
	metrics.RecordCheckpoint(true /* success */, m.clock.Now().Sub(start), len(payload))
	return nil
}
