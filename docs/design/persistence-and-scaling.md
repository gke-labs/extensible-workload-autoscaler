# Persistence and Scaling

## Context and Goals

Previously `xas-server` stored all state in memory behind a single global
`sync.RWMutex` (`cmd/server/internal/store/memory.go`) with no durable
storage. That is sufficient for short-window HPA metrics, which recover from
scrapes within seconds, and for policies/workloads, which `xas-controller`
re-syncs from the Kubernetes API server.

However, xAS requires:

1. **Durable long-running aggregations**: time-decaying histograms (e.g., 24h–7d
   half-lives for VPA and per-pod vertical scaling) must survive `xas-server`
   restarts without dropping accumulated history—including recommender-owned
   metrics registered asynchronously after policy creation.
2. **Low storage cost & operational simplicity**: periodic whole-object
   persistence per virtual shard (no write-ahead log, no background `List`
   compaction).
3. **Path to horizontal scale**: partition policies cleanly into virtual shards
   so future Active–Active multi-replica sharding (`>100k` nodes, `200k` pods,
   `10k` policies) can build directly on the same vshard layout.
4. **Preserve architectural invariants**: `xas-server` has no Kubernetes API
   dependency and supports multi-cluster operation (`PolicyId.cluster_name`);
   third-party metric providers and recommenders remain simple gRPC clients.

### Non-Goals (Phase 1)

- Persisting policies, pod lists, short-window HPA gauges/rates, or derived
  control metrics/recommendations (these remain reconstructible from Kubernetes
  and live scrapes).
- Replacing in-memory hot-path metric aggregation with an external database.
- Active–Passive HA leasing or Active–Active multi-replica sharding in Phase 1
  (Phase 1 runs a single active replica owning all `V` vshards; future phases
  add multi-replica coordination on top of the same vshard partitioning).

---

## Core Architecture: Virtual Shards (`PolicyID` Partitioning)

Every `PolicyState` in `xas-server` is completely independent: there are no
cross-policy joins, cross-policy aggregations, or cross-policy transactions.
`PolicyID` (`{cluster, namespace, name}`) is therefore the ideal partition key.

The keyspace is statically partitioned into `V` **virtual shards (vshards)**
(`0 .. V-1`) using deterministic 64-bit FNV-1a hashing:

```text
vshard(id) = fnv1a64(cluster + "\x00" + namespace + "\x00" + name) % V
```

`V` is fixed for the lifetime of a persistent store (enforced via an immutable
`<prefix>/metadata.pb` written on first startup; recommended `64` for typical
clusters, `256` for large clusters; `64` in-memory when persistence is disabled).

| Mode | Physical Replicas | VShard Ownership | Phase |
| :--- | :--- | :--- | :--- |
| Single Active Replica | 1 | Replica 0 owns all `V` vshards | Phase 1 |
| Active–Active Sharded | `N` | Each replica owns `~V/N` vshards; stateless gateway routes & fans out | Phase 2 |

### In-Memory Concurrency Model & Lock Hierarchy

`MemoryStore` replaces its global `mu sync.RWMutex` with `shards []*shard`,
where each `shard` holds:

- `mu sync.RWMutex` guarding only that shard's fields:
  - `state map[policy.ID]*PolicyState` (live policies)
  - `hydrated map[policy.ID]*hydratedPolicy` (durable state loaded from storage
    that has not yet been fully attached to a live policy)
  - `dirtyVersion uint64` (incremented on every durable mutation: decaying
    histogram update, hydrated attachment/discard, live durable metric removal
    or policy deletion with durable/hydrated state, dead-pod/decay GC, and
    orphan stamping/pruning)
  - `lastCheckpointedVersion uint64` (shard needs checkpoint iff
    `dirtyVersion > lastCheckpointedVersion` or unattached hydrated entries need
    orphan stamping/pruning)

Strict lock hierarchy (deadlock-free):

1. **Never hold two shard locks simultaneously.** Cross-shard operations
   (`ListPolicies`, `CalculateAll`, `Dump`) iterate shards `0..V-1` acquiring
   one `shard.mu` at a time.
2. **Per-policy watch linearization (`shard.mu -> watchersMu -> Watchers.mu`):**
   `Watchers` is a leaf lock (it never calls back into `MemoryStore`, and
   `Notify` only performs non-blocking channel sends). Calling
   `watchers.Notify` and `watchers.Forget` while holding `shard.mu` guarantees
   strict per-policy ordering and prevents post-delete resurrection or stale
   out-of-order recommendation delivery.
3. **Eliminate the 1,000-policy `Watchers.Watch()` deadlock:** In
   `cmd/server/internal/store/watcher.go`, `Watch()` allocates
   `make(chan E, len(w.lastEvt)+watcherChanCapacity)` so initial snapshots
   never deadlock past 1,000 policies.
4. **Fix $O(P^2)$ `CalculateAll()` on policy writes:** `CreatePolicy` and
   `UpdatePolicy` (`cmd/server/internal/grpc/server.go`) call
   `CalculatePolicy(id)` operating on the single owning shard (keeping
   `CalculateAll()` for the periodic background timer).
5. **Race-free `DumpJSON()` (`/storez`):** Under each `shard.mu.RLock()`,
   snapshot each `PolicyState` by marshaling it into `json.RawMessage` before
   releasing the lock, eliminating concurrent map iteration/write panics when
   `/storez` is polled concurrently with writes.
6. **Off-lock I/O with deep-copied snapshots:** `SnapshotShard` takes a
   `shard.mu.RLock()` fast path when no hydrated orphan maintenance is pending
   (or `shard.mu.Lock()` to stamp `orphaned_since` and prune expired orphans
   atomically without lock-drop TOCTOU), deep-copies only durable state
   (histogram `Buckets` maps, `Series.Labels`, `MetricDefinition` protos, and
   unattached hydrated state) together with `snapDirtyVer = shard.dirtyVersion`,
   releases the shard lock, and performs protobuf marshaling, gzip compression,
   and `BlobStore` I/O off-lock.

---

## Durable Data Model: Long-Running Histograms

`cmd/server/internal/store` persists per-series decaying histograms backed by
`aggregation.DecayingDistributionTimeWindow` (configured via
`MetricDefinition.Aggregation.Temporal` with
`DecayingDistribution(<bucketSize>,<percentile>)`).

Each durable metric is captured cleanly in `checkpointpb.MetricCheckpoint`:

- `name`, `owner`
- `definition` (`api/server/v1alpha.MetricDefinition` stored directly and
  compared via `proto.Equal`, matching `MetricStore.CleanupOrphaned`).
- `resource_name`, `sample_type`
- `series`: list of `{labels, last_raw_timestamp, last_raw_window,
  last_ingested, histogram}` (`last_raw_window` is persisted so
  `filterInitializingCPU` remains accurate immediately after hydration).

### Cardinality-Aware & Decay-Aware Garbage Collection

Retention is differentiated by series cardinality so long-running histograms
survive restarts without leaking dead pods:

1. **Non-decaying series (gauges, rates, short windows):** unchanged — dropped
   after `seriesRetention` (`10m`) without ingestion.
2. **Pod-scoped decaying series (`xas.dev/pod` present in labels, including
   per-pod and pod-container vertical metrics):**
   - Kept while the pod is still present in `workload`, OR while the series is
     within `seriesRetention` of `LastIngested`, OR during a bounded
     **hydration grace window** (`hydrationGrace = seriesRetention`) after
     restoration if `UpdateWorkload` has not yet synced for the policy.
   - Once the pod is absent from a synced `workload` AND
     `now.Sub(LastIngested) > seriesRetention`, GC drops the series (preventing
     unbounded dead-pod growth across rolling updates). As an upper-bound safety
     cap, pod-scoped decaying series are also dropped if the pure read-only
     decay check expires (`decayFactor(now) < 1e-6` or
     `elapsed > histogram_idle_retention`).
3. **Non-pod durable decaying series** (container- or node/slice-keyed series
   where `xas.dev/pod` is absent or dropped via `label.drop: ["xas.dev/pod"]`):
   - Evaluated via a **pure read-only** decay check (never mutating `Buckets` or
     `ReferenceTime` under a read lock): expired when `TotalWeight == 0` OR
     `math.Pow(0.5, elapsed/halfLife) < 1e-6` OR
     `elapsed > histogram_idle_retention` (configurable cap, e.g. `604800s` / 7d).

---

## Storage Engine & Persistence Protocol (`cmd/server/internal/persistence`)

### `BlobStore` Abstraction

```go
type BlobStore interface {
    Get(ctx context.Context, key string) ([]byte, error)
    Put(ctx context.Context, key string, data []byte) error
    PutIfNotExists(ctx context.Context, key string, data []byte) error
    Delete(ctx context.Context, key string) error
}
```

`PutIfNotExists` provides create-only semantics for atomic `metadata.pb`
initialization; `Put` overwrites virtual shard state objects in place.

### Storage Layout (Single Overwritten Object per VShard)

All keys live under a normalized `prefix` (no leading/trailing `/`):

```text
<prefix>/
  ├── metadata.pb              # Immutable {schema_version, num_shards, hash_version}
  └── vshards/
        ├── 0000/state.pb.gz   # Gzipped VShardCheckpoint overwritten in place
        ├── 0001/state.pb.gz
        └── ...
```

#### Startup Metadata Guard

On startup, `EnsureMetadata` reads `<prefix>/metadata.pb`:
- If `ErrNotFound`, writes `StoreMetadata{schema_version: 1, num_shards: V,
  hash_version: 1}` with `PutIfNotExists` (retrying on `ErrPreconditionFailed`).
- If `metadata.num_shards != configured num_shards` or unsupported
  `schema_version` / `hash_version`, **startup fails immediately** so a config
  mistake can never silently orphan persisted data.

#### Periodic Whole-Object Checkpointing

Every `checkpoint_interval` (reloadable via protoconf) and once synchronously on
clean `SIGTERM` shutdown, `CheckpointAll` flushes every dirty vshard in parallel
(bounded concurrency `8`):

1. Snapshot durable histograms and still-unattached hydrated state together
   with `snapDirtyVer = shard.dirtyVersion` (using `shard.mu.RLock()` on the
   fast path, or `shard.mu.Lock()` when stamping/pruning hydrated orphans).
2. **Off-lock:**
   - If the vshard has no remaining durable state (`len(snap.Policies) == 0`),
     call `Delete("vshards/<id:04d>/state.pb.gz")` (free on GCS, idempotent).
   - Otherwise, marshal `checkpointpb.VShardCheckpoint`, gzip compress, and
     overwrite `vshards/<id:04d>/state.pb.gz` via `Put`.
3. Under `shard.mu.Lock()`, advance `shard.lastCheckpointedVersion =
   max(shard.lastCheckpointedVersion, snapDirtyVer)`.

This incurs **1 Class A op (`Put`) per dirty vshard per `checkpoint_interval`**,
**0 `List` calls** in steady state, and **0** ops for clean vshards.

#### Startup Hydration & Incremental Attachment

On startup (while `/readyz` returns `503` and gRPC readiness interceptors return
`Unavailable`), `Hydrate` loads all `V` vshards in parallel (bounded
concurrency `8`):

1. `Get("vshards/<id:04d>/state.pb.gz")` with bounded retries on transient I/O
   errors:
   - `ErrNotFound` -> empty vshard.
   - Persistent I/O error or corrupt blob (`ErrCorruptBlob`) -> **fail startup**
     (never boot empty and silently overwrite persisted history).
2. Stage recovered policies in `shard.hydrated[policyID]`.
3. **Incremental per-metric attachment (solves recommender-owned VPA metrics):**
   - When `CreatePolicy` or `UpdatePolicy(allowMissing=true)` arrives from
     `xas-controller`:
     - Policy-wide metrics matching via `proto.Equal` attach into `ps.Metrics`.
     - Recommender-owned metrics (`owner != ""`) whose recommender is in
       `pol.Scaling` but has not yet populated `pol.RecommenderMetrics[owner]`
       stay staged in `shard.hydrated[key]`.
   - When `core-recommenders` later sends `UpdatePolicy` populating
     `pol.RecommenderMetrics[owner]`, matching staged histograms attach into
     `ps.Metrics` **before** `CleanupOrphaned` runs; any unmatched metrics for
     that owner are discarded.
   - **Checkpoints include both live `shard.state` and still-staged
     `shard.hydrated` entries**, stamping `orphaned_since` on the first
     checkpoint while unattached (preserved across double-restarts) and pruning
     once `now.Sub(orphaned_since) > orphan_retention`.
   - **`DeletePolicy(id)`** removes `id` from **both** `shard.state` and
     `shard.hydrated`, calls `watchers.Forget`, and bumps `shard.dirtyVersion`.

### Backends

1. **None (disabled):** When `persistence` is omitted in config, `MemoryStore`
   runs purely in memory with 64 vshards and zero disk/network I/O.
2. **`FileStore` (`filesystem`):** Local disk, Kubernetes PVC, or ObjectFS CSI
   volume (single-replica only). Rejects path traversal, isolates `.tmp` from
   `data/`, uses striped in-process mutexes, and performs crash-atomic writes
   via temp file + `Sync()` + `Rename()` for `Put` (and `Link()`, falling back
   to `Rename()` on FUSE/ObjectFS mounts, for `PutIfNotExists`) + parent
   directory `Sync()` (also synced on `Delete`).
3. **`GCSStore` (`gcs`):** Uses the official `cloud.google.com/go/storage` client
   with Application Default Credentials (GKE Workload Identity, Workload
   Identity Federation, `GOOGLE_APPLICATION_CREDENTIALS`, or `gcloud` ADC) and
   JSON reads (`storage.WithJSONReads()`). Setting an `http://` `endpoint` (or
   `STORAGE_EMULATOR_HOST`) automatically disables authentication for local
   emulators such as `fsouza/fake-gcs-server` (deployed in `kind` by
   `hack/deploy.sh` via `hack/fake-gcs-server.yaml` with `-external-url` set to
   the in-cluster Service URL).
4. **`MemoryBlobStore`:** In-memory `BlobStore` with fault-injection hooks for
   deterministic tests.

### Readiness & Graceful Shutdown (`cmd/server/main.go`)

- HTTP endpoints on `metricsPort`: `/healthz` (`200 OK`) and `/readyz` (`503`
  while hydrating or shutting down, `200 OK` while serving).
- gRPC `UnaryReadinessInterceptor` and `StreamReadinessInterceptor` return
  `codes.Unavailable` while `!ready`.
- `serveWatch` selects on `servingCtx.Done()` so cancelling `servingCtx` on
  `SIGTERM` immediately closes open watch streams with `codes.Unavailable`.
- On `SIGTERM` / `SIGINT`:
  1. Set `ready = false` and cancel `servingCtx`.
  2. Run `grpcServer.GracefulStop()` with a 5s timeout, falling back to `Stop()`.
  3. Wait for the periodic checkpointer goroutine to exit, then run a final
     synchronous `CheckpointAll` across all dirty vshards (10s timeout).
- Single-replica persistence runs `xas-server` as a `StatefulSet`
  (`replicas: 1`, `podManagementPolicy: OrderedReady`) rather than a
  `Deployment` with `strategy: Recreate`. A `Deployment`'s `Recreate` strategy
  only serializes Deployment rollouts — on pod deletion, eviction, drain, or
  preemption, the ReplicaSet immediately spawns a replacement pod while the
  terminating pod is still flushing `CheckpointAll`, causing stale hydration,
  lost histograms, or resurrected deletes. A `StatefulSet` guarantees
  at-most-one `xas-server-0` pod across all terminations and rollouts.

---

## Configuration & Observability

### Server Config (`cmd/server/internal/config/configpb/config.proto`)

Optional `Persistence persistence = 5;` sub-message (all required fields must
be explicit when `persistence` is set):

- **Startup-only fields** (changes on reload log a warning and are ignored;
  removing `persistence` on reload retains the last valid reloadable settings):
  - `uint32 num_shards` (`1..1024`, required)
  - `oneof backend` (required): `filesystem` or `gcs`
- **Reloadable fields** (safe to change live in ConfigMap):
  - `google.protobuf.Duration checkpoint_interval` (required, positive)
  - `google.protobuf.Duration orphan_retention` (required, positive)
  - `google.protobuf.Duration histogram_idle_retention` (required, positive)

### Prometheus Metrics (`cmd/server/internal/metrics/metrics.go`)

- `xas_persistence_checkpoints_total{result="success|error"}`
- `xas_persistence_checkpoint_duration_seconds`
- `xas_persistence_checkpoint_bytes`
- `xas_persistence_recovered_histograms_total`
- `xas_persistence_recovered_events_total`

> **Note:** Active pod lifecycle events are also persisted in
> `PolicyCheckpoint.events`; see [pod-lifecycle-events.md](pod-lifecycle-events.md).

---

## Future Phases: Multi-Replica HA & Active–Active Sharding

Phase 1 establishes the `PolicyID -> vshard` hash function and per-vshard
storage objects (`vshards/<id:04d>/state.pb.gz`) so future scaling builds
additively on the same layout:

1. **Multi-Replica Coordination & Fencing:**
   - Extend `BlobStore` with generation-based Compare-And-Swap (`IfGenerationMatch`)
     and add per-replica membership heartbeats plus a shard ownership ring
     (`ring.pb`, or Kubernetes `Lease` coordinator) assigning `~V/N` vshards per
     active replica (with monotonic per-vshard `epoch` stored in
     `VShardCheckpoint` for zombie-writer fencing).
   - Planned handoffs drain the vshard on the old owner, write a final
     `state.pb.gz`, bump epoch, and hydrate on the new owner; crash failovers
     reassign dead replicas' vshards and hydrate directly from `BlobStore`.
2. **Stateless Routing & Fan-Out Tier (`xas-gateway`):**
   - Route single-policy RPCs by `VShard(PolicyId, V)`, scatter-gather
     `IngestMetrics` by target replica, fan-out & merge-sort `ListPolicies`, and
     multiplex `WatchControlMetrics` / `WatchArbitratedRecommendations` streams.
3. **100k-Node Scale Follow-Ups:**
   - Decouple `calculatePolicyControlMetrics` from synchronous `AddBatch`.
   - Support chunked checkpoints and paged/streamed control metrics for single
     huge DaemonSet policies (`100k` node-labelled series).
