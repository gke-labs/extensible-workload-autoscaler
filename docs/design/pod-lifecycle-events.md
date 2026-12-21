# Pod Lifecycle Events

## Context and Goals

Metrics alone miss discrete historical workload lifecycle facts that autoscalers
must react to quickly—most notably container OOMKills, where a pod crashes
before a metric scrape captures its peak memory (or hits a spike above its
steady-state p90).

Goals:

1. **Recommender-agnostic first-class events**: `xas-server` and the gRPC API
   model discrete historical pod/container facts without coupling to any
   specific recommender (vertical, horizontal, 2D, DaemonSet, or third-party)
   and without artificially distorting raw usage metrics.
2. **Scalable node-local collection**: collect events in
   `core-node-metrics-provider` using its existing indexed node-scoped Pod
   informer (`spec.nodeName`), avoiding central `kube-apiserver` watch fan-out.
3. **Bounded O(pods) storage & decoupled delivery**: retain only the **latest
   active event per `(pod_name, container_name, event_type)`**, deliver deltas
   over a dedicated `WatchEvents` diff stream separate from `ControlMetrics`,
   and persist active events in vshard checkpoints alongside decaying
   histograms.

### Scope: Historical Facts vs. Current Pod Conditions

`PodEvent` is intentionally scoped to **discrete historical lifecycle facts**
that remain relevant for hours even after a container restarts or a pod is
replaced—starting with `OOMKilledEvent` (and extensible via `oneof details` for
future historical facts such as evictions).

Transient current pod conditions (such as `PodResizePending/Infeasible` or
`CrashLoopBackOff`) are **not** stored in the 24h event store, because they
would remain stale for hours after Kubernetes clears the condition. When
recommenders need live pod conditions, they belong on `PodState` (`Workload`).

---

## Data Model (`api/server/v1alpha/server.proto`)

`PodEvent` carries only universal identity and timing fields plus a typed
`oneof details` payload:

- **Outer fields**: `id` (deterministic idempotency key), `timestamp`,
  `pod_name`, `pod_uid`, `node_name`.
- **No label map**: pod labels are already synced in `Workload`
  (`PodState.labels`), avoiding label bloat per event.
  `node_name` is included directly because it is a universal pod field and
  persists across pod recreation on the same node (e.g. DaemonSets).
- **Details variants**:
  - `OOMKilledEvent` (**container-scoped**): `container_name` (required),
    `container_memory_limit_bytes`, `pod_memory_limit_bytes`,
    `container_memory_request_bytes`, `pod_memory_request_bytes`,
    `memory_usage_bytes` (pre-OOM node working set, if recently observed),
    `exit_code`.

### gRPC API

- **Internal ingestion**: `rpc IngestEvents(IngestEventsRequest) returns (IngestEventsResponse)`
  is populated by built-in xAS components (`core-node-metrics-provider`);
  third-party metric providers do not need to call it. Accepts policy-keyed
  batches (`PolicyEventBatch`) and returns `accepted`.
- **Decoupled consumption** (separate from `ControlMetrics` to avoid two-way
  payload amplification and spare uninterested recommenders):
  - `rpc ListEvents(ListEventsRequest) returns (ListEventsResponse)`:
    cursor-paginated active events for a single policy, coalesced to the latest
    per `(pod_name, container_name, event_type)` and ordered by `(timestamp,
    id)`, returning the server's `event_retention`.
  - `rpc WatchEvents(WatchEventsRequest) returns (stream WatchEventsResponse)`:
    server-streaming diff protocol per cluster. On connect, the server streams
    active events in bounded chunks (500 events/message per policy) followed by
    `synced`, then streams only newly accepted `added` deltas (including
    hydrated events attaching on `CreatePolicy`) and `policy_deleted` signals.
    Clients coalesce by `(pod_name, container_name, event_type)` keeping the
    latest timestamp, expire cached events locally using `event_retention`, and
    atomically replace their cache on reconnect once `synced` arrives.

---

## Collection (`cmd/core-node-metrics-provider`)

`CoreNodeMetricsProvider` collects `OOMKilled` events for **all** policies in
the cluster that define a label selector, regardless of which metric provider
class the policy uses:

- **Informer hooks**: `PodEventHandler` inspects pods on Add, Update, and
  Delete (including `DeletedFinalStateUnknown` tombstones). Periodic
  `reconcile` sweeps existing pods (`sweepPolicyEvents`) to catch events that
  occurred before the provider learned about a policy or after a dropped batch.
- **Extracted events**: container and init-container
  `LastTerminationState.Terminated` and `State.Terminated` with
  `Reason == "OOMKilled"`. Captures effective container and pod memory limits
  and requests (from status, allocated resources, or spec) plus the container's
  recent kubelet working set (`lastMemRetention = 5m`) when the termination is
  recent. Each matched policy is enqueued as its own `IngestEventsRequest` so a
  stale deleted policy cannot block live policies.
- **Idempotency & retry**: deterministic event IDs (keyed by `pod_uid`,
  container name, and `ContainerID` or `FinishedAt`) combined with a bounded
  FIFO `eventDedupCache` (`10,000` keys) suppress resync noise. If the async
  sender drops or fails a batch, `onDropped` forgets its dedup keys so the next
  reconcile sweep re-sends it.

---

## Server Storage & Persistence (`cmd/server`)

- **Coalesced `EventStore`** (`cmd/server/internal/store/event_store.go`):
  per-policy map keyed by `(pod_name, container_name, event_type)`. Retains
  only the latest event per slot (duplicate `id`s are no-ops so resyncs after
  an in-place resize cannot overwrite the original pre-resize OOM limit; ties
  on 1-second Kubernetes `FinishedAt` timestamps break deterministically by
  higher `id`). Collapses 288 CrashLoop restarts
  per day into 1 entry so cardinality stays O(pods), with a safety cap of
  `5,000` slots per policy and `5m` future-lead rejection.
- **Retention**: configurable via reloadable `event_retention` in
  `cmd/server/internal/config/configpb/config.proto`, defaulting to `24h`
  (`store.DefaultEventRetention`).
- **Diff watch delivery**: `AddEvents` publishes only the winning newly
  accepted events to `WatchEvents` subscribers (without touching
  `ControlMetrics` or waking `WatchControlMetrics` watchers). `WatchEvents`
  subscribes before snapshotting shards to preserve the strict lock hierarchy
  (`shard.mu -> watchersMu -> EventWatchers.mu`) with zero missed deltas.
- **Durable checkpoints**: `PolicyCheckpoint.events` (`field 4`, additive to
  `SchemaVersion = 1`) persists active coalesced events alongside decaying
  histograms. On restart, hydrated events attach on
  `CreatePolicy`/`UpdatePolicy` and are published to `WatchEvents` subscribers
  (and served in initial sync / `ListEvents`) so CrashLooping pods retain their
  OOM floor even with zero running scrapes. Recovered event counts are exported
  via `xas_persistence_recovered_events_total`.

---

## Recommender Consumption (`cmd/core-recommenders`)

`engine.EventRecommender` is an optional interface (`RecommendWithEvents`,
mirroring `MetricsOwner` and `PeriodicRecommender`). Recommenders that do not
implement it (`Linear`, `Cron`, `VPA`) are never woken by `WatchEvents`.

`engine` runs `watchclient.EventsClient` alongside `ControlMetricsClient`,
maintaining a coalesced `eventCache` (deferring `EventRecommender` startup
evaluations until the first `synced` completes so startup metrics cannot
overwrite persisted OOM floors, staging reconnect snapshots until `synced` so
transient server restarts never drop active OOM floors, and expiring events
locally via the server-provided `event_retention`). When `WatchEvents` delivers
a delta for a policy, `engine` re-runs only its `EventRecommender`s using the
latest cached `ControlMetrics` (or nil if no scrape has occurred yet).

### `PerPodVerticalRecommender` and `daemonset.Recommender`

Both `perpodvertical.PerPodVerticalRecommender` and `daemonset.Recommender`
share the vertical-sizing engine in `cmd/core-recommenders/internal/vertical`.
When `memory` is controlled (`controlledResources`), they compute per-slice OOM
memory floors from active `OOMKilledEvent`s:

1. **Container filtering**: for `resourceLevel: Container`, only events whose
   `oom_killed.container_name` matches the configured `containers` filter (or,
   when `containers` is omitted, the regular containers reported in `Workload`,
   falling back to any container if `Workload` has no container metadata) are
   considered; for `resourceLevel: Pod`, any container OOMKill applies.
2. **Slice resolution**: maps events to slices using `evt.pod_name` for
   `xas.dev/pod` (`PerPodVertical`), `evt.node_name` for
   `kubernetes.io/hostname` (`daemonset.Recommender`, preserving OOM floors
   across pod recreation on the same node), or joins custom slice labels via
   `Workload` (`PodState.labels` for `PerPodVertical`).
3. **Bump calculation**: takes the immutable OOM memory baseline recorded on
   the event (`container_memory_limit_bytes`, `container_memory_request_bytes`,
   `memory_usage_bytes`, plus `pod_memory_limit_bytes` and
   `pod_memory_request_bytes` for `LevelPod` — never reading mutable `Workload`
   requests/limits, preventing repeated escalation after resize) and computes:
   ```text
   oomFloor = max(oomMem * oomBumpUpRatio, oomMem + oomMinBumpUp)
   ```
   Defaults: `oomBumpUpRatio = 1.2` (`>= 1`), `oomMinBumpUp = 100Mi` (`>= 0`).
   For each slice (union of histogram slices and OOM slices, so pods that OOM
   before any histogram scrape still receive a recommendation), desired memory
   is `max(percentile * memorySafetyMargin, oomFloor)`, clamped by `[minMemory,
   maxMemory]` with `memoryLimitRatio` applied as usual.
