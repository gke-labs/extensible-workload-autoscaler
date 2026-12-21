# Per Pod Vertical Scaling

## Objective

Enable per-pod vertical scaling of workloads so that individual pods can scale
up independently. This is thought to be most useful for `DaemonSet`s and
`StatefulSet`s, as load will not necessarily be evenly distributed, however,
`Deployment`s and anything else with a `/scale` endpoint are also supported.

## Background

xAS splits autoscaling into four components: metric collection
([`xas-core-node-metrics-provider`][]), aggregation and arbitration
([`xas-server`][]), recommendation ([`xas-core-recommenders`][]), and actuation
([`xas-controller`][]).

Today, per-pod vertical scaling is only partially wired across these
components:

* **`xas-server` ([`server.proto`][] / [`memory.go`][]):** Defines
  [`LabelledControlMetrics`][lcm] and [`LabelledContainerResource`][lcr] (in
  [`labelled_container_resources`][lcrs]) alongside legacy
  [`pod_container_resources`][pcr] and [`workload_resources`][wr], but
  [`UpdateRecommenderState`][urs], [`RecommenderStatus`][rs], and
  [arbitration][arb] only store and merge `workload_resources` and
  `pod_container_resources`. In addition, [`CreateSeriesAggregation`][csa] and
  [`removeLabelsDimension`][rld] only support `DecayingDistribution` at `Global`
  scope or per raw `(pod, container, hostname)` series (stripping custom
  labels), `DecayingDistribution` cannot be combined with `Aggregation`,
  [`gcSeries`][gc] deletes unseen series after `10m` (`seriesRetention`), and
  [`PodState`][ps] lacks pod and node labels.
* **`xas-core-recommenders`:** Has a workload-wide [`vpa`][] recommender (with
  [`MetricsOwner`][mo], decaying distributions, and [hysteresis][hyst]) and an
  early [`perpodvertical`][ppv] prototype that emits
  [`pod_container_resources`][pcr] by pod name without bounds, hysteresis, or
  label-keyed output.
* **`xas-controller` ([`controller.go`][]):** [`actuate`][act] updates
  [`workload_resources`][wr] and [`pod_container_resources`][pcr] in-place via
  `pods/resize`. Its [`EvictOnFailure`][evict] fallback checks the deprecated
  `pod.Status.Resize` field rather than `PodResizePending`, and there is no
  mutating admission webhook to inject recommendations onto recreated pods.

[`xas-core-node-metrics-provider`]: ../cmd/core-node-metrics-provider/main.go
[`xas-server`]: ../cmd/server/main.go
[`xas-core-recommenders`]: ../cmd/core-recommenders/main.go
[`xas-controller`]: ../cmd/controller/main.go
[`server.proto`]: ../api/server/v1alpha/server.proto
[`memory.go`]: ../cmd/server/internal/store/memory.go
[lcm]: ../api/server/v1alpha/server.proto#L405
[lcr]: ../api/server/v1alpha/server.proto#L495
[urs]: ../cmd/server/internal/store/memory.go#L304
[rs]: ../api/server/v1alpha/server.proto#L533
[arb]: ../cmd/server/internal/store/memory.go#L604
[`vpa`]: ../cmd/core-recommenders/internal/vpa/vpa.go#L225
[mo]: ../cmd/core-recommenders/internal/engine/owned_metrics.go#L19
[hyst]: ../cmd/core-recommenders/internal/vpa/update.go#L39
[ppv]: ../cmd/core-recommenders/internal/perpodvertical/perpodvertical.go#L55
[`controller.go`]: ../cmd/controller/internal/controller.go
[act]: ../cmd/controller/internal/controller.go#L377
[evict]: ../cmd/controller/internal/controller.go#L445
[csa]: ../cmd/server/internal/store/aggregation/aggregation.go#L222
[rld]: ../cmd/server/internal/store/aggregation/aggregation.go#L367
[gc]: ../cmd/server/internal/store/metric_store.go#L244
[ps]: ../api/server/v1alpha/server.proto#L332

## Requirements

* Per pod recommendations can be provided and actuated.
* Any pod that doesn't match a per-pod recommendation will have a fallback
  recommendation provided and actuated.
* Recommendation actuations will attempt an in-place update first, and when
  `actuationPolicy.inPlaceFallback` is `EvictOnFailure`, will fall back to
  eviction-based actuation (default `Ignore` skips eviction).
* Per-pod recommendations track usage over time using decaying histograms
  (auto-provisioned by default and required for custom metrics, matching
  `vpa` defaults such as a `24h` half-life and `p90` target).
* Decaying histogram history persists across pod eviction, replacement, and
  rescheduling (`DaemonSet`, `Deployment`, and `StatefulSet` workloads) by
  keying histograms by the target slice label rather than ephemeral pod or
  node series.

## Proposal

### Recommender

* Implement [`MetricsOwner`][mo] (following [`vpa`][]) so `per-pod-vertical`
  auto-provisions `DecayingDistribution` metrics (`provider: kubelet`,
  `halfLife: 24h`, `bucketSize` `"0.05"` / `"10Mi"`, `rate: "0s"` for CPU,
  `eligibility.startupSamples: true`, `p90` target) sliced by the target label
  when the policy defines no metrics, and rejects non-`decayingDistribution`
  custom metrics (honouring user-configured `eligibility` on custom metrics).
  * Extend [`MetricsOwner`][mo] / [`syncRecommenderMetrics`][srm] to pass
    `*pb.WorkloadRef` so recommenders (such as the dedicated `daemonset`
    recommender, which validates `DaemonSet` targets and slices by
    `kubernetes.io/hostname`, while `per-pod-vertical` defaults to
    `xas.dev/pod`) can validate targets and resolve defaults at
    metric-registration time.
* Align sizing defaults with [`vpa`][]: drop the redundant `target` parameter,
  compute `max(floor, ceil(p90_usage * safety_margin))` with default
  `cpuSafetyMargin` and `memorySafetyMargin` of `1.15`, and default minimum
  floors of `10m` CPU / `10Mi` memory when `minCpu`/`minMemory` are unset
  (while still honouring explicit `minCpu`/`maxCpu`/`minMemory`/`maxMemory`
  bounds).
* Consume slice-keyed percentiles from [`LabelledControlMetrics`][lcm] (keyed
  by `(label.key, label.value, container)`) rather than reading
  `pod_container_metrics`, and emit [`labelled_container_resources`][lcrs].
  (With slice grouping done in `xas-server`, `xas-core-recommenders` no longer
  needs `NodeLister`.)
* Even when using per-pod recommendations, a broader workload-based
  recommendation (`workload_resources`) is also supplied, computed as the
  maximum per container and resource across all slice recommendations. (This
  allows pods that do not match any per-pod recommendation to start safely
  sized.)
* For `resourceLevel: Pod`, container usages within each pod are summed *before*
  feeding the slice decaying histogram, rather than summing per-container
  scalar percentiles in the recommender. Percentile-only (`p90`) sizing is kept
  initially; `vpa`-style `p50`/`p99` bounds and `10%` hysteresis can be added
  per slice as a follow-up.
* Every recommendation is given via [`labelled_container_resources`][lcrs]
  (instead of the currently used [`pod_container_resources`][pcr]) to allow for
  arbitrary labels to be used. [`xas.dev/pod`][pod-lbl] is a valid label, and
  so we can preserve the existing behaviour. (However, `xas.dev/pod` is thought
  to only really be useful for in-place-updates and `StatefulSet`s.)
* Example: If a `Deployment` uses [`xas.dev/pod`][pod-lbl] as the label, then
  in-place updates will work as expected, but eviction based updates will
  create a new pod (with a new name) which will then get the default resource
  allocation. (This is a reasonable and supported state.)

Expected labels by workload type:

Kind        | label
----------- | ----------------------------------------------------------------------------
Deployment  | [`xas.dev/pod`][pod-lbl] (in-place only), a node label (e.g. GPU), or none
DaemonSet   | `kubernetes.io/hostname`
StatefulSet | [`xas.dev/pod`][pod-lbl]


### Metric Storage & Aggregation (`xas-server`)

* **Slice-keyed `DecayingDistribution`:** Extend `MetricDefinition` /
  `DecayingDistribution` (e.g. a slice label key and an optional pod-level sum
  mode) so `xas-server` maintains one `DecayingHistogram` per
  `(label.key, label.value, container)` (or `(label.key, label.value)` for
  `LevelPod`) and emits its percentile via [`LabelledControlMetrics`][lcm]:
  * `StatefulSet` (`xas.dev/pod`): keyed by `(xas.dev/pod, container)`
    independent of `kubernetes.io/hostname`, so rescheduling `cache-0` onto a
    new node retains its histogram.
  * `DaemonSet` (`kubernetes.io/hostname`): keyed by
    `(kubernetes.io/hostname, container)` independent of `xas.dev/pod`, so
    replacing an evicted pod continues updating that node's histogram.
  * `Deployment` with a node or pod label (e.g. `gpu-tier`): keyed by
    `(labelKey, labelValue, container)` across all pods sharing that label and
    across pod replacements.
* **Per-series counter rate before slice sampling:** Keep
  [`RateAggregation`][rate] per raw `(pod, container)` series so container CPU
  counter resets are handled per container before feeding rate samples into the
  shared slice `DecayingHistogram`.
* **Slice histogram retention:** Keep `VPA`'s uniform `10m` `seriesRetention`
  ([`gcSeries`][gc]) at the **slice** level: normal evictions and node
  reschedules start replacement pods within seconds so the slice keeps its
  `24h` decaying history, while dead raw pod series, deleted `Deployment`
  `xas.dev/pod` entries, and removed nodes are pruned automatically after `10m`
  without samples.
* **Pod and node label sync:** Include pod and node labels in [`PodState`][ps]
  (or a dedicated node-label sync) from `xas-controller` so `xas-server` can
  resolve arbitrary slice labels beyond [`kubelet.go`][kub]'s
  `kubernetes.io/hostname` label.


### Server Arbitration (`xas-server`)

* Extend [`RecommenderStatus`][rs] in [`server.proto`][] with
  `labelled_container_resources` and persist it in [`UpdateRecommenderState`][urs]
  for both `Active` and `DryRun` recommenders.
* During [arbitration][arb], exclude `DryRun` recommenders and merge active
  `labelled_container_resources` entries grouped by
  `(label.key, label.value, container_name)`, taking the `max` quantity per
  resource (matching `workload_resources` and `pod_container_resources`).


### Actuation

* Sync pod and node labels from [`syncWorkload`][sw] / [`buildPodState`][bps]
  to `xas-server` so slice-keyed decaying histograms can group by arbitrary pod
  and node labels.
* For each pod, evaluate resource sources in priority order:
  [`labelled_container_resources`][lcrs] > deprecated
  [`pod_container_resources`][pcr] > [`workload_resources`][wr]. If no
  labelled entry matches the pod, fall back to a matching deprecated
  `pod_container_resources` entry before falling back to `workload_resources`.
* Match labelled entries against the pod ([`xas.dev/pod`][pod-lbl] ->
  `pod.Name`, `kubernetes.io/hostname` -> `targetNodeName(pod)`, otherwise
  `pod.Labels` or, when `targetNodeName(pod)` is non-empty, `node.Labels`)
  and take the `max` per resource grouped by `container_name` (and likewise
  merge fallback [`workload_resources`][wr] per `container_name`).
  `targetNodeName(pod)` returns `pod.Spec.NodeName` when set, or else a single
  node pinned by `DaemonSet` `nodeAffinity` (`metadata.name` `In` `[node]`).
* Attempt in-place actuation (`pods/resize`) first; when
  `actuationPolicy.inPlaceFallback` is `EvictOnFailure` (default `Ignore`),
  evict the pod immediately if in-place resizing is unsupported synchronously
  (e.g. `BestEffort` pod) or rejected asynchronously by kubelet
  (`PodResizePending` with `Infeasible` or `Deferred`).
* When an evicted or newly created pod is admitted, a mutating admission webhook
  applies the recommendation using the same `selectResourcesForPod` rules as the
  controller. `DaemonSet` pods receive their node-specific recommendation at
  admission via `targetNodeName(pod)` (`nodeAffinity` on `metadata.name`).
  Unscheduled `Deployment` pods without `pod.Spec.NodeName` or single-node
  `nodeAffinity` fall back to `workload_resources` (and can be resized in place
  after scheduling).

Pseudo code:

```go
func ActuatePolicyRecommendation(policy xas.Policy, rec xas.Recommendation) {
    evictOnFailure := policy.Spec.ActuationPolicy != nil &&
        policy.Spec.ActuationPolicy.InPlaceFallback == "EvictOnFailure"
    for _, pod := range getPods(policy) {
        resources := selectResourcesForPod(pod, rec)
        if len(resources) > 0 {
            actuatePod(pod, maxPerContainer(resources), evictOnFailure)
        }
    }
}

func selectResourcesForPod(pod corev1.Pod, rec xas.Recommendation) []xas.ContainerResource {
    if len(rec.LabelledContainerResources) > 0 {
        var matched []xas.ContainerResource
        for _, lcr := range rec.LabelledContainerResources {
            if match(pod, lcr.Label) {
                matched = append(matched, lcr.ContainerResources)
            }
        }
        if len(matched) > 0 {
            return matched
        }
    }
    
    // deprecated: fallback for PodContainerResources
    if len(rec.PodContainerResources) > 0 {
        var matched []xas.ContainerResource
        for _, pcr := range rec.PodContainerResources {
            if pcr.PodName == pod.Name {
                matched = append(matched, pcr.ContainerResources)
            }
        }
        if len(matched) > 0 {
            return matched
        }
    }

    // No per-pod recommendation - just return the default workload
    // recommendation.
    return rec.WorkloadResources
}

func actuatePod(pod corev1.Pod, rec []xas.ContainerResource, evictOnFailure bool) {
    // PodResizePending: Infeasible / Deferred
    // TOCONSIDER: We could provide a grace time for pods with a Deferred
    //   state, i.e. to allow in-place resizing if contention clears in the
    //   short term.
    if isInPlaceResizeFailed(pod) {
        if evictOnFailure {
            evictPod(pod)
        }
        return
    }
    if !patchInPlace(pod, rec) && evictOnFailure {
        evictPod(pod)
    }
}

func match(pod corev1.Pod, label xas.MetricLabel) bool {
    nodeName := targetNodeName(pod)
    switch label.GetKey() {
    case "xas.dev/pod":
        return pod.Name == label.GetValue()
    case "kubernetes.io/hostname":
        return nodeName == label.GetValue()
    default:
        if v, ok := pod.Labels[label.GetKey()]; ok && v == label.GetValue() {
            return true
        }
        // Also allow matching against node labels
        if nodeName != "" {
            node := getNode(nodeName)
            v, ok := node.Labels[label.GetKey()]
            return ok && v == label.GetValue()
        }
        return false
    }
}

// targetNodeName returns pod.Spec.NodeName, or the single node pinned by a
// DaemonSet pod's required nodeAffinity (metadata.name In [node]).
func targetNodeName(pod corev1.Pod) string {
    if pod.Spec.NodeName != "" {
        return pod.Spec.NodeName
    }
    if a := pod.Spec.Affinity; a != nil && a.NodeAffinity != nil &&
        a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
        terms := a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
        if len(terms) == 1 {
            for _, f := range terms[0].MatchFields {
                if f.Key == "metadata.name" && f.Operator == corev1.NodeSelectorOpIn && len(f.Values) == 1 {
                    return f.Values[0]
                }
            }
        }
    }
    return ""
}
```

## Alternatives Considered

* **Reuse `scope: PodContainer` `DecayingDistribution` as-is:** Raw series are
  keyed by `(pod, container, hostname)` and deleted after `10m`
  (`seriesRetention`), which wipes decaying history when `DaemonSet` or
  `Deployment` pods are evicted and recreated under new names or `10m` after
  `StatefulSet` pods reschedule across nodes; summing per-container percentiles
  in the recommender also overestimates pod-level peaks for `LevelPod`.
* **Differentiated retention for idle slices (`>10m`):** Retaining durable
  slices (`StatefulSet` / node labels) for `24h` while pruning `Deployment`
  `xas.dev/pod` slices at `10m` would preserve history across prolonged
  `>10m` outages, at the cost of workload-kind special cases in `gcSeries`.
  Uniform `10m` slice retention matches `VPA` and covers normal evictions.
* **Keep [`pod_container_resources`][pcr] (pod-name keying only):** Simpler
  protocol and matching, but breaks on `DaemonSet` and `Deployment` pods
  whenever a pod is recreated with a new name.
* **Patch the workload's Pod template instead of per-pod actuation + webhook:**
  Avoids an admission webhook, but forces every pod in the workload to share
  the same resource size.
* **In-place only (no eviction) or eviction-only (no in-place):** In-place only
  leaves pods stuck when a resize is `Infeasible` or `Deferred` on their
  current node; eviction-only disrupts workloads even when the current node has
  headroom.

[lcrs]: ../api/server/v1alpha/server.proto#L519
[pcr]: ../api/server/v1alpha/server.proto#L515
[wr]: ../api/server/v1alpha/server.proto#L510
[pod-lbl]: ../internal/label/label.go#L8
[srm]: ../cmd/core-recommenders/internal/engine/owned_metrics.go#L43
[rate]: ../cmd/server/internal/store/aggregation/aggregation.go#L461
[kub]: ../cmd/core-node-metrics-provider/internal/kubelet.go#L159
[sw]: ../cmd/controller/internal/controller.go#L647
[bps]: ../cmd/controller/internal/controller.go#L678
