# xAS user guide

## Description of the ScalingPolicy resource

With xAS, autoscaling is configured using ScalingPolicy objects.

They define what to scale (e.g., a Deployment or DaemonSet), the metrics on
which autoscaling decisions are based, and the recommenders that turn metrics
or schedules into scaling recommendations.

### Defining the autoscaling target

Similarly to [HorizontalPodAutoscaler] objects, one starts by defining the
autoscaling *target* in `spec.scaleTargetRef`. For horizontal scaling (and
workload-wide or per-Pod vertical scaling), the target is an object with a
[`scale` subresource][scale-subresource] such as a Deployment or StatefulSet.
DaemonSets are also supported for vertical scaling.

For horizontal scaling, `spec.horizontal` specifies the target's minimum and
maximum number of replicas (`minReplicas` defaults to 1; `maxReplicas` is
required). For vertical scaling, `spec.vertical` can optionally configure
`actuationPolicy.inPlaceFallback` (`Ignore` by default, or `EvictOnFailure` to
evict Pods when an in-place resize fails or is infeasible).

### Defining autoscaling metrics

Metrics are optionally defined in the `spec.metrics` section of the
ScalingPolicy. Some recommenders (such as `cron`) do not require metrics, and
the vertical recommenders can register their own default metrics automatically.

Metrics come from pluggable *metric providers*, referenced by
MetricProviderClass name via `provider`. Each metric must have a `name` that is
unique within the ScalingPolicy. The metric provider is given configuration
parameters via `params` (a string-to-string map); the provider defines which
parameters are expected. Out of the box, xAS provides three core metric
providers: `kubelet` (container CPU and memory usage), `prometheus` (Pod
`/metrics` endpoints), and `promql` (Prometheus-compatible HTTP query APIs).

Metric providers emit *raw metrics* of a given type (*gauge*, *counter*, or
*histogram*), with optional *labels* (key/value pairs). xAS aggregates raw
metrics into *control metrics* (see the [metrics design] and
[computation model]). In most cases a control metric is a single number for the
workload, though it can also remain sliced by label (such as per Pod or per
node) for granular scaling decisions.

Each metric configures how raw samples are aggregated using the structured
`aggregation` pipeline (`temporal` and `series` steps with operators such as
`Avg`, `Sum`, `Min`, `Max`, `Rate`, and `Utilization`). If omitted, raw samples
are kept as-is using their latest values.

### Defining recommenders

Recommenders read control metrics (or run on a schedule) and emit horizontal or
vertical scaling recommendations. They are defined in `spec.scaling`, each
referencing a RecommenderClass via `recommender`, with a unique `name` and
optional `params` map. Recommenders can run in `DryRun` `mode`, in which case
their recommendations are computed and reported in `status`, but not actuated
(defaults to `Active`).

Similarly to metric providers, new recommenders can be added to xAS as pluggable
components. Out of the box, xAS provides five core recommenders:

-   `linear`: Horizontal scaling similar to HorizontalPodAutoscaler, adjusting
    the number of replicas linearly based on the ratio between the measured and
    target metric values.
-   [`cron`][cron-recommender]: Horizontal scaling that proposes a fixed replica
    count based on crontab schedules.
-   `vpa`: Per-workload vertical scaling that recommends container CPU and
    memory requests and limits across the workload.
-   `per-pod-vertical`: Per-Pod (or custom label slice) vertical scaling
    supporting container-level and Pod-level resources with OOMKilled memory
    floors.
-   [`daemonset`][daemonset-recommender]: Per-node vertical scaling for
    DaemonSet Pods, keeping each node's sizing history and OOM memory bumps
    across Pod restarts and upgrades.

If multiple active recommenders are defined, the xAS Server *arbitrates* their
recommendations by taking the *maximum* replicas (clamped to `spec.horizontal`)
and the *maximum* resource requests and limits.

## Monitoring metric providers and recommenders

The `kubectl describe scalingpolicy` command allows you to inspect a
ScalingPolicy, its metric statuses, and its recommenders.

The `status` field displays `metricStatuses` (the latest value, timestamp, and
any error for each metric), `recommendations` (the latest horizontal or vertical
recommendation from each recommender), and `currentReplicas` and
`desiredReplicas` for the scaling target.

## Example usage

### Scale linearly on CPU utilization

Below is a sample autoscaling policy that scales the Deployment named `my-app`.
This Deployment must be located in the same namespace as the ScalingPolicy
object, i.e. `my-app-ns`.

It computes the CPU utilization of each Pod with the `Utilization` operator and
averages it across all Pods of the `my-app` Deployment. The `linear` recommender
computes a replica count such that this utilization stays around a 50% target
value.

```yaml
apiVersion: xas.io/v1
kind: ScalingPolicy
metadata:
  name: my-app-scaler
  namespace: my-app-ns
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: my-app
  horizontal:
    minReplicas: 1
    maxReplicas: 10

  metrics:
    - name: "cpu_utilization"
      provider: "kubelet"
      params:
        type: "cpu"
      aggregation:
        series:
          - op: "Utilization"
            label: "xas.dev/container"
          - op: "Avg"
            label: "xas.dev/pod"

  scaling:
    - recommender: "linear"
      name: "cpu_target"
      params:
        metric: "cpu_utilization"
        target: "0.5"
```

### Scale linearly on throughput

This example scales based on Prometheus application metrics. The target
`prometheus-rate` Deployment is expected to be composed of Pods that expose a
`http_requests_total` metric on port `8080` of the default `/metrics` HTTP
endpoint.

The `http_requests_total` counter is transformed into a queries-per-second (QPS)
metric using a `Rate` temporal aggregation over a 1 minute window. The per-Pod
QPS values are then averaged across Pods to obtain the average QPS per Pod of
the Deployment.

The `linear` recommender computes a replica count to keep this average at a
target value of 10 QPS per Pod.

```yaml
apiVersion: xas.io/v1
kind: ScalingPolicy
metadata:
  name: prometheus-rate
  labels:
    sample: prometheus-rate
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: prometheus-rate
  horizontal:
    minReplicas: 1
    maxReplicas: 10

  metrics:
    - name: "qps"
      provider: "prometheus"
      params:
        metric: "http_requests_total"
        port: "8080"
      aggregation:
        temporal:
          op: "Rate"
          window: "1m"
        series:
          - op: "Avg" # Average QPS per Pod
            label: "xas.dev/pod"

  scaling:
    - recommender: "linear"
      name: "qps_target"
      params:
        metric: "qps"
        target: "10.0" # Scale to maintain 10 QPS per Pod
```

### Rightsize a DaemonSet per node

Use the `daemonset` recommender to rightsize DaemonSet Pods independently on
each node. By default it sizes every regular container in the DaemonSet using
each node's recent CPU and memory usage (or you can restrict it to specific
`containers`, or size the Pod as a whole with `resourceLevel: "Pod"`). Each
node keeps its sizing history and OOM recovery adjustments across Pod restarts
and DaemonSet upgrades.

No `spec.metrics` block is needed: CPU and memory collection is automatic, and
you can tune how usage history behaves per resource with `cpuPercentile`,
`memoryPercentile`, `cpuHalfLife`, and `memoryHalfLife`.

```yaml
apiVersion: xas.io/v1
kind: ScalingPolicy
metadata:
  name: node-agent-rightsizer
  namespace: sample-daemonset-vertical
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: DaemonSet
    name: node-agent

  vertical:
    actuationPolicy:
      inPlaceFallback: EvictOnFailure

  scaling:
    - recommender: "daemonset"
      name: "agent_sizer"
      params:
        # Optional: restrict to specific containers (default: all containers)
        # containers: "agent,reloader"
        # Optional: size Pod-level resources across all containers
        # resourceLevel: "Pod"
        cpuSafetyMargin: "1.15"
        memorySafetyMargin: "1.15"
        minCpu: "50m"
        maxCpu: "2"
        minMemory: "64Mi"
        maxMemory: "1Gi"
```

See the [`daemonset` recommender guide][daemonset-recommender] for how sizing
works and all available parameters, or
[samples/manifests/daemonset-vertical.yaml][daemonset-sample] for a complete
runnable manifest.


<!-- References -->

[HorizontalPodAutoscaler]: https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/
[scale-subresource]: https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#scale-subresource
[metrics design]: ../design/metrics.md
[computation model]: ../design/computation-model.md
[cron-recommender]: recommenders/cron.md
[daemonset-recommender]: recommenders/daemonset.md
[daemonset-sample]: ../../samples/manifests/daemonset-vertical.yaml
