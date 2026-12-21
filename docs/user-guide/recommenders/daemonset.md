# DaemonSet recommender

The `daemonset` recommender automatically rightsizes CPU and memory for
DaemonSet Pods based on each node's actual usage.

Because nodes in a cluster often run very different workloads, a single resource
size for the whole DaemonSet either wastes capacity on quiet nodes or starves
Pods on busy nodes. This recommender sizes each node independently and keeps
that sizing even when a DaemonSet Pod restarts or is recreated during an
upgrade.

## How it works

- **Per-node usage history**: For each node and container, xAS keeps a running
  history of CPU and memory usage where recent samples carry more weight than
  older ones. `cpuHalfLife` and `memoryHalfLife` control how quickly older
  usage fades out (default `24h`).
- **Target size and headroom**: Recommendations are calculated from a high
  percentile of each node's usage history (default `p90`) multiplied by a
  safety margin (`cpuSafetyMargin` / `memorySafetyMargin`, default `1.15` or
  15% headroom), then clamped to any configured `min*` and `max*` bounds. If
  `cpuLimitRatio` or `memoryLimitRatio` is set, limits are calculated as a
  multiple of the recommended requests.
- **Fast OOM recovery**: If a container is OOM-killed on a node, xAS immediately
  raises that node's memory recommendation (by at least 20% or `100Mi` by
  default) rather than waiting for the usage history to catch up. That floor
  stays in place for the node even after the Pod restarts.
- **New nodes**: When a new node joins the cluster and has no usage history yet,
  its Pod starts with the largest recommendation observed across existing nodes
  until enough samples are collected.
- **Container or Pod sizing**: By default, every regular container in the
  DaemonSet is sized independently. Use `containers` to size only a subset, or
  set `resourceLevel` to `Pod` to size the Pod as a whole (`spec.resources`)
  from the combined usage of its containers.

## Details

### Target

`spec.scaleTargetRef` must reference an `apps/v1` DaemonSet (omitting
`apiVersion` defaults to `apps/v1`). Other workload kinds are rejected.

### Input metric

None. CPU and memory usage are collected automatically per node, so no
`spec.metrics` section is needed.

### Parameters

All parameters use camelCase; unrecognized parameters are rejected.

| Parameter | Required | Description |
| :--- | :--- | :--- |
| `resourceLevel` | No | `Container` sizes each container independently; `Pod` sizes Pod-level resources (`spec.resources`) from combined container usage. Defaults to `Container`. |
| `containers` | No | Comma-separated container names to size (for example, `agent,reloader`). Cannot be used with `resourceLevel: Pod`. Defaults to all regular containers. |
| `controlledResources` | No | Comma-separated subset of `cpu` and `memory` to manage. Defaults to `cpu,memory`. |
| `cpuPercentile`, `memoryPercentile` | No | Usage percentile to target (`p0` to `p100`, for example `p90` or `p99`). Defaults to `p90`. |
| `cpuHalfLife`, `memoryHalfLife` | No | How quickly older usage loses weight, using `s`, `m`, or `h` units (for example, `6h`, `24h`, `168h`). Defaults to `24h`. |
| `cpuSafetyMargin`, `memorySafetyMargin` | No | Multiplier (`> 0`) applied to the target percentile for headroom. Defaults to `1.15`. |
| `cpuLimitRatio`, `memoryLimitRatio` | No | Multiplier (`>= 1`) applied to recommended requests to set limits. Unset by default (limits omitted). |
| `minCpu`, `maxCpu` | No | Lower (`>= 0`) and upper (`> 0`) bounds for CPU requests (`minCpu <= maxCpu`). Floor defaults to `10m`; ceiling is unbounded. |
| `minMemory`, `maxMemory` | No | Lower (`>= 0`) and upper (`> 0`) bounds for memory requests (`minMemory <= maxMemory`). Floor defaults to `10Mi`; ceiling is unbounded. |
| `oomBumpUpRatio` | No | Multiplier (`>= 1`) applied to the memory size at OOM time to compute the new memory floor. Defaults to `1.2`. |
| `oomMinBumpUp` | No | Minimum memory added (`>= 0`, Kubernetes quantity) above the OOM baseline after an OOM kill. Defaults to `100Mi`. |

## Example

This example rightsizes every container in the `node-agent` DaemonSet per node,
using a higher percentile and longer memory window so memory spikes are
remembered longer than short CPU bursts:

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
    - recommender: daemonset
      name: agent_sizer
      params:
        cpuPercentile: "p90"
        cpuHalfLife: "12h"
        cpuSafetyMargin: "1.15"
        memoryPercentile: "p95"
        memoryHalfLife: "48h"
        memorySafetyMargin: "1.2"
        minCpu: "50m"
        maxCpu: "2"
        minMemory: "64Mi"
        maxMemory: "1Gi"
```

See [samples/manifests/daemonset-vertical.yaml][daemonset-sample] for a
complete runnable manifest.


<!-- References -->

[daemonset-sample]: ../../../samples/manifests/daemonset-vertical.yaml
