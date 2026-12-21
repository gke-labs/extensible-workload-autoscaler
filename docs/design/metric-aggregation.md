# Metric aggregation

> [!NOTE]
> Refer to the [metrics design document](metrics.md) for an overview of the
> different xAS metric types.

_Metric aggregation_ is the mechanism of turning a _raw metric_ (i.e. a metric
as emitted by a metric provider) into a _control metric_ (i.e. a synthetic
metric used by recommenders).

For example, it can turn CPU usage metrics from different Pods into a
unique number describing an average workload CPU utilization.

This document describes the _aggregation engine_ performing this operation.

## API: Aggregation in ScalingPolicy

Looking at a sample metric definition:

```yaml
metrics:
- name: "cpu_utilization"
  provider: kubelet
  params:
    type: cpu
  aggregation:
    temporal:
      op: Max
      window: "1m"
    series:
      - label: xas.dev/container
        op: Utilization
      - label: xas.dev/pod
        op: Avg
```

In this example, `cpu_utilization` is a control metric. The `provider` and
`params` fields configure a corresponding metric provider and determine what raw
metrics will be received by the aggregation engine.

Typical metric providers emit metric samples every few seconds. Those metric
samples can have 0, 1, or several labels. For a given control metric, all
samples must have the same label keys: it is not permitted for some samples to
carry e.g. a `namespace` label while others don't.

The operation turning these raw metrics into a control metric is defined via
the `aggregation` field. It describes _temporal_ and _cross-series_
aggregations.

## Temporal and cross-series aggregation

The aggregation starts by first aggregating each time series over a time window,
for example only retaining the maximum value of the metric over the last minute.

The second step is a cross time-series aggregation, reducing the values
calculated by the temporal aggregation into (typically) a unique gauge value.
This step is typically used to aggregate per-Pod time series (e.g. Pod memory
utilization) into a workload average.

### Temporal aggregation

The samples emitted by metric providers are sliced into time series, and
retained over a time window of at most 1 minute. The samples included in
the window are aggregated using an operator such as 'Avg' which would compute
their average.

The aggregation engine tries to limit memory consumption and only keeps in
memory the samples needed to compute the expected result. It however always
retains at least the last sample to help with debugging and observability.

#### API: Temporal aggregation in ScalingPolicy

Users define temporal aggregations via the `spec.metrics[].aggregation.temporal`
field. For example:

```yaml
aggregation:
  temporal:
    op: Max
    window: "1m"
```

The `op` field defines the aggregation operator, `window` the time window (in
[Go's duration format]).

#### Supported operators

A _temporal aggregation operator_ is a function taking raw metric samples held
in the window as arguments, and emitting a unique sample as a value.

The table below lists all supported operators. Most operators require raw
metrics of a given type: for example, the `Rate` operator only makes sense to
convert _counters_ to a rate-of-change (i.e. _gauges_ and _histograms_ are not
supported).

| Operator | Supported raw metric type | Result type | Description |
| --- | --- | --- | --- |
| `Max` | Gauge | Gauge | Maximum value |
| `Min` | Gauge | Gauge | Minimum value |
| `Avg` | Gauge | Gauge | Average value |
| `Latest` | Gauge and Histogram | Gauge or Histogram | Latest (most recent) received sample |
| `Rate` | Counter | Gauge | Rate of change per second |
| `DecayingDistribution`<br>`(<bucket>,<percentile>)` | Gauge | Gauge | Percentile calculated over a decaying distribution.<br>`<bucket>` is the distribution bucket size, `<percentile>` is the computed percentile (prefixed by `p`, e.g. `p95`).<br>The `window` field specifies the decay half-life. |

#### Default aggregation

If the `spec.metrics[].aggregation.temporal` field is left unset, the default is
"Latest" (i.e. only the latest, most recent sample is taken into account)
for gauge and histogram metrics, and "Rate" over a 1 minute window for counters.

### Cross time series aggregation

After temporal aggregation outputs one sample per time series, this step
aggregates those outputs into a control metric value.

#### API: Cross time series aggregation in ScalingPolicy

Cross time series aggregation is defined via the
`spec.metrics[].aggregation.series` field. For example:

```yaml
series:
  - label: xas.dev/container
    op: Utilization
  - label: xas.dev/pod
    op: Avg
```

It is composed of a series of entries composed of a `label` and `op`
field. Each entry is applied one after another, in the order they are defined.

One entry removes the label referred to by the `label` field. It then merges all
the time series such that their remaining labels have the same value. The
merging operator is specified by the `op` field.

If an entry does not specify a `label` field, it removes all remaining labels.

#### Control metric dimension

Each entry under the `series` field removes a time series label. Removing all
the labels leaves a unique, dimensionless value such as for example an average
CPU utilization for the whole workload.

Leaving exactly one label for a uni-dimensional control metric is permitted.
This is useful for example to control metrics sent to recommenders that require
one value per Pod, or one value per cluster node.

Given this, aggregation must be set up so that only 0 or 1 labels remain.

#### Supported operators

A _cross time series aggregation operator_ is a function taking a set of
metric samples (one per time series) as arguments, and emitting a unique gauge
sample as a value.

The table below lists all supported operators. Most operators only support input
metric samples of a given type: for example, the `Sum` operator only makes sense
when merging gauges (not histograms).

| Operator | Supported input metric type | Description |
| --- | --- | --- |
| `Max` | Gauge | Maximum value |
| `Min` | Gauge | Minimum value |
| `Sum` | Gauge | Sum of all values |
| `Avg` | Gauge and Histogram | Average value. For histograms, computes a weighted average. |
| `Utilization` | Gauge[^1] | A Pod CPU or memory utilization. When aggregating the time series corresponding to containers in a Pod, computes this Pod utilization (i.e. the ratio between a resource usage and request). It supports common [container resources] as well as [Pod-level resources].<br><br>This operator requires metrics with of both `xas.dev/pod` and `xas.dev/container` labels |

#### Default aggregation

If the `spec.metrics[].aggregation.series` field is not set, no cross time
series aggregation is performed.


<!-- References -->

[Go's duration format]: https://pkg.go.dev/time#ParseDuration
[container resources]: https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#requests-and-limits
[Pod-level resources]: https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#pod-level-resource-specification
[^1]: Must be a CPU or memory usage metric as emitted by the Kubelet metric
    provider.
