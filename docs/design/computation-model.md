# Metric computation model

## Definition

The computation model defines the aggregation rules turning a _raw metric_ into
a _control metric_.

> [NOTE!]
> See [this document](metrics.md) for an overview of the different types of
> metrics.

## Aggregation

### Types of cross-series aggregation

#### CPU and memory utilization

One can use the `Utilization` operator to aggregate the container dimension
across timeseries.

This turns timeseries containing the CPU or memory usage metrics for containers
in a Pod into a Pod utilization (i.e. a percentage representing the ratio
between the CPU or memory usage and the assigned [container resource request]).

For example, this is a typical metric definition used to drive horizontal
autoscaling based on CPU utilization. It allows one to keep the load of Pods in
a Deployment around a given value (e.g. 80%). It first computes the CPU
utilization of all Pods, then averages them.

```yaml
metrics:
- name: cpu_utilization
  provider: kubelet
  params:
    type: cpu
  aggregation:
    series:
    - op: Utilization
      label: xas.dev/container
    - op: Avg
      label: xas.dev/pod
```

The `Utilization` operator supports [Pod-level resource requests]. It is an
error to use it with a sample that's not tagged as a `cpu` or `memory` metric.

Note that since this operator requires to retrieve resource requests, it
requires both a Pod and container label.


<!-- References -->

[container resource request]: https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#requests-and-limits
[Pod-level resource requests]: https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#pod-level-resource-specification
