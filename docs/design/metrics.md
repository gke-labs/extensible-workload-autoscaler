# Autoscaling metrics

## Overview

Autoscaling is driven by metrics, typically collected from the workload being
autoscaled. Those metrics need to be aggregated before they can be used to
compute a horizontal or vertical autoscaling decision.

## Raw metrics

The metrics emitted by Pods/containers are called _raw metrics_. A typical
example is a _CPU usage metric_ emitted for each container of a given workload's
Pods.

Before they can drive an autoscaling decision, raw metrics are aggregated. For
example, the CPU usage of all the containers a workload is composed of could be
averaged to get a single number: the average CPU usage per Pod.

This aggregated metric is called a _control metric_.

## Control metrics

A _control metric_ is a metric received by components responsible for providing
autoscaling recommendations.

In most cases, it's a single number summarizing the behavior of the workload:
for example, the average per-Pod CPU utilization, or the amount of memory used
on average by the `httpd` container across all Pods.

### Granular control metrics

More rarely an autoscaling decision can't be made based on a single number. For
example, when vertically autoscaling Pods of a DaemonSet, one typically wants
Pods landing on busier nodes to be assigned more resources. To accomplish this,
the recommendation logic needs more than a single scalar per workload; it
requires metrics to be split per node.

In this case, the control metric can be sliced by label. In the DaemonSet
example, the label would specify the node the control metric relates to.

## Metric labels

Metrics can be associated with multiple dimensions, such as the HTTP method
(e.g. GET, POST) for a metric reporting an HTTP server latency. Those dimensions
correspond to _labels_.

There are 2 well-known labels corresponding to Kubernetes concepts:

* `xas.dev/pod`: The name of the Pod the metric is associated with.
* `xas.dev/container`: The name of the container the metric is associated with.

When a Kubernetes object label is assigned to a metric, the label key and value
stay identical. For example, when a metric is associated with the name of a
node, it should receive a `kubernetes.io/hostname` label.

A _CPU usage_ metric originating from Pod `pod1` and container `httpd` running
on node `node1` could be defined in the following way (in
[Prometheus notation]):

```
cpu{"xas.dev/pod"="pod1", "xas.dev/container"="httpd", "kubernetes.io/hostname"="node1"} 1.1
```

> [!NOTE]
> This is just an example: unless explicitly asked, CPU metrics are not
> annotated with a node name.


<!-- References -->

[Prometheus notation]: https://prometheus.io/docs/concepts/data_model/#notation
