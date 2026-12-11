# xAS User Guide

## Installing xAS

### Installing on an Existing Cluster (e.g. GKE)

#### Prerequisites

-   A Kubernetes cluster (such as GKE Standard or GKE Autopilot; Kubernetes
    >= 1.33 is recommended for in-place vertical pod resizing).
-   `kubectl` configured to point to your cluster.
-   Go (to build images with `ko`, invoked automatically via `hack/run-tool.sh`)
    and a container registry your cluster can pull from (for example, Google
    Cloud Artifact Registry).

#### Build, Push, and Deploy (GKE Example)

1.  Create a container registry and configure authentication:

    ```sh
    export PROJECT_ID="<your-gcp-project>"
    export REGION="<your-gcp-region>"
    export CLUSTER_NAME="<your-gke-cluster>"

    gcloud artifacts repositories create xas \
      --repository-format=docker \
      --location="${REGION}" \
      --project="${PROJECT_ID}"

    gcloud auth configure-docker "${REGION}-docker.pkg.dev"
    ```

2.  Point `kubectl` at your cluster, then build, push, and deploy xAS:

    ```sh
    gcloud container clusters get-credentials "${CLUSTER_NAME}" \
      --region="${REGION}" \
      --project="${PROJECT_ID}"

    export KO_DOCKER_REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/xas"
    ./hack/deploy.sh
    ```

3.  Verify that all xAS components are running in the `xas-system` namespace:

    ```sh
    kubectl get pods -n xas-system
    ```

4.  To uninstall xAS:

    ```sh
    kubectl delete -f manifests/xas-core-cluster-metrics-provider.yaml \
      -f manifests/xas-core-node-metrics-provider.yaml \
      -f manifests/xas-core-recommenders.yaml \
      -f manifests/xas-server.yaml \
      -f manifests/crd/
    ```

### Local Development with KinD

To run locally on a [KinD](https://kind.sigs.k8s.io/#installation-and-usage)
cluster without an external container registry:

```sh
# Create a KinD cluster.
./hack/create-kind-cluster.sh

# Build and deploy xAS.
./hack/deploy.sh

# Optionally deploy the metrics-server (enables `kubectl top`).
./hack/deploy-metrics-server.sh

# Deploy the samples.
kubectl apply -f samples/manifests

# Observe a sample scaling policy.
kubectl describe scalingpolicy kubelet-cpu -n sample-kubelet-cpu
```

Re-run `./hack/deploy.sh` after code or CRD changes. To delete the KinD cluster,
run `./hack/delete-kind-cluster.sh`.

## Description of the `ScalingPolicy` Resource

With xAS, autoscaling is configured using `ScalingPolicy` objects.

They define what to scale (e.g., a Deployment), the metrics on which the
autoscaling decision is based, and how to turn metrics into scaling
recommendations.

### Defining the Autoscaling Target

Similarly to
[`HorizontalPodAutoscaler`](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/)
objects, one starts by defining the autoscaling *target*, i.e. an object with a
[`scale` subresource](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#scale-subresource)
whose `replicas` field will be updated by the autoscaler.

For horizontal scaling, the policy can also specify the target's minimum and
maximum number of replicas under `spec.horizontal`.

### Defining Autoscaling Metrics

Metrics are defined in the `spec.metrics` section of the `ScalingPolicy`.

Metrics come from various, pluggable *metric providers*. Each must have a name
that is unique within the `ScalingPolicy` object. The metric provider is given
configuration parameters via a string-to-string map; it is the responsibility of
the provider to define which parameters are expected. xAS pre-defines a handful
of core metric providers, such as the *kubelet* provider for CPU and memory
metrics.

Metric providers emit metrics of a given *type* (i.e. *gauge*, *counter* or
*histogram*), and can optionally hold *labels* (i.e. a set of key/value pairs).
Since ultimately autoscaling decisions are based on a single number for each
metric, xAS includes a metrics processing pipeline that aggregates raw data into
a single number, known as a *control metric*.

In practice, this aggregation step typically takes the form of an `aggregation`
field with values such as "Avg" to compute the average across all the pods.

### Defining Recommenders

Recommenders read metrics and provide scaling recommendations. For example, they
can read pods CPU usage, compare it to a target value, and propose a new replica
count. They are defined via the `scaling` field of the `ScalingPolicy`, each
containing configuration parameters via a string-to-string map. Recommenders can
run in `DryRun` mode, in which case their recommendations are computed and
displayed, but otherwise ignored.

Similarly to metric providers, new recommenders can be added to xAS as pluggable
components. Out of the box, xAS provides two recommenders:

-   *Linear*: Implements a logic identical to standard
    `HorizontalPodAutoscaler`, i.e. adjusts the number of replicas linearly
    based on the ratio between the measured vs target metric value.
-   *Cron*: Proposes a fixed replica count based on cron-like expressions.

If multiple recommenders are defined, their recommendations are aggregated using
the *maximum* of all recommendations.

## Monitoring Metric Providers and Recommenders

The `kubectl describe scalingpolicy` command allows you to inspect metric
providers and recommenders.

The `status` field displays, for each recommender, the last recommended value,
as well as the final number of replicas that will be set to the autoscaling
target.

## Example Usage

### Scale Linearly on CPU Utilization

Below is a sample autoscaling policy that scales the Deployment with name
`my-app`. This Deployment must be located in the same namespace as the
`ScalingPolicy` object, i.e. `my-app-ns`.

It is configured to compute the average CPU utilization of the pods associated
with the `my-app` Deployment. A linear scaling policy computes a number of
replicas such that this utilization stays at a 50% target value.

```yaml
apiVersion: xas.io/v1
kind: ScalingPolicy
metadata:
  name: my-app-scaler
  namespace: my-app-ns
spec:
  scaleTargetRef:
    kind: Deployment
    name: my-app
  horizontal:
    minReplicas: 1
    maxReplicas: 10

  metrics:
    - name: "cpu-utilization"
      provider: "kubelet"
      params:
        type: "cpu"
        mode: "utilization"
      gauge:
        aggregation: "Avg"

  scaling:
    - name: "cpu-scale"
      type: "Linear"
      params: { metric: "cpu-utilization", target: "0.5" }
```

### Scale Linearly on Throughput

This example scales based on Prometheus application metrics. The target
`prometheus-rate` Deployment is expected to be composed of pods that expose a
`http_requests_total` metric on the `8080` port of the default `/metrics` HTTP
endpoint.

The `http_requests_total` metric is transformed into a query-per-second (QPS)
metric thanks to a 'rate' transformation over a 1 minute window. The QPS values
from all pods are then summed to obtain the total QPS of the Deployment.

A linear scaling is computed to keep this QPS at a target value of 10 QPS per
pod.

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
      rate:
        window: "1m"
        aggregation: "Sum" # Total QPS across all pods

  scaling:
    - recommender: "linear"
      name: "qps_target"
      params:
        metric: "qps"
        target: "10.0" # Scale to maintain 10 QPS per pod
```
