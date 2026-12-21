package aggregation

import (
	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// SeriesTransform modifies an aggregate in-place.
type SeriesTransform func(workload map[string]*pb.PodState, agg *SeriesAggregate, resourceName string)

// ContainerResourceWeightedTransform weights a container's sample by its share
// of the pod requests for resourceName. Aggregates must be weightable.
func ContainerResourceWeightedTransform(workload map[string]*pb.PodState, agg *SeriesAggregate, resourceName string) {
	weight := containerWeight(workload[agg.labels[label.Pod]], agg.labels[label.Container], resourceName)
	agg.sample.Value *= weight
}

// weightable reports whether an aggregate can take part in a request-weighted
// rollup: either it already describes the pod as a whole, or its container
// declares a request for resourceName.
func weightable(workload map[string]*pb.PodState, agg *SeriesAggregate, resourceName string) bool {
	containerName := agg.labels[label.Container]
	return containerName == "" || containerWeight(workload[agg.labels[label.Pod]], containerName, resourceName) > 0
}

// ReplicaAverageTransform reports a policy-wide aggregate (one not bound to a
// pod, e.g. an external metric such as a queue length) per ready replica, like
// the average of per-pod aggregates. Aggregates bound to a pod are left untouched.
func ReplicaAverageTransform(workload map[string]*pb.PodState, agg *SeriesAggregate, _ string) {
	agg.sample.Value /= float64(max(1, readyReplicas(workload)))
}

// readyReplicas returns the number of ready pods of the workload.
func readyReplicas(workload map[string]*pb.PodState) int {
	n := 0
	for _, p := range workload {
		if p.GetIsReady() {
			n++
		}
	}
	return n
}

// containerWeight returns the share of the pod's total request for
// resourceName that is requested by the container called containerName, as a
// weight in the [0, 1] range.
//
// Weighting a per-container resource value (e.g. a usage/request ratio) by
// this share makes the sum of the weighted values of the pod's containers
// equal to the pod-level value.
//
// Only containers declaring a valid (parseable, positive) request for the
// resource count towards the pod's total.
//
// An empty containerName denotes a sample that already describes the pod as a
// whole, which keeps the full weight of 1.
func containerWeight(pod *pb.PodState, containerName, resourceName string) float64 {
	if containerName == "" {
		return 1
	}
	var request, total float64
	for _, c := range pod.GetContainers() {
		v, ok := parseResourceRequest(c.GetRequests(), resourceName)
		if !ok {
			continue
		}
		total += v
		if c.GetName() == containerName {
			request = v
		}
	}
	if total <= 0 {
		return 0
	}
	return request / total
}
