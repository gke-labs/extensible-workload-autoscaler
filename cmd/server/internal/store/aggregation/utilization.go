package aggregation

import (
	"math"

	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

const (
	// OpUtilization is the resource utilization cross-series aggregation operator.
	OpUtilization = "Utilization"
)

// IsUtilizationResource reports whether resourceName is a Kubernetes resource
// supported by the Utilization operator ("cpu" or "memory").
func IsUtilizationResource(resourceName string) bool {
	return resourceName == "cpu" || resourceName == "memory"
}

// UsesUtilization reports whether def uses the Utilization cross-series
// aggregation operator.
func UsesUtilization(def *pb.MetricDefinition) bool {
	for _, s := range def.GetAggregation().GetSeries() {
		if s.GetOp() == OpUtilization {
			return true
		}
	}
	return false
}

type containerUsage struct {
	container string
	usage     float64
}

type utilizationGroup struct {
	pod          *pb.PodState
	labels       map[string]string
	resourceName string
	entries      []containerUsage
	conflict     bool
}

// NewResourceUtilizationStep returns a pipeline step that aggregates the
// container dimension of usage series into pod utilization (usage / request),
// using each series' resource name ("cpu" or "memory").
//
// Series without a supported resource name ("cpu" or "memory"), missing either
// xas.dev/pod or xas.dev/container, or belonging to a pod absent from workload
// or lacking positive requests for the resource, are dropped.
func NewResourceUtilizationStep() SeriesAggregationStep {
	return func(aggregates []*SeriesAggregate, workload map[string]*pb.PodState) []*SeriesAggregate {
		groups := make(map[model.SeriesID]*utilizationGroup)
		for _, agg := range aggregates {
			if !IsUtilizationResource(agg.resourceName) {
				continue
			}
			podName := agg.labels[label.Pod]
			containerName := agg.labels[label.Container]
			if podName == "" || containerName == "" {
				continue
			}
			pod := workload[podName]
			if pod == nil {
				continue
			}
			delete(agg.labels, label.Container)
			id := model.NewSeriesID(agg.labels)
			g, ok := groups[id]
			if !ok {
				g = &utilizationGroup{
					pod:          pod,
					labels:       agg.labels,
					resourceName: agg.resourceName,
				}
				groups[id] = g
			} else if g.resourceName != agg.resourceName {
				g.conflict = true
				continue
			}
			g.entries = append(g.entries, containerUsage{
				container: containerName,
				usage:     agg.sample.Value,
			})
		}

		result := make([]*SeriesAggregate, 0, len(groups))
		for _, g := range groups {
			if g.conflict {
				continue
			}
			util, ok := podUtilization(g.pod, g.entries, g.resourceName)
			if !ok {
				continue
			}
			result = append(result, &SeriesAggregate{
				labels:       g.labels,
				resourceName: g.resourceName,
				sample:       model.Sample{Value: util},
			})
		}
		return result
	}
}

// podUtilization computes the utilization ratio (usage / request) of a pod for
// resourceName from its containers' usage values.
//
// If the pod declares a valid positive pod-level request for resourceName, the
// usage of all containers is summed and divided by the pod-level request.
// Otherwise, only containers declaring a valid positive request for
// resourceName contribute to both total usage and total request. It reports
// false when no positive request is available.
func podUtilization(pod *pb.PodState, entries []containerUsage, resourceName string) (float64, bool) {
	if len(entries) == 0 {
		return 0, false
	}
	if podReq, ok := parseResourceRequest(pod.GetRequests(), resourceName); ok {
		var totalUsage float64
		for _, e := range entries {
			totalUsage += e.usage
		}
		return totalUsage / podReq, true
	}

	containerReqs := make(map[string]float64, len(pod.GetContainers()))
	for _, c := range pod.GetContainers() {
		if req, ok := parseResourceRequest(c.GetRequests(), resourceName); ok {
			containerReqs[c.GetName()] = req
		}
	}

	var totalUsage, totalReq float64
	for _, e := range entries {
		req, ok := containerReqs[e.container]
		if !ok {
			continue
		}
		totalUsage += e.usage
		totalReq += req
	}
	if totalReq <= 0 {
		return 0, false
	}
	return totalUsage / totalReq, true
}

// parseResourceRequest returns the requested quantity of resourceName from
// requests as a float64, reporting false if missing, unparseable, or
// non-positive.
func parseResourceRequest(requests map[string]string, resourceName string) (float64, bool) {
	raw, ok := requests[resourceName]
	if !ok {
		return 0, false
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return 0, false
	}
	v := q.AsApproximateFloat64()
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}
