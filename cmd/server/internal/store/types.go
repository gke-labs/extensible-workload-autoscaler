package store

import (
	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

// metricID identifies the metric whose state is tracked. A metric is
// identified by the <name, owner> pair: its name is only unique within its
// owner. Policy-wide metrics have no owner.
type metricID struct {
	// name is the name of the metric.
	name string
	// owner is the name of the recommender owning the metric, or empty for
	// policy-wide metrics.
	owner string
}

// newMetricID returns the ID of the metric defined by def.
func newMetricID(def *pb.MetricDefinition) metricID {
	return metricID{name: def.GetName(), owner: def.GetOwner()}
}

// String returns "<owner>/<name>" for owned metrics and the bare
// name for policy-wide metrics.
func (id metricID) String() string {
	if id.owner == "" {
		return id.name
	}
	return id.owner + "/" + id.name
}

// MarshalText implements encoding.TextMarshaler so that maps keyed by metricID
// can be serialized to JSON (e.g. by the state dump).
func (id metricID) MarshalText() ([]byte, error) {
	return []byte(id.String()), nil
}
