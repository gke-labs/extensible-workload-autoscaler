package policy

import (
	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

// ID uniquely identifies a ScalingPolicy across clusters.
type ID struct {
	// Cluster is the name of the cluster the policy belongs to.
	Cluster string
	// Namespace is the namespace of the policy.
	Namespace string
	// Name is the name of the policy.
	Name string
}

// IDFromProto returns the ID identified by id.
func IDFromProto(id *pb.PolicyId) ID {
	return ID{Cluster: id.GetClusterName(), Namespace: id.GetNamespace(), Name: id.GetName()}
}

// Proto returns the proto PolicyId identifying the policy.
func (id ID) Proto() *pb.PolicyId {
	return pb.PolicyId_builder{
		ClusterName: new(id.Cluster),
		Namespace:   new(id.Namespace),
		Name:        new(id.Name),
	}.Build()
}

// String returns "<cluster>/<namespace>/<name>".
func (id ID) String() string {
	return id.Cluster + "/" + id.Namespace + "/" + id.Name
}

// MarshalText implements encoding.TextMarshaler, so that an ID is logged and
// JSON-encoded (including as a map key) as its String form.
func (id ID) MarshalText() ([]byte, error) {
	return []byte(id.String()), nil
}
