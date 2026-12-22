package log

import (
	"log/slog"
	"reflect"

	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// Common structured logging attribute keys shared across xAS components.
	ClusterKey   = "cluster"
	ErrKey       = "error"
	MetricKey    = "metric"
	OwnerKey     = "metricOwner"
	PodKey       = "pod"
	ContainerKey = "container"
	PolicyKey    = "policy"
)

// ErrAttr returns a [slog.Attr] for an error.
func ErrAttr(err error) slog.Attr {
	return slog.Any(ErrKey, err)
}

// ClusterAttr returns a [slog.Attr] for a cluster name.
func ClusterAttr(cluster string) slog.Attr {
	return slog.String(ClusterKey, cluster)
}

// MetricAttr returns a [slog.Attr] for a metric name.
func MetricAttr(metric string) slog.Attr {
	return slog.String(MetricKey, metric)
}

// OwnerAttr returns a [slog.Attr] for a metric owner (recommender name).
func OwnerAttr(owner string) slog.Attr {
	if owner == "" {
		return slog.Attr{} // Omitted by slog
	}
	return slog.String(OwnerKey, owner)
}

// PodAttr returns a [slog.Attr] for a Pod.
func PodAttr(pod ObjectRef) slog.Attr {
	return slog.Any(PodKey, pod)
}

// ContainerAttr returns a [slog.Attr] for a container.
func ContainerAttr(container string) slog.Attr {
	return slog.String(ContainerKey, container)
}

// PolicyAttr returns a [slog.Attr] for a ScalingPolicy.
func PolicyAttr(policy ObjectRef) slog.Attr {
	return slog.Any(PolicyKey, policy)
}

// ObjectRef references a Kubernetes object.
type ObjectRef struct {
	name      string
	namespace string
}

// KObj returns [ObjectRef] from a Kubernetes object.
func KObj(obj v1.Object) ObjectRef {
	if obj == nil {
		return ObjectRef{}
	}
	if val := reflect.ValueOf(obj); val.Kind() == reflect.Pointer && val.IsNil() {
		return ObjectRef{}
	}

	return ObjectRef{
		name:      obj.GetName(),
		namespace: obj.GetNamespace(),
	}
}

// KRef returns [ObjectRef] from name and namespace.
func KRef(namespace, name string) ObjectRef {
	return ObjectRef{
		name:      name,
		namespace: namespace,
	}
}

// LogValue implements slog.LogValuer.
//
// In JSON, formats as: `{name: "my-name", namespace: "my-namespace"}`.
func (ref ObjectRef) LogValue() slog.Value {
	ns := ref.namespace
	if ns == "" {
		ns = "default"
	}
	return slog.GroupValue(slog.String("name", ref.name), slog.String("namespace", ns))
}

var _ slog.LogValuer = ObjectRef{}
