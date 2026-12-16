package log

import (
	"log/slog"
	"reflect"

	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PodAttr returns a [slog.Attr] for a pod.
func PodAttr(pod ObjectRef) slog.Attr {
	return slog.Any("pod", pod)
}

// ErrAttr returns a [slog.Attr] for an error.
func ErrAttr(err error) slog.Attr {
	return slog.Any("error", err)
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
