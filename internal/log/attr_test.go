package log

import (
	"errors"
	"log/slog"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAttrs(t *testing.T) {
	ref := ObjectRef{name: "my-pod", namespace: "my-ns"}
	err := errors.New("some error")

	tests := []struct {
		name string
		got  slog.Attr
		want slog.Attr
	}{
		{
			name: "PodAttr",
			got:  PodAttr(ref),
			want: slog.Any("pod", ref),
		},
		{
			name: "ErrAttr",
			got:  ErrAttr(err),
			want: slog.Any("error", err),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.got.Equal(tt.want) {
				t.Errorf("got %v, want %v", tt.got, tt.want)
			}
		})
	}
}

func TestObjectRef(t *testing.T) {
	tests := []struct {
		name string
		ref  ObjectRef
		want slog.Value
	}{
		{
			name: "kref",
			ref:  KRef("my-ns", "my-name"),
			want: slog.GroupValue(slog.String("name", "my-name"), slog.String("namespace", "my-ns")),
		},
		{
			name: "kref_without_namespace",
			ref:  KRef("", "my-name"),
			want: slog.GroupValue(slog.String("name", "my-name"), slog.String("namespace", "default")),
		},
		{
			name: "kobj",
			ref: KObj(&metav1.ObjectMeta{
				Name:      "my-name",
				Namespace: "my-ns",
			}),
			want: slog.GroupValue(slog.String("name", "my-name"), slog.String("namespace", "my-ns")),
		},
		{
			name: "kobj_nil",
			ref:  KObj(nil),
			want: slog.GroupValue(slog.String("name", ""), slog.String("namespace", "default")),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.ref.LogValue()
			if !got.Equal(tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}
