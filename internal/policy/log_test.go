package policy

import (
	"log/slog"
	"testing"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
)

func TestLogAttr(t *testing.T) {
	tests := []struct {
		name string
		id   ID
		want slog.Attr
	}{
		{
			name: "with_namespace",
			id:   ID{Cluster: "c1", Namespace: "my-ns", Name: "my-policy"},
			want: log.PolicyAttr(log.KRef("my-ns", "my-policy")),
		},
		{
			name: "without_namespace",
			id:   ID{Cluster: "c1", Name: "my-policy"},
			want: log.PolicyAttr(log.KRef("", "my-policy")),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := LogAttr(tt.id); !got.Equal(tt.want) {
				t.Errorf("LogAttr(%v) = %v, want %v", tt.id, got, tt.want)
			}
		})
	}
}
