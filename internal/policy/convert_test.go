package policy

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
)

func TestSplitAPIVersion(t *testing.T) {
	tests := []struct {
		in          string
		wantGroup   string
		wantVersion string
	}{
		{in: "apps/v1", wantGroup: "apps", wantVersion: "v1"},
		{in: "v1", wantGroup: "", wantVersion: "v1"},
		{in: "", wantGroup: "", wantVersion: ""},
	}
	for _, tc := range tests {
		g, v := SplitAPIVersion(tc.in)
		if g != tc.wantGroup || v != tc.wantVersion {
			t.Errorf("SplitAPIVersion(%q) = (%q, %q), want (%q, %q)", tc.in, g, v, tc.wantGroup, tc.wantVersion)
		}
	}
}

func TestMetricsToProto(t *testing.T) {
	if got := MetricsToProto(nil); got != nil {
		t.Fatalf("MetricsToProto(nil) = %v, want nil", got)
	}

	grace := metav1.Duration{Duration: 30 * time.Second}
	in := []xasv1.MetricDefinition{
		{
			Name:     "cpu",
			Provider: "core-node",
			Params:   map[string]string{"resource": "cpu"},
			Scope:    "Global",
			Label:    &xasv1.LabelFiltering{Filter: map[string]string{"app": "web"}, Drop: []string{"uid"}},
			Eligibility: &xasv1.Eligibility{
				StartupSamples:     false,
				StartupGracePeriod: &grace,
			},
			Aggregation: &xasv1.Aggregation{
				Series: []xasv1.SeriesAggregation{
					{Op: "Avg", Label: "xas.dev/pod"},
				},
			},
		},
		{
			Name:     "mem",
			Provider: "core-node",
			Aggregation: &xasv1.Aggregation{
				Temporal: &xasv1.TemporalAggregation{
					Op:     "DecayingDistribution(100Mi,p90)",
					Window: metav1.Duration{Duration: 24 * time.Hour},
				},
				Series: []xasv1.SeriesAggregation{
					{Op: "Max", Label: "xas.dev/container"},
				},
			},
		},
		{
			Name:     "last_gauge",
			Provider: "core-node",
			Aggregation: &xasv1.Aggregation{
				Temporal: &xasv1.TemporalAggregation{
					Op: "Last", // Zero Window must remain unset on proto.
				},
			},
		},
	}

	want := []*pb.MetricDefinition{
		pb.MetricDefinition_builder{
			Name:     new("cpu"),
			Provider: new("core-node"),
			Params:   map[string]string{"resource": "cpu"},
			Scope:    new("Global"),
			Label:    pb.LabelFiltering_builder{Filter: map[string]string{"app": "web"}, Drop: []string{"uid"}}.Build(),
			Eligibility: pb.MetricDefinition_Eligibility_builder{
				StartupSamples:     new(false),
				StartupGracePeriod: durationpb.New(30 * time.Second),
			}.Build(),
			Aggregation: pb.Aggregation_builder{
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
				},
			}.Build(),
		}.Build(),
		pb.MetricDefinition_builder{
			Name:     new("mem"),
			Provider: new("core-node"),
			Scope:    new(""),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(100Mi,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Max"), Label: new("xas.dev/container")}.Build(),
				},
			}.Build(),
		}.Build(),
		pb.MetricDefinition_builder{
			Name:     new("last_gauge"),
			Provider: new("core-node"),
			Scope:    new(""),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op: new("Last"),
				}.Build(),
			}.Build(),
		}.Build(),
	}

	got := MetricsToProto(in)
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("MetricsToProto() mismatch (-want +got):\n%s", diff)
	}
	if got[2].GetAggregation().GetTemporal().HasWindow() {
		t.Errorf("Zero-window TemporalAggregation set Window = %v, want unset", got[2].GetAggregation().GetTemporal().GetWindow())
	}
}
