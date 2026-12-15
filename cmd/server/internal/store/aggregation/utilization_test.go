package aggregation

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

const mib = 1024 * 1024

func TestIsUtilizationResource(t *testing.T) {
	tests := []struct {
		name     string
		resource string
		want     bool
	}{
		{name: "cpu", resource: "cpu", want: true},
		{name: "memory", resource: "memory", want: true},
		{name: "empty", resource: "", want: false},
		{name: "unsupported", resource: "ephemeral-storage", want: false},
		{name: "wrong_case", resource: "CPU", want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsUtilizationResource(tc.resource); got != tc.want {
				t.Errorf("IsUtilizationResource(%q) = %v, want %v", tc.resource, got, tc.want)
			}
		})
	}
}

func TestUsesUtilization(t *testing.T) {
	tests := []struct {
		name string
		def  *pb.MetricDefinition
		want bool
	}{
		{
			name: "nil_definition",
			def:  nil,
			want: false,
		},
		{
			name: "no_aggregation",
			def:  pb.MetricDefinition_builder{Name: new("m"), Gauge: pb.Gauge_builder{}.Build()}.Build(),
			want: false,
		},
		{
			name: "only_sum_and_avg",
			def: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Sum"), Label: new(label.Container)}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
			want: false,
		},
		{
			name: "with_utilization_step",
			def: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new(OpUtilization), Label: new(label.Container)}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := UsesUtilization(tc.def); got != tc.want {
				t.Errorf("UsesUtilization() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestResourceUtilizationStep(t *testing.T) {
	type inputSeries struct {
		labels       map[string]string
		resourceName string
		value        float64
	}
	type wantAggregate struct {
		labels map[string]string
		value  float64
	}

	container := func(name string, requests map[string]string) *pb.ContainerState {
		return pb.ContainerState_builder{
			Name:     new(name),
			Requests: requests,
		}.Build()
	}
	pod := func(name string, podRequests map[string]string, containers ...*pb.ContainerState) *pb.PodState {
		return pb.PodState_builder{
			Name:       new(name),
			IsReady:    new(true),
			Requests:   podRequests,
			Containers: containers,
		}.Build()
	}

	tests := []struct {
		name         string
		resourceName string // default resourceName for inputs that leave it unset
		workload     map[string]*pb.PodState
		inputs       []inputSeries
		want         []wantAggregate
	}{
		{
			name:         "cpu_single_container",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("app", map[string]string{"cpu": "100m"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, value: 0.05},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "cpu_multi_container",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil,
					container("c1", map[string]string{"cpu": "100m"}),
					container("c2", map[string]string{"cpu": "300m"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 0.05},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 0.03},
			},
			want: []wantAggregate{
				// (0.05 + 0.03) / (0.1 + 0.3) = 0.2
				{labels: map[string]string{label.Pod: "p1"}, value: 0.2},
			},
		},
		{
			name:         "cpu_burst_above_request",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("app", map[string]string{"cpu": "100m"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, value: 0.3},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1"}, value: 3.0},
			},
		},
		{
			name:         "cpu_zero_usage",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("app", map[string]string{"cpu": "100m"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, value: 0},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1"}, value: 0},
			},
		},
		{
			name:         "memory_single_container",
			resourceName: "memory",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("app", map[string]string{"memory": "100Mi"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, value: 50 * mib},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "memory_multi_container",
			resourceName: "memory",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil,
					container("c1", map[string]string{"memory": "100Mi"}),
					container("c2", map[string]string{"memory": "300Mi"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 25 * mib},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 175 * mib},
			},
			want: []wantAggregate{
				// (25Mi + 175Mi) / (100Mi + 300Mi) = 0.5
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "cpu_pod_level_request_without_container_requests",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", map[string]string{"cpu": "500m"},
					container("c1", nil),
					container("c2", nil),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 0.1},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 0.15},
			},
			want: []wantAggregate{
				// (0.1 + 0.15) / 0.5 = 0.5
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "cpu_pod_level_request_with_partial_container_requests",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", map[string]string{"cpu": "500m"},
					container("c1", map[string]string{"cpu": "100m"}),
					container("c2", nil),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 0.1},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 0.15},
			},
			want: []wantAggregate{
				// All container usages count against pod-level request: (0.1 + 0.15) / 0.5 = 0.5.
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "cpu_pod_level_request_takes_precedence_over_container_requests",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", map[string]string{"cpu": "1"},
					container("c1", map[string]string{"cpu": "100m"}),
					container("c2", map[string]string{"cpu": "200m"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 0.2},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 0.3},
			},
			want: []wantAggregate{
				// (0.2 + 0.3) / 1.0 = 0.5
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "memory_pod_level_request_without_container_requests",
			resourceName: "memory",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", map[string]string{"memory": "1Gi"},
					container("c1", nil),
					container("c2", nil),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 256 * mib},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 256 * mib},
			},
			want: []wantAggregate{
				// 512Mi / 1Gi = 0.5
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "pod_level_cpu_request_does_not_apply_to_memory",
			resourceName: "memory",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", map[string]string{"cpu": "500m"},
					container("app", map[string]string{"memory": "100Mi"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, value: 50 * mib},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "pod_level_memory_request_does_not_apply_to_cpu",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", map[string]string{"memory": "512Mi"},
					container("app", map[string]string{"cpu": "200m"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, value: 0.1},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "container_without_request_skipped",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil,
					container("c1", map[string]string{"cpu": "200m"}),
					container("c2", map[string]string{"memory": "100Mi"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 0.08},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 0.5},
			},
			want: []wantAggregate{
				// c2 has no CPU request and is skipped: 0.08 / 0.2 = 0.4.
				{labels: map[string]string{label.Pod: "p1"}, value: 0.4},
			},
		},
		{
			name:         "no_requests_drops_pod",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("c1", nil), container("c2", nil)),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 0.1},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 0.2},
			},
			want: nil,
		},
		{
			name:         "zero_and_invalid_requests_ignored",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", map[string]string{"cpu": "0"},
					container("c1", map[string]string{"cpu": "0"}),
					container("c2", map[string]string{"cpu": "invalid"}),
					container("c3", map[string]string{"cpu": "-100m"}),
				),
				"p2": pod("p2", map[string]string{"cpu": "invalid"},
					container("app", map[string]string{"cpu": "100m"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 0.1},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, value: 0.1},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c3"}, value: 0.1},
				{labels: map[string]string{label.Pod: "p2", label.Container: "app"}, value: 0.05},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p2"}, value: 0.5},
			},
		},
		{
			name:         "unknown_container_skipped_without_pod_request",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("c1", map[string]string{"cpu": "100m"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, value: 0.05},
				{labels: map[string]string{label.Pod: "p1", label.Container: "ghost"}, value: 0.5},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1"}, value: 0.5},
			},
		},
		{
			name:         "missing_pod_or_container_label_dropped",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("app", map[string]string{"cpu": "100m"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1"}, value: 0.05},
				{labels: map[string]string{label.Container: "app"}, value: 0.05},
				{labels: map[string]string{"other": "v"}, value: 0.05},
			},
			want: nil,
		},
		{
			name:         "unknown_pod_dropped",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("app", map[string]string{"cpu": "100m"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "missing", label.Container: "app"}, value: 0.05},
			},
			want: nil,
		},
		{
			name:         "missing_or_unsupported_resource_name_dropped",
			resourceName: "",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("app", map[string]string{"cpu": "100m", "memory": "100Mi"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, resourceName: "", value: 0.05},
				{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, resourceName: "ephemeral-storage", value: 0.05},
			},
			want: nil,
		},
		{
			name: "conflicting_resource_names_in_same_group_dropped",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil,
					container("c1", map[string]string{"cpu": "100m", "memory": "100Mi"}),
					container("c2", map[string]string{"cpu": "100m", "memory": "100Mi"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1"}, resourceName: "cpu", value: 0.05},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2"}, resourceName: "memory", value: 50 * mib},
			},
			want: nil,
		},
		{
			name: "distinct_labels_compute_cpu_and_memory_independently",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil, container("app", map[string]string{"cpu": "100m", "memory": "100Mi"})),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "app", "resource": "cpu"}, resourceName: "cpu", value: 0.04},
				{labels: map[string]string{label.Pod: "p1", label.Container: "app", "resource": "memory"}, resourceName: "memory", value: 75 * mib},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1", "resource": "cpu"}, value: 0.4},
				{labels: map[string]string{label.Pod: "p1", "resource": "memory"}, value: 0.75},
			},
		},
		{
			name:         "preserves_extra_labels",
			resourceName: "cpu",
			workload: map[string]*pb.PodState{
				"p1": pod("p1", nil,
					container("c1", map[string]string{"cpu": "100m"}),
					container("c2", map[string]string{"cpu": "100m"}),
				),
			},
			inputs: []inputSeries{
				{labels: map[string]string{label.Pod: "p1", label.Container: "c1", label.Hostname: "node1"}, value: 0.06},
				{labels: map[string]string{label.Pod: "p1", label.Container: "c2", label.Hostname: "node1"}, value: 0.04},
			},
			want: []wantAggregate{
				{labels: map[string]string{label.Pod: "p1", label.Hostname: "node1"}, value: 0.5},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			step := NewSeriesAggregationStep(pb.SeriesAggregation_builder{
				Op:    new(OpUtilization),
				Label: new(label.Container),
			}.Build())

			in := make([]*SeriesAggregate, 0, len(tc.inputs))
			for _, s := range tc.inputs {
				resName := s.resourceName
				if resName == "" {
					resName = tc.resourceName
				}
				in = append(in, &SeriesAggregate{
					labels:       maps.Clone(s.labels),
					resourceName: resName,
					sample:       model.Sample{Value: s.value},
				})
			}

			got := step(in, tc.workload)
			if len(got) != len(tc.want) {
				t.Fatalf("Got %d aggregates (%+v), want %d (%+v)", len(got), got, len(tc.want), tc.want)
			}

			gotByID := make(map[model.SeriesID]*SeriesAggregate, len(got))
			for _, a := range got {
				gotByID[model.NewSeriesID(a.labels)] = a
			}
			for _, w := range tc.want {
				id := model.NewSeriesID(w.labels)
				a, ok := gotByID[id]
				if !ok {
					t.Errorf("Missing aggregate with labels %v; got %+v", w.labels, got)
					continue
				}
				if diff := cmp.Diff(w.labels, a.labels); diff != "" {
					t.Errorf("Labels mismatch (-want +got):\n%s", diff)
				}
				if !cmp.Equal(a.sample.Value, w.value, cmpopts.EquateApprox(0, 1e-9)) {
					t.Errorf("Value for %v = %v, want %v", w.labels, a.sample.Value, w.value)
				}
			}
		})
	}
}

func TestResourceUtilizationPipeline(t *testing.T) {
	newSeries := func(agg SeriesAggregation, def *pb.MetricDefinition, resourceName string, labels map[string]string, samples ...model.Sample) *model.Series {
		w, err := agg.NewTimeWindow(def, model.SampleTypeGauge)
		if err != nil {
			t.Fatalf("NewTimeWindow failed: %v", err)
		}
		s := model.NewSeries(resourceName, labels, model.SampleTypeGauge, w)
		for _, sample := range samples {
			s.AddSample(sample, sample.Timestamp)
		}
		return s
	}

	workload := map[string]*pb.PodState{
		"p1": pb.PodState_builder{
			Name:    new("p1"),
			IsReady: new(true),
			Containers: []*pb.ContainerState{
				pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m", "memory": "100Mi"}}.Build(),
				pb.ContainerState_builder{Name: new("sidecar"), Requests: map[string]string{"cpu": "100m", "memory": "100Mi"}}.Build(),
			},
		}.Build(),
		"p2": pb.PodState_builder{
			Name:     new("p2"),
			IsReady:  new(true),
			Requests: map[string]string{"cpu": "500m", "memory": "500Mi"},
			Containers: []*pb.ContainerState{
				pb.ContainerState_builder{Name: new("app")}.Build(),
				pb.ContainerState_builder{Name: new("sidecar")}.Build(),
			},
		}.Build(),
		"p3": pb.PodState_builder{
			Name:    new("p3"),
			IsReady: new(true),
			Containers: []*pb.ContainerState{
				pb.ContainerState_builder{Name: new("app")}.Build(),
			},
		}.Build(),
	}

	t.Run("cpu_utilization_then_pod_avg", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("cpu_utilization"),
			Aggregation: pb.Aggregation_builder{
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new(OpUtilization), Label: new(label.Container)}.Build(),
					pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
				},
			}.Build(),
		}.Build()

		agg := CreateSeriesAggregation(def, model.SampleTypeGauge, "cpu", nil)
		// p1: (0.08 + 0.04) / (0.1 + 0.1) = 0.6
		s1 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p1", label.Container: "app"}, model.Sample{Timestamp: t0, Value: 0.08})
		s2 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p1", label.Container: "sidecar"}, model.Sample{Timestamp: t0, Value: 0.04})
		// p2 (pod-level 500m): (0.15 + 0.05) / 0.5 = 0.4
		s3 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p2", label.Container: "app"}, model.Sample{Timestamp: t0, Value: 0.15})
		s4 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p2", label.Container: "sidecar"}, model.Sample{Timestamp: t0, Value: 0.05})
		// p3: no requests -> dropped before Avg.
		s5 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p3", label.Container: "app"}, model.Sample{Timestamp: t0, Value: 0.9})

		res := agg.Reduce(slices.Values([]*model.Series{s1, s2, s3, s4, s5}), workload, t0)
		// Avg(0.6, 0.4) = 0.5
		if len(res) != 1 || len(res[0].labels) != 0 || !cmp.Equal(res[0].sample.Value, 0.5, cmpopts.EquateApprox(0, 1e-9)) {
			t.Fatalf("Got %+v, want single global aggregate with value 0.5", res)
		}
		if s1.Labels[label.Container] != "app" || s1.Labels[label.Pod] != "p1" {
			t.Errorf("Series.Labels mutated by Reduce: %v", s1.Labels)
		}
	})

	t.Run("memory_utilization_with_temporal_max_and_hostname", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("mem_utilization"),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("Max"),
					Window: durationpb.New(time.Minute),
				}.Build(),
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new(OpUtilization), Label: new(label.Container)}.Build(),
					pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
				},
			}.Build(),
		}.Build()

		agg := CreateSeriesAggregation(def, model.SampleTypeGauge, "memory", nil)
		// p1 on node1: max(40Mi, 80Mi) + max(20Mi, 10Mi) = 100Mi / 200Mi = 0.5
		s1 := newSeries(agg, def, "memory", map[string]string{label.Pod: "p1", label.Container: "app", label.Hostname: "node1"},
			model.Sample{Timestamp: t0, Value: 40 * mib}, model.Sample{Timestamp: at(10 * time.Second), Value: 80 * mib})
		s2 := newSeries(agg, def, "memory", map[string]string{label.Pod: "p1", label.Container: "sidecar", label.Hostname: "node1"},
			model.Sample{Timestamp: t0, Value: 20 * mib}, model.Sample{Timestamp: at(10 * time.Second), Value: 10 * mib})
		// p2 on node2 (pod-level 500Mi): max(200Mi, 300Mi) / 500Mi = 0.6
		s3 := newSeries(agg, def, "memory", map[string]string{label.Pod: "p2", label.Container: "app", label.Hostname: "node2"},
			model.Sample{Timestamp: t0, Value: 200 * mib}, model.Sample{Timestamp: at(10 * time.Second), Value: 300 * mib})

		res := agg.Reduce(slices.Values([]*model.Series{s1, s2, s3}), workload, at(10*time.Second))
		got := make(map[string]float64, len(res))
		for _, a := range res {
			if len(a.labels) != 1 {
				t.Fatalf("Expected 1 remaining label, got %v", a.labels)
			}
			got[a.labels[label.Hostname]] = a.sample.Value
		}
		want := map[string]float64{"node1": 0.5, "node2": 0.6}
		if diff := cmp.Diff(want, got, cmpopts.EquateApprox(0, 1e-9)); diff != "" {
			t.Errorf("Per-node memory utilization mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("cpu_utilization_per_pod_only", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("cpu_utilization"),
			Aggregation: pb.Aggregation_builder{
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new(OpUtilization), Label: new(label.Container)}.Build(),
				},
			}.Build(),
		}.Build()

		agg := CreateSeriesAggregation(def, model.SampleTypeGauge, "cpu", nil)
		s1 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p1", label.Container: "app"}, model.Sample{Timestamp: t0, Value: 0.05})
		s2 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p2", label.Container: "app"}, model.Sample{Timestamp: t0, Value: 0.25})

		res := agg.Reduce(slices.Values([]*model.Series{s1, s2}), workload, t0)
		got := make(map[string]float64, len(res))
		for _, a := range res {
			if len(a.labels) != 1 {
				t.Fatalf("Expected 1 remaining label, got %v", a.labels)
			}
			got[a.labels[label.Pod]] = a.sample.Value
		}
		// p1: only app reported -> 0.05 / 0.1 = 0.5; p2: pod-level 500m -> 0.25 / 0.5 = 0.5.
		want := map[string]float64{"p1": 0.5, "p2": 0.5}
		if diff := cmp.Diff(want, got, cmpopts.EquateApprox(0, 1e-9)); diff != "" {
			t.Errorf("Per-pod CPU utilization mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("reducer_step_before_utilization_preserves_resource_name", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("cpu_utilization"),
			Aggregation: pb.Aggregation_builder{
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Sum"), Label: new("mode")}.Build(),
					pb.SeriesAggregation_builder{Op: new(OpUtilization), Label: new(label.Container)}.Build(),
				},
			}.Build(),
		}.Build()

		agg := CreateSeriesAggregation(def, model.SampleTypeGauge, "cpu", nil)
		s1 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p1", label.Container: "app", "mode": "user"}, model.Sample{Timestamp: t0, Value: 0.03})
		s2 := newSeries(agg, def, "cpu", map[string]string{label.Pod: "p1", label.Container: "app", "mode": "system"}, model.Sample{Timestamp: t0, Value: 0.02})

		res := agg.Reduce(slices.Values([]*model.Series{s1, s2}), workload, t0)
		// (0.03 + 0.02) / 0.1 = 0.5
		if len(res) != 1 || res[0].labels[label.Pod] != "p1" || !cmp.Equal(res[0].sample.Value, 0.5, cmpopts.EquateApprox(0, 1e-9)) {
			t.Fatalf("Got %+v, want single aggregate for p1 with value 0.5", res)
		}
	})
}
