package perpodvertical

import (
	stdcmp "cmp"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

func sliceMetric(name, sliceKey, sliceVal, container string, val float64) *pb.LabelledControlMetrics {
	labels := []*pb.MetricLabel{
		pb.MetricLabel_builder{Key: new(sliceKey), Value: new(sliceVal)}.Build(),
	}
	if container != "" {
		labels = append(labels, pb.MetricLabel_builder{Key: new(label.Container), Value: new(container)}.Build())
	}
	return pb.LabelledControlMetrics_builder{
		Name:   new(name),
		Value:  new(val),
		Labels: labels,
	}.Build()
}

func labelledRes(key, value, container string, requests, limits map[string]string) *pb.LabelledContainerResource {
	return pb.LabelledContainerResource_builder{
		Label: pb.MetricLabel_builder{Key: new(key), Value: new(value)}.Build(),
		ContainerResources: pb.ContainerResource_builder{
			ContainerName: new(container),
			Requests:      requests,
			Limits:        limits,
		}.Build(),
	}.Build()
}

func workloadRes(container string, requests, limits map[string]string) *pb.ContainerResource {
	return pb.ContainerResource_builder{
		ContainerName: new(container),
		Requests:      requests,
		Limits:        limits,
	}.Build()
}

func defaultOwnedMetric(name, sliceLabel string) *pb.MetricDefinition {
	bucket := defaultCPUBucket
	if name == "memory" {
		bucket = defaultMemBucket
	}
	params := map[string]string{"type": name}
	var labelFilter *pb.LabelFiltering
	if sliceLabel == label.Hostname {
		params["nodeLabel"] = label.Hostname
		labelFilter = pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build()
	} else if sliceLabel != label.Pod {
		labelFilter = pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build()
	}
	op := "DecayingDistribution(" + bucket + "," + defaultPercentile + ")"
	return pb.MetricDefinition_builder{
		Name:        new(name),
		Provider:    new(defaultProvider),
		Params:      params,
		Label:       labelFilter,
		Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
		Aggregation: pb.Aggregation_builder{
			Temporal: pb.TemporalAggregation_builder{
				Op:     new(op),
				Window: durationpb.New(defaultHalfLife),
			}.Build(),
		}.Build(),
	}.Build()
}

func TestPerPodVerticalOwnedMetricsDefaults(t *testing.T) {
	tests := []struct {
		name      string
		kind      string
		workload  string
		params    map[string]string
		wantSlice string
	}{
		{
			name:      "statefulset_defaults_to_pod_slice",
			kind:      "StatefulSet",
			workload:  "cache",
			params:    map[string]string{"container": "redis"},
			wantSlice: label.Pod,
		},
		{
			name:      "daemonset_defaults_to_hostname_slice",
			kind:      "DaemonSet",
			workload:  "log-agent",
			params:    map[string]string{"container": "fluentbit"},
			wantSlice: label.Hostname,
		},
		{
			name:      "deployment_with_labelKey_slices_by_labelKey",
			kind:      "Deployment",
			workload:  "infer",
			params:    map[string]string{"container": "server", "labelKey": "gpu-tier"},
			wantSlice: "gpu-tier",
		},
	}

	rec := &PerPodVerticalRecommender{}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			def := pb.RecommenderDefinition_builder{Name: new("ppv"), Params: tc.params}.Build()
			wlRef := pb.WorkloadRef_builder{Kind: new(tc.kind), Name: new(tc.workload)}.Build()
			got, err := rec.OwnedMetrics(def, nil, wlRef)
			if err != nil {
				t.Fatalf("OwnedMetrics() unexpected error: %v", err)
			}
			want := []*pb.MetricDefinition{
				defaultOwnedMetric("cpu", tc.wantSlice),
				defaultOwnedMetric("memory", tc.wantSlice),
			}
			if diff := cmp.Diff(want, got, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
				t.Errorf("OwnedMetrics() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPerPodVerticalOwnedMetricsCustomMetrics(t *testing.T) {
	customDecaying := func(dropLabels ...string) *pb.MetricDefinition {
		var labelFilter *pb.LabelFiltering
		if len(dropLabels) > 0 {
			labelFilter = pb.LabelFiltering_builder{Drop: dropLabels}.Build()
		}
		return pb.MetricDefinition_builder{
			Name:        new("pod_cpu_custom"),
			Provider:    new("prometheus"),
			Params:      map[string]string{"query": "container_cpu"},
			Label:       labelFilter,
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(false)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(0.02,p95)"),
					Window: durationpb.New(12 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
	}

	tests := []struct {
		name          string
		params        map[string]string
		policyMetrics []*pb.MetricDefinition
		workloadRef   *pb.WorkloadRef
		want          []*pb.MetricDefinition
		wantErr       string
	}{
		{
			name:   "rejects_non_decaying_aggregation_custom_metric",
			params: map[string]string{"container": "app", "cpuMetric": "pod_cpu_custom"},
			policyMetrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("pod_cpu_custom"),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{Op: new("Max"), Window: durationpb.New(time.Minute)}.Build(),
					}.Build(),
				}.Build(),
			},
			workloadRef: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			wantErr:     `"pod_cpu_custom" must use a DecayingDistribution temporal aggregation`,
		},
		{
			name:   "rejects_omitted_aggregation_custom_metric",
			params: map[string]string{"container": "app", "cpuMetric": "pod_cpu_custom"},
			policyMetrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("pod_cpu_custom"),
				}.Build(),
			},
			workloadRef: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			wantErr:     `"pod_cpu_custom" must use a DecayingDistribution temporal aggregation`,
		},
		{
			name:        "rejects_undefined_custom_metric",
			params:      map[string]string{"container": "app", "cpuMetric": "missing_metric"},
			workloadRef: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			wantErr:     `cpuMetric "missing_metric" is not defined in the policy metrics`,
		},
		{
			name:          "unsliced_decaying_custom_metric_creates_sliced_copy_keeping_eligibility",
			params:        map[string]string{"container": "app", "cpuMetric": "pod_cpu_custom", "labelKey": "gpu-tier"},
			policyMetrics: []*pb.MetricDefinition{customDecaying()},
			workloadRef:   pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			want: []*pb.MetricDefinition{
				func() *pb.MetricDefinition {
					m := customDecaying(label.Pod)
					m.SetName("cpu")
					return m
				}(),
			},
		},
		{
			name:          "already_sliced_decaying_custom_metric_needs_no_owned_duplicate",
			params:        map[string]string{"container": "app", "cpuMetric": "pod_cpu_custom", "labelKey": "gpu-tier"},
			policyMetrics: []*pb.MetricDefinition{customDecaying(label.Pod)},
			workloadRef:   pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			want:          nil,
		},
	}

	rec := &PerPodVerticalRecommender{}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			def := pb.RecommenderDefinition_builder{Name: new("ppv"), Params: tc.params}.Build()
			got, err := rec.OwnedMetrics(def, tc.policyMetrics, tc.workloadRef)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("OwnedMetrics() error = %v, want substring %q", err, tc.wantErr)
				}
				if got != nil {
					t.Errorf("OwnedMetrics() = %v, want nil on error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("OwnedMetrics() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.want, got, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
				t.Errorf("OwnedMetrics() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPerPodVerticalRecommender(t *testing.T) {
	rec := &PerPodVerticalRecommender{}

	tests := []struct {
		name         string
		def          *pb.RecommenderDefinition
		state        *pb.ControlMetrics
		ownedMetrics *pb.ControlMetrics
		workloadRef  *pb.WorkloadRef
		wantVote     *pb.Recommendation
	}{
		{
			name: "daemonset_keys_per_pod_by_node_hostname_with_fallback",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
					"container":           "fluentbit",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "worker-east", "fluentbit", 0.6),
					sliceMetric("cpu", label.Hostname, "worker-west", "fluentbit", 0.12),
				},
			}.Build(),
			workloadRef: pb.WorkloadRef_builder{Kind: new("DaemonSet"), Name: new("log-agent")}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("fluentbit", map[string]string{"cpu": "600m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "worker-east", "fluentbit", map[string]string{"cpu": "600m"}, nil),
					labelledRes(label.Hostname, "worker-west", "fluentbit", map[string]string{"cpu": "120m"}, nil),
				},
			}.Build(),
		},
		{
			name: "statefulset_keys_per_pod_by_pod_name_with_fallback",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
					"container":           "redis",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "cache-0", "redis", 0.8),
					sliceMetric("cpu", label.Pod, "cache-1", "redis", 0.15),
				},
			}.Build(),
			workloadRef: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("redis", map[string]string{"cpu": "800m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "cache-0", "redis", map[string]string{"cpu": "800m"}, nil),
					labelledRes(label.Pod, "cache-1", "redis", map[string]string{"cpu": "150m"}, nil),
				},
			}.Build(),
		},
		{
			name: "default_vpa_safety_margin_1_15_and_floors",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container": "main",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					// Low usage hits 10m CPU and 10Mi memory floors.
					sliceMetric("cpu", label.Pod, "pod-low", "main", 0.001),
					sliceMetric("memory", label.Pod, "pod-low", "main", 1024),
					// Higher usage gets 1.15 margin: 0.4*1.15=460m, 20Mi*1.15=24117248 bytes
					sliceMetric("cpu", label.Pod, "pod-high", "main", 0.4),
					sliceMetric("memory", label.Pod, "pod-high", "main", 20*1024*1024),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("main", map[string]string{"cpu": "460m", "memory": "24117248"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod-high", "main", map[string]string{"cpu": "460m", "memory": "24117248"}, nil),
					labelledRes(label.Pod, "pod-low", "main", map[string]string{"cpu": "10m", "memory": "10485760"}, nil),
				},
			}.Build(),
		},
		{
			name: "cpu_bounds_minCpu_and_maxCpu",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
					"container":           "main",
					"minCpu":              "200m",
					"maxCpu":              "1000m",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "pod-low", "main", 0.05),
					sliceMetric("cpu", label.Pod, "pod-high", "main", 2.0),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("main", map[string]string{"cpu": "1000m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod-high", "main", map[string]string{"cpu": "1000m"}, nil),
					labelledRes(label.Pod, "pod-low", "main", map[string]string{"cpu": "200m"}, nil),
				},
			}.Build(),
		},
		{
			name: "container_level_with_limitRatio",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
					"container":           "main",
					"limitRatio":          "1.5",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "pod1", "main", 0.4),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("main", map[string]string{"cpu": "400m"}, map[string]string{"cpu": "600m"}),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod1", "main", map[string]string{"cpu": "400m"}, map[string]string{"cpu": "600m"}),
				},
			}.Build(),
		},
		{
			name: "pod_level_reads_single_label_slices",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel":       "Pod",
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1.2",
					"limitRatio":          "2",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "pod1", "", 1.0),
					sliceMetric("cpu", label.Pod, "pod2", "", 0.2),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("", map[string]string{"cpu": "1200m"}, map[string]string{"cpu": "2400m"}),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod1", "", map[string]string{"cpu": "1200m"}, map[string]string{"cpu": "2400m"}),
					labelledRes(label.Pod, "pod2", "", map[string]string{"cpu": "240m"}, map[string]string{"cpu": "480m"}),
				},
			}.Build(),
		},
		{
			name: "no_slice_metrics_available",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"container": "main"},
			}.Build(),
			state: &pb.ControlMetrics{},
			wantVote: pb.Recommendation_builder{
				Message: new("no slice control metrics available"),
			}.Build(),
		},
		{
			name: "missing_container_param",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`missing required parameter "container"`),
			}.Build(),
		},
		{
			name: "pod_level_rejects_container_param",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"resourceLevel": "Pod", "container": "main"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`container param is not allowed with resourceLevel "Pod"`),
			}.Build(),
		},
		{
			name: "invalid_resourceLevel",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"resourceLevel": "Node"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`parameter "resourceLevel": must be one of [Container, Pod], got "Node"`),
			}.Build(),
		},
		{
			name: "limitRatio_below_1_rejected",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"container": "main", "limitRatio": "0.5"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`parameter "limitRatio": must be >= 1, got "0.5"`),
			}.Build(),
		},
		{
			name: "limitRatio_nan_rejected",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"container": "main", "limitRatio": "NaN"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`invalid parameter "limitRatio": must be a finite number, got "NaN"`),
			}.Build(),
		},
		{
			name: "limitRatio_inf_rejected",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"container": "main", "limitRatio": "+Inf"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`invalid parameter "limitRatio": must be a finite number, got "+Inf"`),
			}.Build(),
		},
	}

	opts := []cmp.Option{
		protocmp.Transform(), protocmp.IgnoreDefaultScalars(),
		protocmp.SortRepeated(func(a, b *pb.LabelledContainerResource) bool {
			if c := stdcmp.Compare(a.GetLabel().GetKey(), b.GetLabel().GetKey()); c != 0 {
				return c < 0
			}
			if c := stdcmp.Compare(a.GetLabel().GetValue(), b.GetLabel().GetValue()); c != 0 {
				return c < 0
			}
			return a.GetContainerResources().GetContainerName() < b.GetContainerResources().GetContainerName()
		}),
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := rec.Recommend(tc.def, tc.state, tc.ownedMetrics, 0, nil, tc.workloadRef)
			if diff := cmp.Diff(tc.wantVote, got, opts...); diff != "" {
				t.Errorf("Recommend() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("deployment_node_label_gpu_tier", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{Params: map[string]string{
				"controlledResources": "cpu",
				"cpuSafetyMargin":     "1",
				"container":           "server",
				"labelKey":            "gpu-tier",
			}}.Build(),
			nil,
			pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", "gpu-tier", "a100", "server", 0.9),
					sliceMetric("cpu", "gpu-tier", "t4", "server", 0.3),
				},
			}.Build(),
			0, nil,
			pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("infer")}.Build(),
		)

		want := pb.Recommendation_builder{
			WorkloadResources: []*pb.ContainerResource{
				workloadRes("server", map[string]string{"cpu": "900m"}, nil),
			},
			LabelledContainerResources: []*pb.LabelledContainerResource{
				labelledRes("gpu-tier", "a100", "server", map[string]string{"cpu": "900m"}, nil),
				labelledRes("gpu-tier", "t4", "server", map[string]string{"cpu": "300m"}, nil),
			},
		}.Build()
		if diff := cmp.Diff(want, got, opts...); diff != "" {
			t.Errorf("Recommend() mismatch (-want +got):\n%s", diff)
		}

		byVal := map[string]resource.Quantity{}
		for _, lcr := range got.GetLabelledContainerResources() {
			byVal[lcr.GetLabel().GetValue()] = resource.MustParse(lcr.GetContainerResources().GetRequests()["cpu"])
		}
		if qA100, qT4 := byVal["a100"], byVal["t4"]; qA100.Cmp(qT4) <= 0 {
			t.Errorf("a100 CPU %s should exceed t4 CPU %s", qA100.String(), qT4.String())
		}
	})

	t.Run("daemonset_worker_east_exceeds_worker_west", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{Params: map[string]string{"controlledResources": "cpu", "container": "fluentbit"}}.Build(),
			nil,
			pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "worker-east", "fluentbit", 0.6),
					sliceMetric("cpu", label.Hostname, "worker-west", "fluentbit", 0.12),
				},
			}.Build(),
			0, nil, pb.WorkloadRef_builder{Kind: new("DaemonSet"), Name: new("log-agent")}.Build(),
		)
		byVal := map[string]resource.Quantity{}
		for _, lcr := range got.GetLabelledContainerResources() {
			if lcr.GetLabel().GetKey() != "kubernetes.io/hostname" {
				t.Errorf("label key = %q, want kubernetes.io/hostname", lcr.GetLabel().GetKey())
			}
			cpuStr, ok := lcr.GetContainerResources().GetRequests()["cpu"]
			if !ok {
				t.Fatalf("missing cpu request for %q", lcr.GetLabel().GetValue())
			}
			q, err := resource.ParseQuantity(cpuStr)
			if err != nil {
				t.Fatalf("ParseQuantity(%q) for %q: %v", cpuStr, lcr.GetLabel().GetValue(), err)
			}
			byVal[lcr.GetLabel().GetValue()] = q
		}
		qEast, okEast := byVal["worker-east"]
		qWest, okWest := byVal["worker-west"]
		if !okEast || !okWest {
			t.Fatalf("expected worker-east and worker-west entries, got %v", byVal)
		}
		if qEast.Cmp(qWest) <= 0 {
			t.Errorf("worker-east CPU %s should exceed worker-west CPU %s", qEast.String(), qWest.String())
		}
	})

	t.Run("statefulset_cache_0_exceeds_cache_1", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{Params: map[string]string{"controlledResources": "cpu", "container": "redis"}}.Build(),
			nil,
			pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "cache-0", "redis", 0.8),
					sliceMetric("cpu", label.Pod, "cache-1", "redis", 0.15),
				},
			}.Build(),
			0, nil, pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
		)
		byVal := map[string]resource.Quantity{}
		for _, lcr := range got.GetLabelledContainerResources() {
			cpuStr, ok := lcr.GetContainerResources().GetRequests()["cpu"]
			if !ok {
				t.Fatalf("missing cpu request for %q", lcr.GetLabel().GetValue())
			}
			q, err := resource.ParseQuantity(cpuStr)
			if err != nil {
				t.Fatalf("ParseQuantity(%q) for %q: %v", cpuStr, lcr.GetLabel().GetValue(), err)
			}
			byVal[lcr.GetLabel().GetValue()] = q
		}
		q0, ok0 := byVal["cache-0"]
		q1, ok1 := byVal["cache-1"]
		if !ok0 || !ok1 {
			t.Fatalf("expected cache-0 and cache-1 entries, got %v", byVal)
		}
		if q0.Cmp(q1) <= 0 {
			t.Errorf("cache-0 CPU %s should exceed cache-1 CPU %s", q0.String(), q1.String())
		}
	})

	t.Run("workload_fallback_takes_max_per_resource_across_slices", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"cpuSafetyMargin":    "1",
					"memorySafetyMargin": "1",
					"container":          "redis",
				},
			}.Build(),
			nil,
			pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "cache-0", "redis", 0.8),
					sliceMetric("memory", label.Pod, "cache-0", "redis", 256*1024*1024),
					sliceMetric("cpu", label.Pod, "cache-1", "redis", 0.2),
					sliceMetric("memory", label.Pod, "cache-1", "redis", 512*1024*1024),
				},
			}.Build(),
			0, nil, pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
		)

		byPod := map[string]map[string]string{}
		for _, lcr := range got.GetLabelledContainerResources() {
			byPod[lcr.GetLabel().GetValue()] = lcr.GetContainerResources().GetRequests()
		}
		fb := got.GetWorkloadResources()[0].GetRequests()
		if qFb, q0 := resource.MustParse(fb["cpu"]), resource.MustParse(byPod["cache-0"]["cpu"]); qFb.Cmp(q0) != 0 {
			t.Errorf("fallback CPU %s != cache-0 CPU %s", qFb.String(), q0.String())
		}
		if qFb, q1 := resource.MustParse(fb["memory"]), resource.MustParse(byPod["cache-1"]["memory"]); qFb.Cmp(q1) != 0 {
			t.Errorf("fallback memory %s != cache-1 memory %s", qFb.String(), q1.String())
		}
	})

	t.Run("pod_level_combined_usage_stays_bounded_with_default_margin", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel":       "Pod",
					"controlledResources": "cpu",
				},
			}.Build(),
			nil,
			pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "worker-0", "", 0.95),
				},
			}.Build(),
			0, nil, pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("worker")}.Build(),
		)
		if len(got.GetLabelledContainerResources()) != 1 {
			t.Fatalf("got %d labelled resources, want 1: %v", len(got.GetLabelledContainerResources()), got.GetLabelledContainerResources())
		}
		reqQ := resource.MustParse(got.GetLabelledContainerResources()[0].GetContainerResources().GetRequests()["cpu"])
		minQ := resource.MustParse("900m")
		maxQ := resource.MustParse("1200m")
		if reqQ.Cmp(minQ) < 0 || reqQ.Cmp(maxQ) >= 0 {
			t.Errorf("worker-0 pod-level CPU = %s, want in [900m, 1200m)", reqQ.String())
		}
	})
}
