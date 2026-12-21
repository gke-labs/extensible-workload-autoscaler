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
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/vertical"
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
	bucket := vertical.DefaultCPUBucket
	if name == "memory" {
		bucket = vertical.DefaultMemBucket
	}
	params := map[string]string{"type": name}
	var labelFilter *pb.LabelFiltering
	if sliceLabel == label.Hostname {
		params["nodeLabel"] = label.Hostname
		labelFilter = pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build()
	} else if sliceLabel != label.Pod {
		labelFilter = pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build()
	}
	op := "DecayingDistribution(" + bucket + "," + vertical.DefaultPercentile + ")"
	return pb.MetricDefinition_builder{
		Name:        new(name),
		Provider:    new(vertical.DefaultProvider),
		Params:      params,
		Label:       labelFilter,
		Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
		Aggregation: pb.Aggregation_builder{
			Temporal: pb.TemporalAggregation_builder{
				Op:     new(op),
				Window: durationpb.New(vertical.DefaultHalfLife),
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
		wantErr   string
	}{
		{
			name:      "statefulset_defaults_to_pod_slice",
			kind:      "StatefulSet",
			workload:  "cache",
			params:    map[string]string{"containers": "redis"},
			wantSlice: label.Pod,
		},
		{
			name:      "empty_params_defaults_to_pod_slice",
			kind:      "StatefulSet",
			workload:  "cache",
			params:    nil,
			wantSlice: label.Pod,
		},
		{
			name:      "daemonset_no_longer_special_cased_defaults_to_pod_slice",
			kind:      "DaemonSet",
			workload:  "log-agent",
			params:    map[string]string{"containers": "fluentbit"},
			wantSlice: label.Pod,
		},
		{
			name:      "explicit_hostname_labelKey_slices_by_hostname",
			kind:      "Deployment",
			workload:  "edge",
			params:    map[string]string{"containers": "proxy", "labelKey": label.Hostname},
			wantSlice: label.Hostname,
		},
		{
			name:     "deployment_with_custom_labelKey_without_custom_metric_rejected",
			kind:     "Deployment",
			workload: "infer",
			params:   map[string]string{"containers": "server", "labelKey": "gpu-tier"},
			wantErr:  `default kubelet metrics only support xas.dev/pod and kubernetes.io/hostname; configure a custom DecayingDistribution metric via cpuMetric emitting "gpu-tier"`,
		},
	}

	rec := &PerPodVerticalRecommender{}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			def := pb.RecommenderDefinition_builder{Name: new("ppv"), Params: tc.params}.Build()
			wlRef := pb.WorkloadRef_builder{Kind: new(tc.kind), Name: new(tc.workload)}.Build()
			got, err := rec.OwnedMetrics(def, nil, wlRef)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("OwnedMetrics() error = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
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

	customKubeletDecaying := func(params map[string]string, dropLabels ...string) *pb.MetricDefinition {
		var labelFilter *pb.LabelFiltering
		if len(dropLabels) > 0 {
			labelFilter = pb.LabelFiltering_builder{Drop: dropLabels}.Build()
		}
		return pb.MetricDefinition_builder{
			Name:        new("pod_kubelet_cpu"),
			Provider:    new(vertical.DefaultProvider),
			Params:      params,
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
			params: map[string]string{"containers": "app", "cpuMetric": "pod_cpu_custom"},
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
			params: map[string]string{"containers": "app", "cpuMetric": "pod_cpu_custom"},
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
			params:      map[string]string{"containers": "app", "cpuMetric": "missing_metric"},
			workloadRef: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			wantErr:     `cpuMetric "missing_metric" is not defined in the policy metrics`,
		},
		{
			name:          "unsliced_decaying_custom_metric_creates_sliced_copy_keeping_eligibility",
			params:        map[string]string{"containers": "app", "cpuMetric": "pod_cpu_custom", "labelKey": "gpu-tier"},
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
			params:        map[string]string{"containers": "app", "cpuMetric": "pod_cpu_custom", "labelKey": "gpu-tier"},
			policyMetrics: []*pb.MetricDefinition{customDecaying(label.Pod)},
			workloadRef:   pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			want:          nil,
		},
		{
			name:          "pod_level_custom_decaying_metric_without_container_sum_adds_sum_series",
			params:        map[string]string{"resourceLevel": LevelPod, "cpuMetric": "pod_cpu_custom"},
			policyMetrics: []*pb.MetricDefinition{customDecaying()},
			workloadRef:   pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			want: []*pb.MetricDefinition{
				func() *pb.MetricDefinition {
					m := customDecaying()
					m.SetName("cpu")
					m.GetAggregation().SetSeries([]*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{
							Label: new(label.Container),
							Op:    new("Sum"),
						}.Build(),
					})
					return m
				}(),
			},
		},
		{
			name:   "pod_level_custom_decaying_metric_with_container_sum_needs_no_copy",
			params: map[string]string{"resourceLevel": LevelPod, "cpuMetric": "pod_cpu_custom"},
			policyMetrics: []*pb.MetricDefinition{
				func() *pb.MetricDefinition {
					m := customDecaying()
					m.GetAggregation().SetSeries([]*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{
							Label: new(label.Container),
							Op:    new("Sum"),
						}.Build(),
					})
					return m
				}(),
			},
			workloadRef: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			want:        nil,
		},
		{
			name:          "custom_kubelet_metric_with_hostname_labelKey_gets_nodeLabel_and_drop_pod",
			params:        map[string]string{"containers": "app", "cpuMetric": "pod_kubelet_cpu", "labelKey": label.Hostname},
			policyMetrics: []*pb.MetricDefinition{customKubeletDecaying(map[string]string{"type": "cpu"})},
			workloadRef:   pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			want: []*pb.MetricDefinition{
				func() *pb.MetricDefinition {
					m := customKubeletDecaying(map[string]string{"type": "cpu", "nodeLabel": label.Hostname}, label.Pod)
					m.SetName("cpu")
					return m
				}(),
			},
		},
		{
			name:          "custom_kubelet_metric_with_hostname_and_drop_pod_needs_no_copy",
			params:        map[string]string{"containers": "app", "cpuMetric": "pod_kubelet_cpu", "labelKey": label.Hostname},
			policyMetrics: []*pb.MetricDefinition{customKubeletDecaying(map[string]string{"type": "cpu", "nodeLabel": label.Hostname}, label.Pod)},
			workloadRef:   pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			want:          nil,
		},
		{
			name: "default_metrics_apply_custom_percentile_and_halfLife",
			params: map[string]string{
				"controlledResources": "cpu,memory",
				"cpuPercentile":       "p95",
				"memoryPercentile":    "p99",
				"cpuHalfLife":         "12h",
				"memoryHalfLife":      "48h",
			},
			workloadRef: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
			want: []*pb.MetricDefinition{
				func() *pb.MetricDefinition {
					m := defaultOwnedMetric("cpu", label.Pod)
					m.GetAggregation().GetTemporal().SetOp("DecayingDistribution(0.05,p95)")
					m.GetAggregation().GetTemporal().SetWindow(durationpb.New(12 * time.Hour))
					return m
				}(),
				func() *pb.MetricDefinition {
					m := defaultOwnedMetric("memory", label.Pod)
					m.GetAggregation().GetTemporal().SetOp("DecayingDistribution(10Mi,p99)")
					m.GetAggregation().GetTemporal().SetWindow(durationpb.New(48 * time.Hour))
					return m
				}(),
			},
		},
		{
			name:          "rejects_cpuPercentile_when_custom_metric_configured",
			params:        map[string]string{"cpuMetric": "pod_cpu_custom", "cpuPercentile": "p95"},
			policyMetrics: []*pb.MetricDefinition{customDecaying()},
			workloadRef:   pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
			wantErr:       "cpuPercentile cannot be set when cpuMetric is configured",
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
			name: "explicit_hostname_labelKey_keys_by_node_hostname_with_fallback",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
					"containers":          "fluentbit",
					"labelKey":            label.Hostname,
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "worker-east", "fluentbit", 0.6),
					sliceMetric("cpu", label.Hostname, "worker-west", "fluentbit", 0.12),
				},
			}.Build(),
			workloadRef: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("log-agent")}.Build(),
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
					"containers":          "redis",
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
			name: "zero_config_sizes_all_containers_per_pod_independently",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "cache-0", "redis", 0.8),
					sliceMetric("cpu", label.Pod, "cache-0", "exporter", 0.1),
					sliceMetric("cpu", label.Pod, "cache-1", "redis", 0.2),
					sliceMetric("cpu", label.Pod, "cache-1", "exporter", 0.3),
				},
			}.Build(),
			workloadRef: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("exporter", map[string]string{"cpu": "300m"}, nil),
					workloadRes("redis", map[string]string{"cpu": "800m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "cache-0", "exporter", map[string]string{"cpu": "100m"}, nil),
					labelledRes(label.Pod, "cache-0", "redis", map[string]string{"cpu": "800m"}, nil),
					labelledRes(label.Pod, "cache-1", "exporter", map[string]string{"cpu": "300m"}, nil),
					labelledRes(label.Pod, "cache-1", "redis", map[string]string{"cpu": "200m"}, nil),
				},
			}.Build(),
		},
		{
			name: "default_vpa_safety_margin_1_15_and_floors",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"containers": "main",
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
					"containers":          "main",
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
			name: "container_level_with_cpuLimitRatio",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
					"containers":          "main",
					"cpuLimitRatio":       "1.5",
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
					"cpuLimitRatio":       "2",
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
				Params: map[string]string{"containers": "main"},
			}.Build(),
			state: &pb.ControlMetrics{},
			wantVote: pb.Recommendation_builder{
				Message: new("no slice control metrics available"),
			}.Build(),
		},
		{
			name: "rejects_kebab_case_param",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"controlled-resources": "cpu"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`unknown parameter "controlled-resources"`),
			}.Build(),
		},
		{
			name: "rejects_singular_container_param",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"container": "main"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`unknown parameter "container"`),
			}.Build(),
		},
		{
			name: "pod_level_rejects_containers_param",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"resourceLevel": "Pod", "containers": "main"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`containers param is not allowed with resourceLevel "Pod"`),
			}.Build(),
		},
		{
			name: "invalid_resourceLevel",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"resourceLevel": "Node"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`invalid resourceLevel "Node": must be "Container" or "Pod"`),
			}.Build(),
		},
		{
			name: "cpuLimitRatio_below_1_rejected",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"containers": "main", "cpuLimitRatio": "0.5"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new("cpuLimitRatio must be >= 1"),
			}.Build(),
		},
		{
			name: "cpuLimitRatio_nan_rejected",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"containers": "main", "cpuLimitRatio": "NaN"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new("invalid cpuLimitRatio format"),
			}.Build(),
		},
		{
			name: "cpuLimitRatio_inf_rejected",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"containers": "main", "cpuLimitRatio": "+Inf"},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new("invalid cpuLimitRatio format"),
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
				"containers":          "server",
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

	t.Run("statefulset_cache_0_exceeds_cache_1", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{Params: map[string]string{"controlledResources": "cpu", "containers": "redis"}}.Build(),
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
					"containers":         "redis",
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

func oomPodEvent(id, pod, node, container string, containerLimit, podLimit, usage int64) *pb.PodEvent {
	return pb.PodEvent_builder{
		Id:       new(id),
		PodName:  new(pod),
		NodeName: new(node),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new(container),
			ContainerMemoryLimitBytes: new(containerLimit),
			PodMemoryLimitBytes:       new(podLimit),
			MemoryUsageBytes:          new(usage),
			ExitCode:                  new(int32(137)),
		}.Build(),
	}.Build()
}

func TestPerPodVerticalOOMConfigValidation(t *testing.T) {
	rec := &PerPodVerticalRecommender{}

	tests := []struct {
		name    string
		params  map[string]string
		wantMsg string
	}{
		{
			name:    "oom_bump_ratio_below_1",
			params:  map[string]string{"containers": "app", "oomBumpUpRatio": "0.9"},
			wantMsg: "oomBumpUpRatio must be >= 1",
		},
		{
			name:    "oom_bump_ratio_nan",
			params:  map[string]string{"containers": "app", "oomBumpUpRatio": "NaN"},
			wantMsg: "invalid oomBumpUpRatio format",
		},
		{
			name:    "oom_bump_ratio_inf",
			params:  map[string]string{"containers": "app", "oomBumpUpRatio": "+Inf"},
			wantMsg: "invalid oomBumpUpRatio format",
		},
		{
			name:    "oom_min_bump_invalid_quantity",
			params:  map[string]string{"containers": "app", "oomMinBumpUp": "not-a-qty"},
			wantMsg: "invalid oomMinBumpUp quantity",
		},
		{
			name:    "oom_min_bump_negative",
			params:  map[string]string{"containers": "app", "oomMinBumpUp": "-10Mi"},
			wantMsg: "oomMinBumpUp must be >= 0",
		},
		{
			name:    "kebab_oom_param_rejected",
			params:  map[string]string{"containers": "app", "oom-bump-up-ratio": "1.5"},
			wantMsg: `unknown parameter "oom-bump-up-ratio"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := rec.Recommend(pb.RecommenderDefinition_builder{Params: tc.params}.Build(), nil, nil, 0, nil, nil)
			if !strings.Contains(got.GetMessage(), tc.wantMsg) {
				t.Errorf("Recommend() message = %q, want substring %q", got.GetMessage(), tc.wantMsg)
			}
		})
	}
}

func TestPerPodVerticalLifecycleEvents(t *testing.T) {
	rec := &PerPodVerticalRecommender{}
	const MiB = 1024 * 1024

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

	tests := []struct {
		name         string
		def          *pb.RecommenderDefinition
		ownedMetrics *pb.ControlMetrics
		workload     *pb.Workload
		workloadRef  *pb.WorkloadRef
		events       []*pb.PodEvent
		want         *pb.Recommendation
	}{
		{
			name: "statefulset_oom_bumps_only_affected_pod_using_min_bump",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
					"containers":          "redis",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("memory", label.Pod, "cache-0", "redis", 150*MiB),
					sliceMetric("memory", label.Pod, "cache-1", "redis", 150*MiB),
				},
			}.Build(),
			workloadRef: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
			// cache-0 OOMKilled at 200Mi: max(200Mi*1.2=240Mi, 200Mi+100Mi=300Mi) = 300Mi.
			events: []*pb.PodEvent{
				oomPodEvent("e1", "cache-0", "node-1", "redis", 200*MiB, 0, 195*MiB),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("redis", map[string]string{"memory": "314572800"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "cache-0", "redis", map[string]string{"memory": "314572800"}, nil),
					labelledRes(label.Pod, "cache-1", "redis", map[string]string{"memory": "157286400"}, nil),
				},
			}.Build(),
		},
		{
			name: "explicit_hostname_labelKey_oom_survives_pod_recreation_on_same_node",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
					"containers":          "fluentbit",
					"labelKey":            label.Hostname,
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("memory", label.Hostname, "node-east", "fluentbit", 400*MiB),
					sliceMetric("memory", label.Hostname, "node-west", "fluentbit", 100*MiB),
				},
			}.Build(),
			workloadRef: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("log-agent")}.Build(),
			// Old pod name on node-east OOMKilled at 1000Mi: max(1000Mi*1.2=1200Mi, 1000Mi+100Mi=1100Mi) = 1200Mi.
			events: []*pb.PodEvent{
				oomPodEvent("e1", "log-agent-old99", "node-east", "fluentbit", 1000*MiB, 0, 0),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("fluentbit", map[string]string{"memory": "419430400"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "node-east", "fluentbit", map[string]string{"memory": "1258291200"}, nil),
					labelledRes(label.Hostname, "node-west", "fluentbit", map[string]string{"memory": "104857600"}, nil),
				},
			}.Build(),
		},
		{
			name: "oom_before_first_histogram_scrape_still_emits_recommendation",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"containers": "app",
				},
			}.Build(),
			ownedMetrics: &pb.ControlMetrics{},
			workloadRef:  pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("worker")}.Build(),
			events: []*pb.PodEvent{
				oomPodEvent("e1", "worker-0", "node-1", "app", 128*MiB, 0, 0),
			},
			// 128Mi + 100Mi = 228Mi = 239075328 bytes.
			want: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "worker-0", "app", map[string]string{"memory": "239075328"}, nil),
				},
			}.Build(),
		},
		{
			name: "container_level_ignores_other_container_oom",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
					"containers":          "app",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("memory", label.Pod, "web-0", "app", 100*MiB),
				},
			}.Build(),
			events: []*pb.PodEvent{
				oomPodEvent("e1", "web-0", "node-1", "sidecar", 512*MiB, 0, 0),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("app", map[string]string{"memory": "104857600"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "web-0", "app", map[string]string{"memory": "104857600"}, nil),
				},
			}.Build(),
		},
		{
			name: "pod_level_applies_any_container_oom_using_pod_limit",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel":       "Pod",
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("memory", label.Pod, "pod-0", "", 200*MiB),
				},
			}.Build(),
			events: []*pb.PodEvent{
				// Pod memory limit 500Mi -> 500Mi*1.2 = 600Mi = 629145600 bytes.
				oomPodEvent("e1", "pod-0", "node-1", "sidecar", 0, 500*MiB, 250*MiB),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("", map[string]string{"memory": "629145600"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod-0", "", map[string]string{"memory": "629145600"}, nil),
				},
			}.Build(),
		},
		{
			name: "custom_bump_params_max_memory_clamp_and_limit_ratio",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
					"containers":          "app",
					"oomBumpUpRatio":      "1.5",
					"oomMinBumpUp":        "50Mi",
					"maxMemory":           "400Mi",
					"memoryLimitRatio":    "1.25",
				},
			}.Build(),
			ownedMetrics: &pb.ControlMetrics{},
			events: []*pb.PodEvent{
				// Two OOMs: 200Mi*1.5=300Mi and 300Mi*1.5=450Mi -> clamped to maxMemory 400Mi (419430400); limit = 500Mi (524288000).
				oomPodEvent("e1", "web-0", "node-1", "app", 200*MiB, 0, 0),
				oomPodEvent("e2", "web-0", "node-1", "app", 300*MiB, 0, 0),
			},
			want: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "web-0", "app", map[string]string{"memory": "419430400"}, map[string]string{"memory": "524288000"}),
				},
			}.Build(),
		},
		{
			name: "custom_label_key_resolved_via_workload_and_immutable_event_request_baseline",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
					"containers":          "server",
					"labelKey":            "gpu-tier",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("memory", "gpu-tier", "a100", "server", 100*MiB),
				},
			}.Build(),
			workload: pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{
						Name:   new("infer-abc"),
						Labels: map[string]string{"gpu-tier": "a100"},
						Containers: []*pb.ContainerState{
							pb.ContainerState_builder{
								Name:     new("server"),
								Requests: map[string]string{"memory": "900Mi"},
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
			// Event has no limits/usage but recorded immutable request 256Mi at OOM time -> 256Mi+100Mi = 356Mi (373293056).
			// The mutable 900Mi request currently in Workload must NOT be used.
			events: []*pb.PodEvent{
				pb.PodEvent_builder{
					Id:       new("e1"),
					PodName:  new("infer-abc"),
					NodeName: new("gpu-node-1"),
					OomKilled: pb.OOMKilledEvent_builder{
						ContainerName:               new("server"),
						ContainerMemoryRequestBytes: new(int64(256 * MiB)),
						ExitCode:                    new(int32(137)),
					}.Build(),
				}.Build(),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("server", map[string]string{"memory": "373293056"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes("gpu-tier", "a100", "server", map[string]string{"memory": "373293056"}, nil),
				},
			}.Build(),
		},
		{
			name: "pod_level_uses_immutable_pod_memory_request_baseline",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel":       "Pod",
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
				},
			}.Build(),
			ownedMetrics: &pb.ControlMetrics{},
			events: []*pb.PodEvent{
				pb.PodEvent_builder{
					Id:       new("e1"),
					PodName:  new("pod-0"),
					NodeName: new("node-1"),
					OomKilled: pb.OOMKilledEvent_builder{
						ContainerName:         new("app"),
						PodMemoryRequestBytes: new(int64(500 * MiB)),
						ExitCode:              new(int32(137)),
					}.Build(),
				}.Build(),
			},
			// 500Mi * 1.2 = 600Mi = 629145600 bytes.
			want: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod-0", "", map[string]string{"memory": "629145600"}, nil),
				},
			}.Build(),
		},
		{
			name: "cpu_only_policy_ignores_memory_oom",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
					"containers":          "app",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Pod, "web-0", "app", 0.5),
				},
			}.Build(),
			events: []*pb.PodEvent{
				oomPodEvent("e1", "web-0", "node-1", "app", 256*MiB, 0, 0),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("app", map[string]string{"cpu": "500m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "web-0", "app", map[string]string{"cpu": "500m"}, nil),
				},
			}.Build(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := rec.RecommendWithEvents(tc.def, nil, tc.ownedMetrics, 0, tc.workload, tc.workloadRef, tc.events)
			if diff := cmp.Diff(tc.want, got, opts...); diff != "" {
				t.Errorf("RecommendWithEvents() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("repeated_evaluations_after_workload_resize_do_not_escalate", func(t *testing.T) {
		def := pb.RecommenderDefinition_builder{
			Params: map[string]string{
				"controlledResources": "memory",
				"memorySafetyMargin":  "1",
				"containers":          "app",
			},
		}.Build()
		// Event with zero limits/usage and 256Mi request (or all zeros) must be
		// idempotent even as Workload requests/limits grow after resize.
		evWithReq := pb.PodEvent_builder{
			Id:       new("e1"),
			PodName:  new("web-0"),
			NodeName: new("node-1"),
			OomKilled: pb.OOMKilledEvent_builder{
				ContainerName:               new("app"),
				ContainerMemoryRequestBytes: new(int64(256 * MiB)),
			}.Build(),
		}.Build()
		wlBefore := pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{
					Name: new("web-0"),
					Containers: []*pb.ContainerState{
						pb.ContainerState_builder{
							Name:     new("app"),
							Requests: map[string]string{"memory": "256Mi"},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()
		wlAfterResize := pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{
					Name: new("web-0"),
					Containers: []*pb.ContainerState{
						pb.ContainerState_builder{
							Name:     new("app"),
							Requests: map[string]string{"memory": "356Mi"},
							Limits:   map[string]string{"memory": "356Mi"},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()

		first := rec.RecommendWithEvents(def, nil, nil, 0, wlBefore, nil, []*pb.PodEvent{evWithReq})
		second := rec.RecommendWithEvents(def, nil, nil, 0, wlAfterResize, nil, []*pb.PodEvent{evWithReq})
		if diff := cmp.Diff(first, second, opts...); diff != "" {
			t.Errorf("RecommendWithEvents() escalated after Workload resize (-first +second):\n%s", diff)
		}

		// All-zero OOM event must not fall back to mutable Workload memory.
		evAllZero := oomPodEvent("e0", "web-0", "node-1", "app", 0, 0, 0)
		gotZero := rec.RecommendWithEvents(def, nil, nil, 0, wlAfterResize, nil, []*pb.PodEvent{evAllZero})
		if gotZero.GetMessage() != "no slice control metrics available" {
			t.Errorf("RecommendWithEvents(all-zero OOM) = %v, want no slice control metrics available", gotZero)
		}
	})
}
