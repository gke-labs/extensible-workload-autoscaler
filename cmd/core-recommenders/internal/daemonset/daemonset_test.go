package daemonset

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

func daemonSetRef(name string) *pb.WorkloadRef {
	return pb.WorkloadRef_builder{
		Group:   new("apps"),
		Version: new("v1"),
		Kind:    new("DaemonSet"),
		Name:    new(name),
	}.Build()
}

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

func ownedMetric(name, percentile string, halfLife time.Duration, podLevel bool) *pb.MetricDefinition {
	bucket := vertical.DefaultCPUBucket
	if name == "memory" {
		bucket = vertical.DefaultMemBucket
	}
	op := "DecayingDistribution(" + bucket + "," + percentile + ")"
	var series []*pb.SeriesAggregation
	if podLevel {
		series = []*pb.SeriesAggregation{
			pb.SeriesAggregation_builder{
				Label: new(label.Container),
				Op:    new("Sum"),
			}.Build(),
		}
	}
	return pb.MetricDefinition_builder{
		Name:        new(name),
		Provider:    new(vertical.DefaultProvider),
		Params:      map[string]string{"type": name, "nodeLabel": label.Hostname},
		Label:       pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build(),
		Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
		Aggregation: pb.Aggregation_builder{
			Temporal: pb.TemporalAggregation_builder{
				Op:     new(op),
				Window: durationpb.New(halfLife),
			}.Build(),
			Series: series,
		}.Build(),
	}.Build()
}

func defaultOwnedMetric(name string, podLevel bool) *pb.MetricDefinition {
	return ownedMetric(name, vertical.DefaultPercentile, vertical.DefaultHalfLife, podLevel)
}

func TestDaemonSetTargetValidation(t *testing.T) {
	rec := &Recommender{}
	def := pb.RecommenderDefinition_builder{Name: new("ds")}.Build()

	tests := []struct {
		name        string
		workloadRef *pb.WorkloadRef
		wantErr     string
	}{
		{
			name:        "apps_v1_daemonset_accepted",
			workloadRef: daemonSetRef("log-agent"),
		},
		{
			name:        "empty_api_version_daemonset_accepted",
			workloadRef: pb.WorkloadRef_builder{Kind: new("DaemonSet"), Name: new("log-agent")}.Build(),
		},
		{
			name:        "nil_target_rejected",
			workloadRef: nil,
			wantErr:     "DaemonSet recommender requires a DaemonSet target",
		},
		{
			name:        "empty_kind_rejected",
			workloadRef: pb.WorkloadRef_builder{Name: new("log-agent")}.Build(),
			wantErr:     "DaemonSet recommender requires a DaemonSet target",
		},
		{
			name:        "deployment_rejected",
			workloadRef: pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("Deployment"), Name: new("web")}.Build(),
			wantErr:     `DaemonSet recommender only supports DaemonSet targets, got "Deployment"`,
		},
		{
			name:        "statefulset_rejected",
			workloadRef: pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("StatefulSet"), Name: new("cache")}.Build(),
			wantErr:     `DaemonSet recommender only supports DaemonSet targets, got "StatefulSet"`,
		},
		{
			name:        "non_apps_v1_daemonset_rejected",
			workloadRef: pb.WorkloadRef_builder{Group: new("extensions"), Version: new("v1beta1"), Kind: new("DaemonSet"), Name: new("legacy")}.Build(),
			wantErr:     `DaemonSet recommender only supports apps/v1 DaemonSet targets, got apiVersion "extensions/v1beta1"`,
		},
		{
			name:        "group_without_version_rejected",
			workloadRef: pb.WorkloadRef_builder{Group: new("apps"), Kind: new("DaemonSet"), Name: new("partial")}.Build(),
			wantErr:     `DaemonSet recommender only supports apps/v1 DaemonSet targets, got apiVersion "apps"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			owned, err := rec.OwnedMetrics(def, nil, tc.workloadRef)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("OwnedMetrics() error = %v, want substring %q", err, tc.wantErr)
				}
				if owned != nil {
					t.Errorf("OwnedMetrics() = %v, want nil on error", owned)
				}
				gotRec := rec.Recommend(def, nil, nil, 0, nil, tc.workloadRef)
				if !strings.Contains(gotRec.GetMessage(), tc.wantErr) {
					t.Errorf("Recommend() message = %q, want substring %q", gotRec.GetMessage(), tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("OwnedMetrics() unexpected error: %v", err)
			}
			if len(owned) != 2 {
				t.Errorf("OwnedMetrics() len = %d, want 2", len(owned))
			}
		})
	}
}

func TestDaemonSetOwnedMetrics(t *testing.T) {
	rec := &Recommender{}
	wlRef := daemonSetRef("log-agent")

	tests := []struct {
		name    string
		params  map[string]string
		want    []*pb.MetricDefinition
		wantErr string
	}{
		{
			name:   "empty_params_defaults_to_hostname_container_level",
			params: nil,
			want: []*pb.MetricDefinition{
				defaultOwnedMetric("cpu", false /* podLevel */),
				defaultOwnedMetric("memory", false /* podLevel */),
			},
		},
		{
			name:   "explicit_containers_defaults_to_hostname_container_level",
			params: map[string]string{"containers": "fluentbit,reloader"},
			want: []*pb.MetricDefinition{
				defaultOwnedMetric("cpu", false /* podLevel */),
				defaultOwnedMetric("memory", false /* podLevel */),
			},
		},
		{
			name:   "pod_level_defaults_to_hostname_with_container_sum",
			params: map[string]string{"resourceLevel": LevelPod},
			want: []*pb.MetricDefinition{
				defaultOwnedMetric("cpu", true /* podLevel */),
				defaultOwnedMetric("memory", true /* podLevel */),
			},
		},
		{
			name: "per_resource_percentile_and_halfLife_applied_to_owned_metrics",
			params: map[string]string{
				"cpuPercentile":    "p90",
				"memoryPercentile": "p99",
				"cpuHalfLife":      "12h",
				"memoryHalfLife":   "48h",
			},
			want: []*pb.MetricDefinition{
				ownedMetric("cpu", "p90", 12*time.Hour, false /* podLevel */),
				ownedMetric("memory", "p99", 48*time.Hour, false /* podLevel */),
			},
		},
		{
			name:    "rejects_cpuMetric_param",
			params:  map[string]string{"cpuMetric": "ds_cpu_custom"},
			wantErr: `unknown parameter "cpuMetric"`,
		},
		{
			name:    "rejects_memoryMetric_param",
			params:  map[string]string{"memoryMetric": "ds_mem_custom"},
			wantErr: `unknown parameter "memoryMetric"`,
		},
		{
			name:    "rejects_shared_percentile_param",
			params:  map[string]string{"percentile": "p95"},
			wantErr: `unknown parameter "percentile"`,
		},
		{
			name:    "rejects_shared_halfLife_param",
			params:  map[string]string{"halfLife": "12h"},
			wantErr: `unknown parameter "halfLife"`,
		},
		{
			name:    "rejects_shared_safetyMargin_param",
			params:  map[string]string{"safetyMargin": "1.2"},
			wantErr: `unknown parameter "safetyMargin"`,
		},
		{
			name:    "rejects_shared_limitRatio_param",
			params:  map[string]string{"limitRatio": "1.5"},
			wantErr: `unknown parameter "limitRatio"`,
		},
		{
			name:    "rejects_invalid_cpuPercentile",
			params:  map[string]string{"cpuPercentile": "95"},
			wantErr: `invalid cpuPercentile "95"`,
		},
		{
			name:    "rejects_non_positive_memoryHalfLife",
			params:  map[string]string{"memoryHalfLife": "0s"},
			wantErr: "memoryHalfLife must be > 0",
		},
		{
			name:    "rejects_removed_labelKey_param",
			params:  map[string]string{"labelKey": "cloud.google.com/gke-nodepool"},
			wantErr: `unknown parameter "labelKey"`,
		},
		{
			name:    "rejects_kebab_case_param",
			params:  map[string]string{"cpu-safety-margin": "1.2"},
			wantErr: `unknown parameter "cpu-safety-margin"`,
		},
		{
			name:    "rejects_legacy_metric_param",
			params:  map[string]string{"metric": "cpu_usage"},
			wantErr: `unknown parameter "metric"`,
		},
		{
			name:    "rejects_singular_container_param",
			params:  map[string]string{"container": "fluentbit"},
			wantErr: `unknown parameter "container"`,
		},
		{
			name:    "rejects_containers_with_pod_level",
			params:  map[string]string{"resourceLevel": LevelPod, "containers": "fluentbit"},
			wantErr: `containers param is not allowed with resourceLevel "Pod"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			def := pb.RecommenderDefinition_builder{Name: new("ds"), Params: tc.params}.Build()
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
			if diff := cmp.Diff(tc.want, got, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
				t.Errorf("OwnedMetrics() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestDaemonSetRecommend(t *testing.T) {
	rec := &Recommender{}
	wlRef := daemonSetRef("log-agent")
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
		state        *pb.ControlMetrics
		ownedMetrics *pb.ControlMetrics
		workload     *pb.Workload
		events       []*pb.PodEvent
		want         *pb.Recommendation
	}{
		{
			name: "zero_config_sizes_all_containers_independently_per_node_with_per_container_fallback",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"cpuSafetyMargin":    "1",
					"memorySafetyMargin": "1",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "worker-east", "fluentbit", 0.6),
					sliceMetric("memory", label.Hostname, "worker-east", "fluentbit", 256*MiB),
					sliceMetric("cpu", label.Hostname, "worker-east", "reloader", 0.05),
					sliceMetric("memory", label.Hostname, "worker-east", "reloader", 32*MiB),
					sliceMetric("cpu", label.Hostname, "worker-west", "fluentbit", 0.12),
					sliceMetric("memory", label.Hostname, "worker-west", "fluentbit", 512*MiB),
					sliceMetric("cpu", label.Hostname, "worker-west", "reloader", 0.15),
					sliceMetric("memory", label.Hostname, "worker-west", "reloader", 64*MiB),
				},
			}.Build(),
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("fluentbit", map[string]string{"cpu": "600m", "memory": "536870912"}, nil),
					workloadRes("reloader", map[string]string{"cpu": "150m", "memory": "67108864"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "worker-east", "fluentbit", map[string]string{"cpu": "600m", "memory": "268435456"}, nil),
					labelledRes(label.Hostname, "worker-east", "reloader", map[string]string{"cpu": "50m", "memory": "33554432"}, nil),
					labelledRes(label.Hostname, "worker-west", "fluentbit", map[string]string{"cpu": "120m", "memory": "536870912"}, nil),
					labelledRes(label.Hostname, "worker-west", "reloader", map[string]string{"cpu": "150m", "memory": "67108864"}, nil),
				},
			}.Build(),
		},
		{
			name: "containers_param_filters_to_named_subset",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1",
					"containers":          "fluentbit,exporter",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "node-1", "fluentbit", 0.5),
					sliceMetric("cpu", label.Hostname, "node-1", "exporter", 0.1),
					sliceMetric("cpu", label.Hostname, "node-1", "ignored-sidecar", 0.9),
				},
			}.Build(),
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("exporter", map[string]string{"cpu": "100m"}, nil),
					workloadRes("fluentbit", map[string]string{"cpu": "500m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "node-1", "exporter", map[string]string{"cpu": "100m"}, nil),
					labelledRes(label.Hostname, "node-1", "fluentbit", map[string]string{"cpu": "500m"}, nil),
				},
			}.Build(),
		},
		{
			name: "pod_level_hostname_sizing_with_limit_ratio",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel":       LevelPod,
					"controlledResources": "cpu",
					"cpuSafetyMargin":     "1.2",
					"cpuLimitRatio":       "2",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "node-a", "", 0.5),
					sliceMetric("cpu", label.Hostname, "node-b", "", 0.1),
				},
			}.Build(),
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("", map[string]string{"cpu": "600m"}, map[string]string{"cpu": "1200m"}),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "node-a", "", map[string]string{"cpu": "600m"}, map[string]string{"cpu": "1200m"}),
					labelledRes(label.Hostname, "node-b", "", map[string]string{"cpu": "120m"}, map[string]string{"cpu": "240m"}),
				},
			}.Build(),
		},
		{
			name: "oom_survives_daemonset_pod_recreation_on_same_node_and_targets_only_oom_container",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("memory", label.Hostname, "node-east", "fluentbit", 400*MiB),
					sliceMetric("memory", label.Hostname, "node-east", "reloader", 40*MiB),
					sliceMetric("memory", label.Hostname, "node-west", "fluentbit", 100*MiB),
				},
			}.Build(),
			workload: pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("log-agent-new12")}.Build(),
					pb.PodState_builder{Name: new("log-agent-west1")}.Build(),
				},
			}.Build(),
			events: []*pb.PodEvent{
				oomPodEvent("e1", "log-agent-old99", "node-east", "fluentbit", 1000*MiB, 0, 0),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("fluentbit", map[string]string{"memory": "419430400"}, nil),
					workloadRes("reloader", map[string]string{"memory": "41943040"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "node-east", "fluentbit", map[string]string{"memory": "1258291200"}, nil),
					labelledRes(label.Hostname, "node-east", "reloader", map[string]string{"memory": "41943040"}, nil),
					labelledRes(label.Hostname, "node-west", "fluentbit", map[string]string{"memory": "104857600"}, nil),
				},
			}.Build(),
		},
		{
			name:         "oom_before_first_metric_scrape_emits_node_recommendation",
			def:          pb.RecommenderDefinition_builder{}.Build(),
			ownedMetrics: &pb.ControlMetrics{},
			events: []*pb.PodEvent{
				oomPodEvent("e1", "log-agent-abc", "node-1", "fluentbit", 128*MiB, 0, 0),
			},
			want: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "node-1", "fluentbit", map[string]string{"memory": "239075328"}, nil),
				},
			}.Build(),
		},
		{
			name: "zero_config_filters_init_and_removed_containers_using_workload",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"cpuSafetyMargin":    "1",
					"memorySafetyMargin": "1",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "node-1", "fluentbit", 0.5),
					sliceMetric("memory", label.Hostname, "node-1", "fluentbit", 128*MiB),
					// Init container metric and stale removed container metric must be filtered out.
					sliceMetric("cpu", label.Hostname, "node-1", "init-setup", 0.9),
					sliceMetric("memory", label.Hostname, "node-1", "old-sidecar", 512*MiB),
				},
			}.Build(),
			workload: pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{
						Name: new("log-agent-abc"),
						Containers: []*pb.ContainerState{
							pb.ContainerState_builder{Name: new("fluentbit")}.Build(),
						},
					}.Build(),
				},
			}.Build(),
			events: []*pb.PodEvent{
				// Init container OOM on a new node must not create a recommendation entry.
				oomPodEvent("e-init", "log-agent-new", "node-2", "init-setup", 256*MiB, 0, 0),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("fluentbit", map[string]string{"cpu": "500m", "memory": "134217728"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "node-1", "fluentbit", map[string]string{"cpu": "500m", "memory": "134217728"}, nil),
				},
			}.Build(),
		},
		{
			name: "per_resource_margins_and_limit_ratios_applied_independently",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"cpuSafetyMargin":    "2",
					"memorySafetyMargin": "1.5",
					"cpuLimitRatio":      "1.25",
					"memoryLimitRatio":   "2",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "node-1", "fluentbit", 0.2),
					sliceMetric("memory", label.Hostname, "node-1", "fluentbit", 100*MiB),
				},
			}.Build(),
			// CPU: 200m * 2 = 400m req, * 1.25 = 500m lim.
			// Memory: 100Mi * 1.5 = 150Mi (157286400) req, * 2 = 300Mi (314572800) lim.
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("fluentbit",
						map[string]string{"cpu": "400m", "memory": "157286400"},
						map[string]string{"cpu": "500m", "memory": "314572800"},
					),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "node-1", "fluentbit",
						map[string]string{"cpu": "400m", "memory": "157286400"},
						map[string]string{"cpu": "500m", "memory": "314572800"},
					),
				},
			}.Build(),
		},
		{
			name: "pod_level_oom_survives_daemonset_pod_recreation_on_same_node",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel":       LevelPod,
					"controlledResources": "memory",
					"memorySafetyMargin":  "1",
				},
			}.Build(),
			ownedMetrics: pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("memory", label.Hostname, "node-east", "", 200*MiB),
					sliceMetric("memory", label.Hostname, "node-west", "", 150*MiB),
				},
			}.Build(),
			workload: pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("log-agent-new12")}.Build(),
					pb.PodState_builder{Name: new("log-agent-west1")}.Build(),
				},
			}.Build(),
			// Old pod on node-east OOMKilled with pod memory limit 500Mi -> 500Mi * 1.2 = 600Mi (629145600).
			events: []*pb.PodEvent{
				oomPodEvent("e1", "log-agent-old99", "node-east", "sidecar", 0, 500*MiB, 250*MiB),
			},
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("", map[string]string{"memory": "209715200"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "node-east", "", map[string]string{"memory": "629145600"}, nil),
					labelledRes(label.Hostname, "node-west", "", map[string]string{"memory": "157286400"}, nil),
				},
			}.Build(),
		},
		{
			name: "rejects_unknown_param_in_recommend",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{"labelKey": "gpu-tier"},
			}.Build(),
			want: pb.Recommendation_builder{
				Message: new(`unknown parameter "labelKey"`),
			}.Build(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := rec.RecommendWithEvents(tc.def, tc.state, tc.ownedMetrics, 0, tc.workload, wlRef, tc.events)
			if diff := cmp.Diff(tc.want, got, opts...); diff != "" {
				t.Errorf("RecommendWithEvents() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("heterogeneous_nodes_worker_east_exceeds_worker_west", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{Params: map[string]string{"controlledResources": "cpu", "containers": "fluentbit"}}.Build(),
			nil,
			pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					sliceMetric("cpu", label.Hostname, "worker-east", "fluentbit", 0.6),
					sliceMetric("cpu", label.Hostname, "worker-west", "fluentbit", 0.12),
				},
			}.Build(),
			0, nil, wlRef,
		)
		byVal := map[string]resource.Quantity{}
		for _, lcr := range got.GetLabelledContainerResources() {
			if lcr.GetLabel().GetKey() != label.Hostname {
				t.Errorf("Label key = %q, want %q", lcr.GetLabel().GetKey(), label.Hostname)
			}
			byVal[lcr.GetLabel().GetValue()] = resource.MustParse(lcr.GetContainerResources().GetRequests()["cpu"])
		}
		qEast, okEast := byVal["worker-east"]
		qWest, okWest := byVal["worker-west"]
		if !okEast || !okWest {
			t.Fatalf("Expected worker-east and worker-west entries, got %v", byVal)
		}
		if qEast.Cmp(qWest) <= 0 {
			t.Errorf("Node %q CPU %s should exceed node %q CPU %s", "worker-east", qEast.String(), "worker-west", qWest.String())
		}
	})
}
