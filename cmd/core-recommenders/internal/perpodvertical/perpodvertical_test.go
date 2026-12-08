package perpodvertical

import (
	stdcmp "cmp"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

func newNodeLister(t *testing.T, nodes ...*corev1.Node) corelisters.NodeLister {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	for _, n := range nodes {
		if err := indexer.Add(n); err != nil {
			t.Fatalf("failed to add node %q: %v", n.Name, err)
		}
	}
	return corelisters.NewNodeLister(indexer)
}

// podContainers builds a PodContainerMetrics entry: container name -> metric
// name -> value.
func podContainers(byContainer map[string]map[string]float64) *pb.ContainerMetrics {
	cm := pb.ContainerMetrics_builder{ContainerMetrics: make(map[string]*pb.MetricValues)}.Build()
	for name, values := range byContainer {
		cm.GetContainerMetrics()[name] = pb.MetricValues_builder{Values: values}.Build()
	}
	return cm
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

func TestPerPodVerticalRecommender(t *testing.T) {
	rec := &PerPodVerticalRecommender{}

	tests := []struct {
		name        string
		def         *pb.RecommenderDefinition
		state       *pb.ControlMetrics
		workload    *pb.Workload
		workloadRef *pb.WorkloadRef
		wantVote    *pb.Recommendation
	}{
		{
			name: "daemonset_keys_per_pod_by_node_hostname_with_fallback",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":    "pod_cpu",
					"target":    "1.0",
					"container": "fluentbit",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"log-agent-7k2p9": podContainers(map[string]map[string]float64{"fluentbit": {"pod_cpu": 0.6}}),
					"log-agent-9m4q1": podContainers(map[string]map[string]float64{"fluentbit": {"pod_cpu": 0.12}}),
				},
			}.Build(),
			workload: pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("log-agent-7k2p9"), NodeName: new("worker-east")}.Build(),
					pb.PodState_builder{Name: new("log-agent-9m4q1"), NodeName: new("worker-west")}.Build(),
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
					"metric":    "pod_cpu",
					"target":    "1.0",
					"container": "redis",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"cache-0": podContainers(map[string]map[string]float64{"redis": {"pod_cpu": 0.8}}),
					"cache-1": podContainers(map[string]map[string]float64{"redis": {"pod_cpu": 0.15}}),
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
			name: "basic_cpu_recommendation_with_safety_margin",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":       "pod_cpu",
					"target":       "0.8",
					"safetyMargin": "1.2",
					"container":    "main",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod1": podContainers(map[string]map[string]float64{"main": {"pod_cpu": 0.4}}), // 0.4 * (1.2 / 0.8) = 0.6 -> 600m
					"pod2": podContainers(map[string]map[string]float64{"main": {"pod_cpu": 0.8}}), // 0.8 * (1.2 / 0.8) = 1.2 -> 1200m
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("main", map[string]string{"cpu": "1200m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod1", "main", map[string]string{"cpu": "600m"}, nil),
					labelledRes(label.Pod, "pod2", "main", map[string]string{"cpu": "1200m"}, nil),
				},
			}.Build(),
		},
		{
			name: "only_target_container_usage_is_used",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":    "pod_cpu",
					"target":    "1.0",
					"container": "main",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				// The pod-level value mixes main and sidecar and must be ignored.
				PodMetrics: map[string]*pb.MetricValues{
					"pod1": pb.MetricValues_builder{Values: map[string]float64{"pod_cpu": 0.75}}.Build(),
				},
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod1": podContainers(map[string]map[string]float64{
						"main":    {"pod_cpu": 1.0},
						"sidecar": {"pod_cpu": 0.5},
					}),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("main", map[string]string{"cpu": "1000m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod1", "main", map[string]string{"cpu": "1000m"}, nil),
				},
			}.Build(),
		},
		{
			name: "pods_not_reporting_target_container_are_skipped",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":    "pod_cpu",
					"target":    "1.0",
					"container": "main",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod1": podContainers(map[string]map[string]float64{"main": {"pod_cpu": 0.3}}),
					"pod2": podContainers(map[string]map[string]float64{"sidecar": {"pod_cpu": 0.9}}),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("main", map[string]string{"cpu": "300m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod1", "main", map[string]string{"cpu": "300m"}, nil),
				},
			}.Build(),
		},
		{
			name: "cpu_bounds_minCpu_and_maxCpu",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":    "pod_cpu",
					"target":    "0.5",
					"container": "main",
					"minCpu":    "200m",
					"maxCpu":    "1000m",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod-low":  podContainers(map[string]map[string]float64{"main": {"pod_cpu": 0.05}}), // 0.05 / 0.5 = 0.1 (100m) -> minCpu 200m
					"pod-high": podContainers(map[string]map[string]float64{"main": {"pod_cpu": 1.5}}),  // 1.5 / 0.5 = 3.0 (3000m) -> maxCpu 1000m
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
			name: "memory_recommendation",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":       "pod_memory",
					"target":       "0.8",
					"safetyMargin": "1.2", // 262144000 * (1.2 / 0.8) = 393216000 bytes
					"container":    "main",
					"minMemory":    "128Mi",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod1": podContainers(map[string]map[string]float64{"main": {"pod_memory": 262144000}}), // 250Mi bytes
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("main", map[string]string{"memory": "393216000"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod1", "main", map[string]string{"memory": "393216000"}, nil),
				},
			}.Build(),
		},
		{
			name: "pod_scoped_metric_rejected",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":    "pod_cpu",
					"target":    "1.0",
					"container": "main",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodMetrics: map[string]*pb.MetricValues{
					"pod1": pb.MetricValues_builder{Values: map[string]float64{"pod_cpu": 0.5}}.Build(),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				Message: new(`metric "pod_cpu" has no per-container data: define it with scope "PodContainer"`),
			}.Build(),
		},
		{
			name: "no_metrics_at_all",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":    "pod_cpu",
					"target":    "1.0",
					"container": "main",
				},
			}.Build(),
			state: &pb.ControlMetrics{},
			wantVote: pb.Recommendation_builder{
				Message: new("no pod container metrics available"),
			}.Build(),
		},
		{
			name: "missing_container_param",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric": "pod_cpu",
					"target": "1.0",
				},
			}.Build(),
			state: &pb.ControlMetrics{},
			wantVote: pb.Recommendation_builder{
				Message: new("missing container param"),
			}.Build(),
		},
		{
			name: "container_level_with_limitRatio",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":     "pod_cpu",
					"target":     "1.0",
					"container":  "main",
					"limitRatio": "1.5",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod1": podContainers(map[string]map[string]float64{"main": {"pod_cpu": 0.4}}),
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
			name: "pod_level_sums_all_containers",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel": "Pod",
					"metric":        "pod_cpu",
					"target":        "0.8",
					"safetyMargin":  "1.2",
					"limitRatio":    "2",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					// (1.0 + 0.6) * 1.5 = 2.4 -> 2400m, limit 4800m
					"pod1": podContainers(map[string]map[string]float64{
						"main":    {"pod_cpu": 1.0},
						"sidecar": {"pod_cpu": 0.6},
					}),
					// A pod missing a container sums what it has: 0.2 * 1.5 = 0.3 -> 300m, limit 600m
					"pod2": podContainers(map[string]map[string]float64{
						"main": {"pod_cpu": 0.2},
					}),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("", map[string]string{"cpu": "2400m"}, map[string]string{"cpu": "4800m"}),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod1", "", map[string]string{"cpu": "2400m"}, map[string]string{"cpu": "4800m"}),
					labelledRes(label.Pod, "pod2", "", map[string]string{"cpu": "300m"}, map[string]string{"cpu": "600m"}),
				},
			}.Build(),
		},
		{
			name: "pod_level_bounds_apply_to_pod_total",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel": "Pod",
					"metric":        "pod_cpu",
					"target":        "1.0",
					"maxCpu":        "1",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					// 0.7 + 0.7 = 1.4 -> capped at 1000m, although each container is below the cap.
					"pod1": podContainers(map[string]map[string]float64{
						"a": {"pod_cpu": 0.7},
						"b": {"pod_cpu": 0.7},
					}),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("", map[string]string{"cpu": "1000m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Pod, "pod1", "", map[string]string{"cpu": "1000m"}, nil),
				},
			}.Build(),
		},
		{
			name: "pod_level_rejects_container_param",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel": "Pod",
					"metric":        "pod_cpu",
					"target":        "1.0",
					"container":     "main",
				},
			}.Build(),
			state: &pb.ControlMetrics{},
			wantVote: pb.Recommendation_builder{
				Message: new(`container param is not allowed with resourceLevel "Pod"`),
			}.Build(),
		},
		{
			name: "invalid_resourceLevel",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"resourceLevel": "Node",
					"metric":        "pod_cpu",
					"target":        "1.0",
				},
			}.Build(),
			state: &pb.ControlMetrics{},
			wantVote: pb.Recommendation_builder{
				Message: new(`invalid resourceLevel "Node": must be "Container" or "Pod"`),
			}.Build(),
		},
		{
			name: "daemonset_merges_same_node_and_skips_unscheduled_pod",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":    "pod_cpu",
					"target":    "1.0",
					"container": "fluentbit",
				},
			}.Build(),
			workloadRef: pb.WorkloadRef_builder{Kind: new("DaemonSet"), Name: new("log-agent")}.Build(),
			workload: pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("log-agent-old"), NodeName: new("worker-east")}.Build(),
					pb.PodState_builder{Name: new("log-agent-new"), NodeName: new("worker-east")}.Build(),
					pb.PodState_builder{Name: new("log-agent-pending"), NodeName: new("")}.Build(),
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"log-agent-old":     podContainers(map[string]map[string]float64{"fluentbit": {"pod_cpu": 0.2}}),
					"log-agent-new":     podContainers(map[string]map[string]float64{"fluentbit": {"pod_cpu": 0.6}}),
					"log-agent-pending": podContainers(map[string]map[string]float64{"fluentbit": {"pod_cpu": 0.9}}),
				},
			}.Build(),
			wantVote: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadRes("fluentbit", map[string]string{"cpu": "900m"}, nil),
				},
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledRes(label.Hostname, "worker-east", "fluentbit", map[string]string{"cpu": "600m"}, nil),
				},
			}.Build(),
		},
		{
			name: "limitRatio_below_1_rejected",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"metric":     "pod_cpu",
					"target":     "1.0",
					"container":  "main",
					"limitRatio": "0.5",
				},
			}.Build(),
			state: &pb.ControlMetrics{},
			wantVote: pb.Recommendation_builder{
				Message: new("limitRatio must be >= 1"),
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
			got := rec.Recommend(tc.def, tc.state, nil, 0, tc.workload, tc.workloadRef)
			if diff := cmp.Diff(tc.wantVote, got, opts...); diff != "" {
				t.Errorf("Recommend() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("deployment_node_label_gpu_tier", func(t *testing.T) {
		nodeLister := newNodeLister(t,
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-1", Labels: map[string]string{"gpu-tier": "a100"}}},
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-2", Labels: map[string]string{"gpu-tier": "t4"}}},
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-3", Labels: map[string]string{"gpu-tier": "a100"}}},
		)
		r := &PerPodVerticalRecommender{NodeLister: nodeLister}
		got := r.Recommend(
			pb.RecommenderDefinition_builder{Params: map[string]string{
				"metric":    "pod_cpu",
				"target":    "1.0",
				"container": "server",
				"labelKey":  "gpu-tier",
			}}.Build(),
			pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"infer-a1b2": podContainers(map[string]map[string]float64{"server": {"pod_cpu": 0.9}}),
					"infer-c3d4": podContainers(map[string]map[string]float64{"server": {"pod_cpu": 0.3}}),
					"infer-e5f6": podContainers(map[string]map[string]float64{"server": {"pod_cpu": 0.5}}), // also a100 -> max 900m
				},
			}.Build(),
			nil, 0,
			pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("infer-a1b2"), NodeName: new("gpu-1")}.Build(),
					pb.PodState_builder{Name: new("infer-c3d4"), NodeName: new("gpu-2")}.Build(),
					pb.PodState_builder{Name: new("infer-e5f6"), NodeName: new("gpu-3")}.Build(),
				},
			}.Build(),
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
		qA100, qT4 := byVal["a100"], byVal["t4"]
		if qA100.Cmp(qT4) <= 0 {
			t.Errorf("a100 CPU %s should exceed t4 CPU %s", qA100.String(), qT4.String())
		}
	})

	t.Run("multi_resource_overrides_and_invalid_params", func(t *testing.T) {
		cases := []struct {
			name    string
			params  map[string]string
			wantErr string
		}{
			{
				name:    "nan_target",
				params:  map[string]string{"metric": "pod_cpu", "target": "NaN", "container": "app"},
				wantErr: "invalid target format",
			},
			{
				name:    "inf_cpu_target",
				params:  map[string]string{"cpuMetric": "pod_cpu", "cpuTarget": "+Inf", "container": "app"},
				wantErr: "invalid cpuTarget format",
			},
			{
				name:    "nan_memory_limit_ratio",
				params:  map[string]string{"memoryMetric": "pod_mem", "memoryLimitRatio": "NaN", "container": "app"},
				wantErr: "invalid memoryLimitRatio format",
			},
			{
				name:    "cpu_limit_ratio_below_1",
				params:  map[string]string{"cpuMetric": "pod_cpu", "cpuLimitRatio": "0.5", "container": "app"},
				wantErr: "cpuLimitRatio must be >= 1",
			},
			{
				name:    "duplicate_cpu_target",
				params:  map[string]string{"metric": "pod_cpu", "target": "1.0", "cpuMetric": "pod_cpu2", "container": "app"},
				wantErr: `duplicate target for resource "cpu"`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := rec.Recommend(
					pb.RecommenderDefinition_builder{Params: tc.params}.Build(),
					&pb.ControlMetrics{},
					nil, 0, nil, nil,
				)
				if got.GetMessage() != tc.wantErr {
					t.Errorf("message = %q, want %q", got.GetMessage(), tc.wantErr)
				}
			})
		}

		t.Run("fallback_merges_per_resource_limits", func(t *testing.T) {
			got := rec.Recommend(
				pb.RecommenderDefinition_builder{
					Params: map[string]string{
						"container":        "app",
						"cpuMetric":        "pod_cpu",
						"cpuTarget":        "0.5",
						"cpuLimitRatio":    "2",
						"memoryMetric":     "pod_mem",
						"memoryTarget":     "1.0",
						"memoryLimitRatio": "1.5",
					},
				}.Build(),
				pb.ControlMetrics_builder{
					PodContainerMetrics: map[string]*pb.ContainerMetrics{
						"app-0": podContainers(map[string]map[string]float64{"app": {"pod_cpu": 0.5, "pod_mem": 100 * 1024 * 1024}}),
						"app-1": podContainers(map[string]map[string]float64{"app": {"pod_cpu": 0.1, "pod_mem": 200 * 1024 * 1024}}),
					},
				}.Build(),
				nil, 0, nil,
				pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("app")}.Build(),
			)
			if len(got.GetWorkloadResources()) != 1 {
				t.Fatalf("got %d workload resources, want 1", len(got.GetWorkloadResources()))
			}
			wr := got.GetWorkloadResources()[0]
			if wr.GetRequests()["cpu"] != "1000m" || wr.GetLimits()["cpu"] != "2000m" {
				t.Errorf("cpu req/lim = %s/%s, want 1000m/2000m", wr.GetRequests()["cpu"], wr.GetLimits()["cpu"])
			}
			if wr.GetRequests()["memory"] != "209715200" || wr.GetLimits()["memory"] != "314572800" {
				t.Errorf("memory req/lim = %s/%s, want 209715200/314572800", wr.GetRequests()["memory"], wr.GetLimits()["memory"])
			}
		})
	})

	t.Run("node_label_nil_lister_returns_fallback_with_message", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{
				Params: map[string]string{"metric": "pod_cpu", "target": "1.0", "container": "server", "labelKey": "gpu-tier"},
			}.Build(),
			pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"infer-a1b2": podContainers(map[string]map[string]float64{"server": {"pod_cpu": 0.4}}),
				},
			}.Build(),
			nil, 0,
			pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("infer-a1b2"), NodeName: new("gpu-1")}.Build(),
				},
			}.Build(),
			pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("infer")}.Build(),
		)
		if got.GetMessage() == "" {
			t.Errorf("expected diagnostic message when NodeLister is nil")
		}
		if len(got.GetLabelledContainerResources()) != 0 {
			t.Errorf("expected no labelled resources, got %v", got.GetLabelledContainerResources())
		}
		if len(got.GetWorkloadResources()) != 1 || got.GetWorkloadResources()[0].GetRequests()["cpu"] != "400m" {
			t.Errorf("unexpected workload fallback: %v", got.GetWorkloadResources())
		}
	})

	t.Run("node_label_missing_or_empty_skips_labelled_keeps_fallback", func(t *testing.T) {
		indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
		_ = indexer.Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n-empty", Labels: map[string]string{"gpu-tier": ""}}})
		_ = indexer.Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n-none"}})
		_ = indexer.Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n-t4", Labels: map[string]string{"gpu-tier": "t4"}}})
		nodeRec := &PerPodVerticalRecommender{NodeLister: corelisters.NewNodeLister(indexer)}

		got := nodeRec.Recommend(
			pb.RecommenderDefinition_builder{
				Params: map[string]string{"metric": "pod_cpu", "target": "1.0", "container": "server", "labelKey": "gpu-tier"},
			}.Build(),
			pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"p-empty": podContainers(map[string]map[string]float64{"server": {"pod_cpu": 0.8}}),
					"p-none":  podContainers(map[string]map[string]float64{"server": {"pod_cpu": 0.5}}),
					"p-t4":    podContainers(map[string]map[string]float64{"server": {"pod_cpu": 0.2}}),
				},
			}.Build(),
			nil, 0,
			pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("p-empty"), NodeName: new("n-empty")}.Build(),
					pb.PodState_builder{Name: new("p-none"), NodeName: new("n-none")}.Build(),
					pb.PodState_builder{Name: new("p-t4"), NodeName: new("n-t4")}.Build(),
				},
			}.Build(),
			pb.WorkloadRef_builder{Kind: new("DaemonSet"), Name: new("agent")}.Build(),
		)

		want := pb.Recommendation_builder{
			WorkloadResources: []*pb.ContainerResource{
				workloadRes("server", map[string]string{"cpu": "800m"}, nil),
			},
			LabelledContainerResources: []*pb.LabelledContainerResource{
				labelledRes("gpu-tier", "t4", "server", map[string]string{"cpu": "200m"}, nil),
			},
		}.Build()
		if diff := cmp.Diff(want, got, opts...); diff != "" {
			t.Errorf("Recommend() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("daemonset_worker_east_exceeds_worker_west", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{Params: map[string]string{"metric": "pod_cpu", "target": "1.0", "container": "fluentbit"}}.Build(),
			pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"log-agent-7k2p9": podContainers(map[string]map[string]float64{"fluentbit": {"pod_cpu": 0.6}}),
					"log-agent-9m4q1": podContainers(map[string]map[string]float64{"fluentbit": {"pod_cpu": 0.12}}),
				},
			}.Build(),
			nil, 0,
			pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("log-agent-7k2p9"), NodeName: new("worker-east")}.Build(),
					pb.PodState_builder{Name: new("log-agent-9m4q1"), NodeName: new("worker-west")}.Build(),
				},
			}.Build(),
			pb.WorkloadRef_builder{Kind: new("DaemonSet"), Name: new("log-agent")}.Build(),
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
			pb.RecommenderDefinition_builder{Params: map[string]string{"metric": "pod_cpu", "target": "1.0", "container": "redis"}}.Build(),
			pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"cache-0": podContainers(map[string]map[string]float64{"redis": {"pod_cpu": 0.8}}),
					"cache-1": podContainers(map[string]map[string]float64{"redis": {"pod_cpu": 0.15}}),
				},
			}.Build(),
			nil, 0, nil, pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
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

	t.Run("workload_fallback_takes_max_per_resource_across_pods", func(t *testing.T) {
		got := rec.Recommend(
			pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"cpuMetric":    "pod_cpu",
					"memoryMetric": "pod_memory",
					"container":    "redis",
				},
			}.Build(),
			pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"cache-0": podContainers(map[string]map[string]float64{
						"redis": {
							"pod_cpu":    0.8,
							"pod_memory": 256 * 1024 * 1024, // 256Mi
						},
					}),
					"cache-1": podContainers(map[string]map[string]float64{
						"redis": {
							"pod_cpu":    0.2,
							"pod_memory": 512 * 1024 * 1024, // 512Mi
						},
					}),
				},
			}.Build(),
			nil, 0, nil, pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("cache")}.Build(),
		)

		want := pb.Recommendation_builder{
			WorkloadResources: []*pb.ContainerResource{
				workloadRes("redis", map[string]string{"cpu": "800m", "memory": "536870912"}, nil),
			},
			LabelledContainerResources: []*pb.LabelledContainerResource{
				labelledRes(label.Pod, "cache-0", "redis", map[string]string{"cpu": "800m", "memory": "268435456"}, nil),
				labelledRes(label.Pod, "cache-1", "redis", map[string]string{"cpu": "200m", "memory": "536870912"}, nil),
			},
		}.Build()
		if diff := cmp.Diff(want, got, opts...); diff != "" {
			t.Errorf("Recommend() mismatch (-want +got):\n%s", diff)
		}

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
}
