package perpodvertical

import (
	stdcmp "cmp"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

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
}
