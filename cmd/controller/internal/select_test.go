package internal

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

func TestSelectResourcesForPod(t *testing.T) {
	tests := []struct {
		name  string
		nodes []*corev1.Node
		pod   *corev1.Pod
		rec   *pb.Recommendation
		want  []*pb.ContainerResource
	}{
		{
			name: "unscheduled_pod_ignores_node_labels_and_uses_workload_fallback",
			nodes: []*corev1.Node{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "gpu-node-1",
						Labels: map[string]string{"accelerator": "nvidia-a100"},
					},
				},
			},
			pod: newPod(withMeta("default", "infer-new", nil)),
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes("accelerator", "nvidia-a100", "server", map[string]string{"cpu": "900m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("server", map[string]string{"cpu": "250m"}, nil),
				},
			}.Build(),
			want: []*pb.ContainerResource{
				workloadContainerRes("server", map[string]string{"cpu": "250m"}, nil),
			},
		},
		{
			name: "merge_max_skips_invalid_and_empty_and_merges_limits",
			pod:  newPod(withMeta("default", "app-0", map[string]string{"app": "app", "tier": "canary"})),
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes("app", "app", "server", map[string]string{"cpu": "not-a-qty", "memory": ""}, map[string]string{"cpu": "500m", "memory": "256Mi"}),
					labelledContainerRes("tier", "canary", "server", map[string]string{"cpu": "400m", "memory": "128Mi"}, map[string]string{"cpu": "800m", "memory": "128Mi"}),
				},
			}.Build(),
			want: []*pb.ContainerResource{
				workloadContainerRes("server", map[string]string{"cpu": "400m", "memory": "128Mi"}, map[string]string{"cpu": "800m", "memory": "256Mi"}),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lister := newTestNodeLister(t, tc.nodes...)
			got := selectResourcesForPod(tc.pod, tc.rec, lister)
			if diff := cmp.Diff(tc.want, got, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
				t.Errorf("selectResourcesForPod() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func withNodeAffinity(terms ...corev1.NodeSelectorTerm) podOpt {
	return func(p *corev1.Pod) {
		p.Spec.Affinity = &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
					NodeSelectorTerms: terms,
				},
			},
		}
	}
}

func TestTargetNodeName(t *testing.T) {
	singleTerm := corev1.NodeSelectorTerm{
		MatchFields: []corev1.NodeSelectorRequirement{
			{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"worker-east"}},
		},
	}
	multiValueTerm := corev1.NodeSelectorTerm{
		MatchFields: []corev1.NodeSelectorRequirement{
			{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"worker-east", "worker-west"}},
		},
	}

	tests := []struct {
		name string
		pod  *corev1.Pod
		want string
	}{
		{
			name: "spec_nodename_set",
			pod:  newPod(withNodeName("node-a")),
			want: "node-a",
		},
		{
			name: "single_node_metadata_name_affinity",
			pod:  newPod(withNodeAffinity(singleTerm)),
			want: "worker-east",
		},
		{
			name: "multi_value_metadata_name_affinity_ignored",
			pod:  newPod(withNodeAffinity(multiValueTerm)),
			want: "",
		},
		{
			name: "multi_term_affinity_ignored",
			pod:  newPod(withNodeAffinity(singleTerm, singleTerm)),
			want: "",
		},
		{
			name: "conflicting_metadata_name_fields_ignored",
			pod: newPod(withNodeAffinity(corev1.NodeSelectorTerm{
				MatchFields: []corev1.NodeSelectorRequirement{
					{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"worker-east"}},
					{Key: "metadata.name", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"worker-east"}},
				},
			})),
			want: "",
		},
		{
			name: "spec_nodename_precedes_affinity",
			pod:  newPod(withNodeName("worker-west"), withNodeAffinity(singleTerm)),
			want: "worker-west",
		},
		{
			name: "nil_pod_returns_empty",
			pod:  nil,
			want: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := targetNodeName(tc.pod); got != tc.want {
				t.Errorf("targetNodeName() = %q, want %q", got, tc.want)
			}
		})
	}
}
