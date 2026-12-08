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
