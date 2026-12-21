package internal

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/go-cmp/cmp"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

func TestWebhookAdmitPod(t *testing.T) {
	tests := []struct {
		name      string
		policyID  policy.ID
		selector  string
		nodes     []*corev1.Node
		rec       *pb.Recommendation
		pod       *corev1.Pod
		wantPatch []jsonPatchOp
	}{
		{
			name:     "recreated_statefulset_pod_gets_per_pod_resources",
			policyID: policy.ID{Namespace: "default", Name: "cache"},
			selector: "app=cache",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "cache-0", "redis", map[string]string{"cpu": "300m", "memory": "512Mi"}, nil),
					labelledContainerRes(label.Pod, "cache-1", "redis", map[string]string{"cpu": "800m", "memory": "1Gi"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("redis", map[string]string{"cpu": "800m", "memory": "1Gi"}, nil),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "cache-0", map[string]string{"app": "cache"}),
				withContainer("redis", rl("cpu", "100m", "memory", "128Mi"), nil),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/containers/0/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "300m", "memory", "512Mi"),
					},
				},
			},
		},
		{
			name:     "renamed_deployment_pod_gets_workload_fallback",
			policyID: policy.ID{Namespace: "default", Name: "api"},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-7f9b", "app", map[string]string{"cpu": "300m", "memory": "256Mi"}, nil),
					labelledContainerRes(label.Pod, "api-2m4k", "app", map[string]string{"cpu": "600m", "memory": "512Mi"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("app", map[string]string{"cpu": "600m", "memory": "512Mi"}, nil),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "api-9c2d", map[string]string{"app": "api"}),
				withContainer("app", rl("cpu", "100m", "memory", "128Mi"), nil),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/containers/0/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "600m", "memory", "512Mi"),
					},
				},
			},
		},
		{
			name:     "daemonset_pod_node_affinity_matches_target_node",
			policyID: policy.ID{Namespace: "default", Name: "log-agent"},
			selector: "app=log-agent",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "worker-east", "fluentbit", map[string]string{"cpu": "300m"}, nil),
					labelledContainerRes(label.Hostname, "worker-west", "fluentbit", map[string]string{"cpu": "600m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("fluentbit", map[string]string{"cpu": "600m"}, nil),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "log-agent-4p8r2", map[string]string{"app": "log-agent"}),
				withNodeAffinity(corev1.NodeSelectorTerm{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"worker-east"}},
					},
				}),
				withContainer("fluentbit", rl("cpu", "100m"), nil),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/containers/0/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "300m"),
					},
				},
			},
		},
		{
			name:     "unscheduled_deployment_pod_uses_workload_fallback",
			policyID: policy.ID{Namespace: "default", Name: "infer"},
			selector: "app=infer",
			nodes: []*corev1.Node{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "gpu-t4",
						Labels: map[string]string{"accelerator": "nvidia-t4"},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "gpu-a100",
						Labels: map[string]string{"accelerator": "nvidia-a100"},
					},
				},
			},
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes("accelerator", "nvidia-t4", "server", map[string]string{"cpu": "300m"}, nil),
					labelledContainerRes("accelerator", "nvidia-a100", "server", map[string]string{"cpu": "900m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("server", map[string]string{"cpu": "900m"}, nil),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "infer-7x3k", map[string]string{"app": "infer"}),
				withContainer("server", rl("cpu", "100m"), nil),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/containers/0/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "900m"),
					},
				},
			},
		},
		{
			name:     "pod_level_admission_clamps_to_container_requests_and_limits",
			policyID: policy.ID{Namespace: "default", Name: "pod-agent"},
			selector: "app=pod-agent",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "worker-1", "",
						map[string]string{"cpu": "58m", "memory": "32Mi"},
						map[string]string{"cpu": "87m", "memory": "48Mi"},
					),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "pod-agent-new", map[string]string{"app": "pod-agent"}),
				withNodeAffinity(corev1.NodeSelectorTerm{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"worker-1"}},
					},
				}),
				withPodResources(rl("cpu", "200m", "memory", "128Mi"), rl("cpu", "1", "memory", "256Mi")),
				withContainer("app", rl("cpu", "100m", "memory", "64Mi"), rl("cpu", "500m", "memory", "128Mi")),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "100m", "memory", "64Mi"),
						Limits:   rl("cpu", "500m", "memory", "128Mi"),
					},
				},
			},
		},
		{
			name:     "pod_level_admission_clamps_to_init_container_requests",
			policyID: policy.ID{Namespace: "default", Name: "init-pod-agent"},
			selector: "app=init-pod-agent",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "worker-1", "",
						map[string]string{"cpu": "58m", "memory": "64Mi"},
						nil,
					),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "init-pod-agent-new", map[string]string{"app": "init-pod-agent"}),
				withNodeAffinity(corev1.NodeSelectorTerm{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"worker-1"}},
					},
				}),
				withPodResources(rl("cpu", "400m", "memory", "256Mi"), rl("cpu", "1", "memory", "512Mi")),
				withInitContainer("setup", false /* restartable */, rl("cpu", "300m", "memory", "200Mi"), rl("cpu", "600m", "memory", "300Mi")),
				withContainer("app", rl("cpu", "100m", "memory", "64Mi"), nil),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "300m", "memory", "200Mi"),
						Limits:   rl("cpu", "1", "memory", "512Mi"),
					},
				},
			},
		},
		{
			name:     "container_admission_clamps_under_pod_level_resources",
			policyID: policy.ID{Namespace: "default", Name: "ctr-under-podres"},
			selector: "app=ctr-under-podres",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "worker-1", "app",
						map[string]string{"cpu": "58m", "memory": "150Mi"},
						map[string]string{"memory": "225Mi"},
					),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "ctr-under-podres-new", map[string]string{"app": "ctr-under-podres"}),
				withNodeAffinity(corev1.NodeSelectorTerm{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"worker-1"}},
					},
				}),
				withPodResources(rl("cpu", "200m", "memory", "128Mi"), rl("cpu", "300m", "memory", "192Mi")),
				withContainer("app", rl("cpu", "50m", "memory", "64Mi"), rl("cpu", "200m", "memory", "160Mi")),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/containers/0/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "58m", "memory", "128Mi"),
						Limits:   rl("cpu", "200m", "memory", "192Mi"),
					},
				},
			},
		},
		{
			name:     "multi_container_admission_tracks_cumulative_pod_level_headroom",
			policyID: policy.ID{Namespace: "default", Name: "multi-ctr"},
			selector: "app=multi-ctr",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "worker-1", "a", map[string]string{"memory": "150Mi"}, map[string]string{"memory": "225Mi"}),
					labelledContainerRes(label.Hostname, "worker-1", "b", map[string]string{"memory": "150Mi"}, map[string]string{"memory": "225Mi"}),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "multi-ctr-new", map[string]string{"app": "multi-ctr"}),
				withNodeAffinity(corev1.NodeSelectorTerm{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"worker-1"}},
					},
				}),
				withPodResources(rl("memory", "200Mi"), rl("memory", "256Mi")),
				withContainer("a", rl("memory", "64Mi"), rl("memory", "128Mi")),
				withContainer("b", rl("memory", "64Mi"), rl("memory", "128Mi")),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/containers/0/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("memory", "136Mi"),
						Limits:   rl("memory", "225Mi"),
					},
				},
				{
					Op:   "add",
					Path: "/spec/containers/1/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("memory", "64Mi"),
						Limits:   rl("memory", "225Mi"),
					},
				},
			},
		},
		{
			name:     "guaranteed_pod_without_spec_resources_preserves_qos_on_cpu_only_pod_level_admission",
			policyID: policy.ID{Namespace: "default", Name: "guaranteed-podlevel"},
			selector: "app=guaranteed-podlevel",
			rec: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("", map[string]string{"cpu": "200m"}, nil),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "guaranteed-podlevel-1", map[string]string{"app": "guaranteed-podlevel"}),
				withContainer("app", rl("cpu", "100m", "memory", "64Mi"), rl("cpu", "100m", "memory", "64Mi")),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "200m", "memory", "64Mi"),
						Limits:   rl("cpu", "200m", "memory", "64Mi"),
					},
				},
			},
		},
		{
			name:     "guaranteed_pod_with_spec_resources_preserves_qos_on_pod_level_scale_down",
			policyID: policy.ID{Namespace: "default", Name: "guaranteed-scaledown"},
			selector: "app=guaranteed-scaledown",
			rec: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("", map[string]string{"cpu": "200m"}, nil),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "guaranteed-scaledown-1", map[string]string{"app": "guaranteed-scaledown"}),
				withPodResources(rl("cpu", "500m", "memory", "256Mi"), rl("cpu", "500m", "memory", "256Mi")),
				withContainer("app", rl("cpu", "100m", "memory", "64Mi"), rl("cpu", "100m", "memory", "64Mi")),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "200m", "memory", "256Mi"),
						Limits:   rl("cpu", "200m", "memory", "256Mi"),
					},
				},
			},
		},
		{
			name:     "guaranteed_pod_container_level_admission_preserves_qos_on_scale_down",
			policyID: policy.ID{Namespace: "default", Name: "guaranteed-ctr"},
			selector: "app=guaranteed-ctr",
			rec: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("app", map[string]string{"cpu": "200m"}, nil),
				},
			}.Build(),
			pod: newPod(
				withMeta("default", "guaranteed-ctr-1", map[string]string{"app": "guaranteed-ctr"}),
				withContainer("app", rl("cpu", "500m", "memory", "256Mi"), rl("cpu", "500m", "memory", "256Mi")),
			),
			wantPatch: []jsonPatchOp{
				{
					Op:   "add",
					Path: "/spec/containers/0/resources",
					Value: corev1.ResourceRequirements{
						Requests: rl("cpu", "200m", "memory", "256Mi"),
						Limits:   rl("cpu", "200m", "memory", "256Mi"),
					},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := NewState()
			st.setSelector(tc.policyID, tc.selector)
			st.setRecommendation(tc.policyID, tc.rec)

			ctrl := &Controller{
				state:      st,
				nodeLister: newTestNodeLister(t, tc.nodes...),
			}

			rawPod, err := json.Marshal(tc.pod)
			if err != nil {
				t.Fatalf("marshal pod: %v", err)
			}
			review := admissionv1.AdmissionReview{
				TypeMeta: metav1.TypeMeta{
					APIVersion: admissionv1.SchemeGroupVersion.String(),
					Kind:       "AdmissionReview",
				},
				Request: &admissionv1.AdmissionRequest{
					UID:       types.UID("req-1"),
					Kind:      metav1.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"},
					Operation: admissionv1.Create,
					Namespace: tc.pod.Namespace,
					Name:      tc.pod.Name,
					Object:    runtime.RawExtension{Raw: rawPod},
				},
			}
			body, err := json.Marshal(review)
			if err != nil {
				t.Fatalf("marshal review: %v", err)
			}

			req := httptest.NewRequest(http.MethodPost, "/mutate", bytes.NewReader(body))
			rr := httptest.NewRecorder()
			ctrl.WebhookHandler().ServeHTTP(rr, req)

			if rr.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rr.Code, rr.Body.String())
			}

			var out admissionv1.AdmissionReview
			if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
				t.Fatalf("unmarshal response: %v", err)
			}
			if out.Response == nil || !out.Response.Allowed {
				t.Fatalf("unexpected admission response: %+v", out.Response)
			}
			if len(tc.wantPatch) == 0 {
				if len(out.Response.Patch) != 0 {
					t.Errorf("expected no patch, got %s", out.Response.Patch)
				}
				return
			}
			if out.Response.PatchType == nil || *out.Response.PatchType != admissionv1.PatchTypeJSONPatch {
				t.Fatalf("patchType = %v, want JSONPatch", out.Response.PatchType)
			}

			// Re-marshal wantPatch through JSON so ResourceRequirements fields normalize identically.
			wantJSON, err := json.Marshal(tc.wantPatch)
			if err != nil {
				t.Fatalf("marshal wantPatch: %v", err)
			}
			var wantNormalized, gotNormalized []map[string]any
			if err := json.Unmarshal(wantJSON, &wantNormalized); err != nil {
				t.Fatalf("unmarshal wantJSON: %v", err)
			}
			if err := json.Unmarshal(out.Response.Patch, &gotNormalized); err != nil {
				t.Fatalf("unmarshal gotPatch: %v", err)
			}
			if diff := cmp.Diff(wantNormalized, gotNormalized); diff != "" {
				t.Errorf("patch mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
