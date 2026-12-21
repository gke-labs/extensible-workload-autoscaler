package internal

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

func withMeta(ns, name string, labels map[string]string) podOpt {
	return func(p *corev1.Pod) {
		p.Namespace = ns
		p.Name = name
		p.Labels = labels
	}
}

func withNodeName(nodeName string) podOpt {
	return func(p *corev1.Pod) {
		p.Spec.NodeName = nodeName
	}
}

func withCondition(condType corev1.PodConditionType, status corev1.ConditionStatus, reason string) podOpt {
	return func(p *corev1.Pod) {
		p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{
			Type:   condType,
			Status: status,
			Reason: reason,
		})
	}
}

func labelledContainerRes(key, val, container string, req, lim map[string]string) *pb.LabelledContainerResource {
	return pb.LabelledContainerResource_builder{
		Label: pb.MetricLabel_builder{Key: new(key), Value: new(val)}.Build(),
		ContainerResources: pb.ContainerResource_builder{
			ContainerName: new(container),
			Requests:      req,
			Limits:        lim,
		}.Build(),
	}.Build()
}

func podContainerRes(podName, container string, req, lim map[string]string) *pb.PodContainerResource {
	return pb.PodContainerResource_builder{
		PodName: new(podName),
		ContainerResources: pb.ContainerResource_builder{
			ContainerName: new(container),
			Requests:      req,
			Limits:        lim,
		}.Build(),
	}.Build()
}

func workloadContainerRes(container string, req, lim map[string]string) *pb.ContainerResource {
	return pb.ContainerResource_builder{
		ContainerName: new(container),
		Requests:      req,
		Limits:        lim,
	}.Build()
}

func newTestNodeLister(t *testing.T, nodes ...*corev1.Node) corelisters.NodeLister {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	for _, n := range nodes {
		if err := indexer.Add(n); err != nil {
			t.Fatalf("failed to add node %q: %v", n.Name, err)
		}
	}
	return corelisters.NewNodeLister(indexer)
}

func TestActuate(t *testing.T) {
	tests := []struct {
		name          string
		policy        *xasv1.ScalingPolicy
		nodes         []*corev1.Node
		pods          []runtime.Object
		selector      string
		rec           *pb.Recommendation
		patchErr      error
		wantResizes   map[string]map[string]map[string]map[string]string // pod -> container -> "requests"/"limits" -> resource -> val
		wantEvictions []string
	}{
		{
			name: "labelled_overrides_deprecated_for_same_pod",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "billing"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "billing-abc", map[string]string{"app": "billing"}),
					withContainer("api", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=billing",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "billing-abc", "api", map[string]string{"cpu": "400m"}, nil),
				},
				PodContainerResources: []*pb.PodContainerResource{
					podContainerRes("billing-abc", "api", map[string]string{"cpu": "600m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"billing-abc": {
					"api": {
						"requests": {"cpu": "400m"},
					},
				},
			},
		},
		{
			name: "deprecated_applies_when_labelled_empty",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "billing"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "billing-abc", map[string]string{"app": "billing"}),
					withContainer("api", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=billing",
			rec: pb.Recommendation_builder{
				PodContainerResources: []*pb.PodContainerResource{
					podContainerRes("billing-abc", "api", map[string]string{"cpu": "200m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("api", map[string]string{"cpu": "150m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"billing-abc": {
					"api": {
						"requests": {"cpu": "200m"},
					},
				},
			},
		},
		{
			name: "unmatched_labelled_uses_deprecated_before_workload",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "billing"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "billing-xyz", map[string]string{"app": "billing"}),
					withContainer("api", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=billing",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "billing-abc", "api", map[string]string{"cpu": "400m"}, nil),
				},
				PodContainerResources: []*pb.PodContainerResource{
					podContainerRes("billing-xyz", "api", map[string]string{"cpu": "200m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("api", map[string]string{"cpu": "150m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"billing-xyz": {
					"api": {
						"requests": {"cpu": "200m"},
					},
				},
			},
		},
		{
			name: "pod_matches_by_assigned_node_hostname",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "log-agent"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "log-agent-7k2p9", map[string]string{"app": "log-agent"}),
					withNodeName("worker-east"),
					withContainer("fluentbit", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=log-agent",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "worker-east", "fluentbit", map[string]string{"cpu": "500m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("fluentbit", map[string]string{"cpu": "150m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"log-agent-7k2p9": {
					"fluentbit": {
						"requests": {"cpu": "500m"},
					},
				},
			},
		},
		{
			name: "unassigned_pod_does_not_match_empty_hostname",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "log-agent"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "log-agent-pending", map[string]string{"app": "log-agent"}),
					withContainer("fluentbit", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=log-agent",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "", "fluentbit", map[string]string{"cpu": "500m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("fluentbit", map[string]string{"cpu": "150m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"log-agent-pending": {
					"fluentbit": {
						"requests": {"cpu": "150m"},
					},
				},
			},
		},
		{
			name: "pod_matches_by_pod_label",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "checkout"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "checkout-8x2q", map[string]string{"app": "checkout", "tier": "canary"}),
					withContainer("web", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=checkout",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes("tier", "canary", "web", map[string]string{"cpu": "450m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("web", map[string]string{"cpu": "200m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"checkout-8x2q": {
					"web": {
						"requests": {"cpu": "450m"},
					},
				},
			},
		},
		{
			name: "scheduled_pod_matches_node_label",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "infer"},
			},
			nodes: []*corev1.Node{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "gpu-node-1",
						Labels: map[string]string{"accelerator": "nvidia-a100"},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "infer-a1b2", map[string]string{"app": "infer"}),
					withNodeName("gpu-node-1"),
					withContainer("server", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=infer",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes("accelerator", "nvidia-a100", "server", map[string]string{"cpu": "900m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("server", map[string]string{"cpu": "250m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"infer-a1b2": {
					"server": {
						"requests": {"cpu": "900m"},
					},
				},
			},
		},
		{
			name: "missing_node_falls_back_to_workload_resources",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "infer"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "infer-missing-node", map[string]string{"app": "infer"}),
					withNodeName("deleted-node"),
					withContainer("server", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=infer",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes("accelerator", "nvidia-a100", "server", map[string]string{"cpu": "900m"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("server", map[string]string{"cpu": "250m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"infer-missing-node": {
					"server": {
						"requests": {"cpu": "250m"},
					},
				},
			},
		},
		{
			name: "multiple_matching_entries_merge_by_maximum",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "infer"},
			},
			nodes: []*corev1.Node{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "gpu-node-1",
						Labels: map[string]string{"accelerator": "nvidia-a100"},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "infer-a1b2", map[string]string{"app": "infer"}),
					withNodeName("gpu-node-1"),
					withContainer("server", rl("cpu", "100m", "memory", "128Mi"), nil),
					withContainer("sidecar", rl("cpu", "50m", "memory", "32Mi"), nil),
				),
			},
			selector: "app=infer",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "gpu-node-1", "server", map[string]string{"cpu": "500m", "memory": "256Mi"}, nil),
					labelledContainerRes("accelerator", "nvidia-a100", "server", map[string]string{"cpu": "300m", "memory": "512Mi"}, nil),
					labelledContainerRes(label.Hostname, "gpu-node-1", "sidecar", map[string]string{"cpu": "100m", "memory": "64Mi"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"infer-a1b2": {
					"server": {
						"requests": {"cpu": "500m", "memory": "512Mi"},
					},
					"sidecar": {
						"requests": {"cpu": "100m", "memory": "64Mi"},
					},
				},
			},
		},
		{
			name: "unmatched_pod_falls_back_to_merged_workload_resources",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-new", map[string]string{"app": "api"}),
					withContainer("app", rl("cpu", "100m", "memory", "128Mi"), nil),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-old", "app", map[string]string{"cpu": "700m", "memory": "1Gi"}, nil),
				},
				WorkloadResources: []*pb.ContainerResource{
					workloadContainerRes("app", map[string]string{"cpu": "200m", "memory": "512Mi"}, nil),
					workloadContainerRes("app", map[string]string{"cpu": "350m", "memory": "256Mi"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"api-new": {
					"app": {
						"requests": {"cpu": "350m", "memory": "512Mi"},
					},
				},
			},
		},
		{
			name: "feasible_pod_resize_updates_inplace_without_eviction",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
				Spec: xasv1.ScalingPolicySpec{
					Vertical: &xasv1.VerticalScaling{
						ActuationPolicy: &xasv1.ActuationPolicy{InPlaceFallback: "EvictOnFailure"},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-7f9b", map[string]string{"app": "api"}),
					withQoS(corev1.PodQOSBurstable),
					withContainer("app", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-7f9b", "app", map[string]string{"cpu": "300m"}, nil),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"api-7f9b": {
					"app": {
						"requests": {"cpu": "300m"},
					},
				},
			},
		},
		{
			name: "sync_resize_failure_evicts_besteffort_under_evict_on_failure",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
				Spec: xasv1.ScalingPolicySpec{
					Vertical: &xasv1.VerticalScaling{
						ActuationPolicy: &xasv1.ActuationPolicy{
							InPlaceFallback: "EvictOnFailure",
						},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-4k8m", map[string]string{"app": "api"}),
					withQoS(corev1.PodQOSBestEffort),
					withContainer("app", nil, nil),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-4k8m", "app", map[string]string{"cpu": "250m"}, nil),
				},
			}.Build(),
			wantResizes:   map[string]map[string]map[string]map[string]string{},
			wantEvictions: []string{"api-4k8m"},
		},
		{
			name: "patch_api_error_evicts_under_evict_on_failure",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
				Spec: xasv1.ScalingPolicySpec{
					Vertical: &xasv1.VerticalScaling{
						ActuationPolicy: &xasv1.ActuationPolicy{
							InPlaceFallback: "EvictOnFailure",
						},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-7f9b", map[string]string{"app": "api"}),
					withQoS(corev1.PodQOSBurstable),
					withContainer("app", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-7f9b", "app", map[string]string{"cpu": "300m"}, nil),
				},
			}.Build(),
			patchErr: apierrors.NewBadRequest("apiserver rejected resize"),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"api-7f9b": {
					"app": {
						"requests": {"cpu": "300m"},
					},
				},
			},
			wantEvictions: []string{"api-7f9b"},
		},
		{
			name: "transient_patch_error_does_not_evict_under_evict_on_failure",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
				Spec: xasv1.ScalingPolicySpec{
					Vertical: &xasv1.VerticalScaling{
						ActuationPolicy: &xasv1.ActuationPolicy{
							InPlaceFallback: "EvictOnFailure",
						},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-7f9b", map[string]string{"app": "api"}),
					withQoS(corev1.PodQOSBurstable),
					withContainer("app", rl("cpu", "100m"), nil),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-7f9b", "app", map[string]string{"cpu": "300m"}, nil),
				},
			}.Build(),
			patchErr: apierrors.NewServiceUnavailable("apiserver busy"),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"api-7f9b": {
					"app": {
						"requests": {"cpu": "300m"},
					},
				},
			},
		},
		{
			name: "pending_infeasible_resize_evicts_under_evict_on_failure",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
				Spec: xasv1.ScalingPolicySpec{
					Vertical: &xasv1.VerticalScaling{
						ActuationPolicy: &xasv1.ActuationPolicy{
							InPlaceFallback: "EvictOnFailure",
						},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-7f9b", map[string]string{"app": "api"}),
					withQoS(corev1.PodQOSBurstable),
					withContainer("app", rl("cpu", "300m"), nil),
					withCondition(corev1.PodResizePending, corev1.ConditionTrue, corev1.PodReasonInfeasible),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-7f9b", "app", map[string]string{"cpu": "300m"}, nil),
				},
			}.Build(),
			wantResizes:   map[string]map[string]map[string]map[string]string{},
			wantEvictions: []string{"api-7f9b"},
		},
		{
			name: "pending_deferred_resize_evicts_under_evict_on_failure",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
				Spec: xasv1.ScalingPolicySpec{
					Vertical: &xasv1.VerticalScaling{
						ActuationPolicy: &xasv1.ActuationPolicy{
							InPlaceFallback: "EvictOnFailure",
						},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-7f9b", map[string]string{"app": "api"}),
					withQoS(corev1.PodQOSBurstable),
					withContainer("app", rl("cpu", "300m"), nil),
					withCondition(corev1.PodResizePending, corev1.ConditionTrue, corev1.PodReasonDeferred),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-7f9b", "app", map[string]string{"cpu": "300m"}, nil),
				},
			}.Build(),
			wantResizes:   map[string]map[string]map[string]map[string]string{},
			wantEvictions: []string{"api-7f9b"},
		},
		{
			name: "default_ignore_policy_skips_eviction_on_infeasible_pending",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-7f9b", map[string]string{"app": "api"}),
					withQoS(corev1.PodQOSBurstable),
					withContainer("app", rl("cpu", "300m"), nil),
					withCondition(corev1.PodResizePending, corev1.ConditionTrue, corev1.PodReasonInfeasible),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-7f9b", "app", map[string]string{"cpu": "300m"}, nil),
				},
			}.Build(),
			wantResizes:   map[string]map[string]map[string]map[string]string{},
			wantEvictions: nil,
		},
		{
			name: "explicit_ignore_policy_skips_eviction_on_sync_failure",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api"},
				Spec: xasv1.ScalingPolicySpec{
					Vertical: &xasv1.VerticalScaling{
						ActuationPolicy: &xasv1.ActuationPolicy{
							InPlaceFallback: "Ignore",
						},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "api-4k8m", map[string]string{"app": "api"}),
					withQoS(corev1.PodQOSBestEffort),
					withContainer("app", nil, nil),
				),
			},
			selector: "app=api",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Pod, "api-4k8m", "app", map[string]string{"cpu": "250m"}, nil),
				},
			}.Build(),
			wantResizes:   map[string]map[string]map[string]map[string]string{},
			wantEvictions: nil,
		},
		{
			name: "multi_container_under_pod_resources_drops_saturated_memory_without_eviction",
			policy: &xasv1.ScalingPolicy{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "multi-unset"},
				Spec: xasv1.ScalingPolicySpec{
					Vertical: &xasv1.VerticalScaling{
						ActuationPolicy: &xasv1.ActuationPolicy{InPlaceFallback: "EvictOnFailure"},
					},
				},
			},
			pods: []runtime.Object{
				newPod(
					withMeta("default", "multi-unset-1", map[string]string{"app": "multi-unset"}),
					withNodeName("worker-1"),
					withQoS(corev1.PodQOSBurstable),
					withPodResources(rl("cpu", "200m", "memory", "200Mi"), rl("cpu", "400m", "memory", "256Mi")),
					withContainer("a", nil, nil),
					withContainer("b", nil, nil),
				),
			},
			selector: "app=multi-unset",
			rec: pb.Recommendation_builder{
				LabelledContainerResources: []*pb.LabelledContainerResource{
					labelledContainerRes(label.Hostname, "worker-1", "a", map[string]string{"cpu": "100m", "memory": "220Mi"}, map[string]string{"memory": "330Mi"}),
					labelledContainerRes(label.Hostname, "worker-1", "b", map[string]string{"cpu": "100m", "memory": "220Mi"}, map[string]string{"memory": "330Mi"}),
				},
			}.Build(),
			wantResizes: map[string]map[string]map[string]map[string]string{
				"multi-unset-1": {
					"a": {
						"requests": {"cpu": "100m", "memory": "200Mi"},
						"limits":   {"memory": "256Mi"},
					},
					"b": {
						"requests": {"cpu": "100m"},
					},
				},
			},
			wantEvictions: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kube := fake.NewClientset(tc.pods...)
			if tc.patchErr != nil {
				kube.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, tc.patchErr
				})
			}
			ctrl := &Controller{
				kubeclientset: kube,
				nodeLister:    newTestNodeLister(t, tc.nodes...),
			}
			scale := &autoscalingv1.Scale{
				ObjectMeta: metav1.ObjectMeta{Namespace: tc.policy.Namespace, Name: tc.policy.Name},
				Spec:       autoscalingv1.ScaleSpec{Replicas: 1},
			}
			target := &targetState{
				name:            scale.Name,
				selector:        tc.selector,
				currentReplicas: scale.Spec.Replicas,
				targetResource:  schema.GroupResource{Group: "apps", Resource: "deployments"},
				scale:           scale,
			}
			if err := ctrl.actuate(tc.policy, target, tc.selector, tc.rec); err != nil {
				t.Fatalf("actuate() error = %v", err)
			}

			gotResizes := map[string]map[string]map[string]map[string]string{}
			var gotEvictions []string
			for _, a := range kube.Actions() {
				if a.GetResource().Resource == "pods" && a.GetVerb() == "delete" {
					da := a.(k8stesting.DeleteAction)
					gotEvictions = append(gotEvictions, da.GetName())
					continue
				}
				if a.GetVerb() != "patch" || a.GetResource().Resource != "pods" || a.GetSubresource() != "resize" {
					continue
				}
				pa := a.(k8stesting.PatchAction)
				containers, _ := decode(t, pa.GetPatch())
				if _, ok := gotResizes[pa.GetName()]; !ok {
					gotResizes[pa.GetName()] = map[string]map[string]map[string]string{}
				}
				for _, c := range containers {
					cName, _ := c["name"].(string)
					resMap, _ := c["resources"].(map[string]any)
					perContainer := map[string]map[string]string{}
					for _, sec := range []string{"requests", "limits"} {
						if raw, ok := resMap[sec].(map[string]any); ok {
							m := map[string]string{}
							for k, v := range raw {
								if s, ok := v.(string); ok {
									m[k] = s
								}
							}
							if len(m) > 0 {
								perContainer[sec] = m
							}
						}
					}
					gotResizes[pa.GetName()][cName] = perContainer
				}
			}

			if diff := cmp.Diff(tc.wantResizes, gotResizes); diff != "" {
				t.Errorf("resize patches mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantEvictions, gotEvictions); diff != "" {
				t.Errorf("evictions mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
