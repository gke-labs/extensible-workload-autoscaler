package internal

import (
	"context"
	"log/slog"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
)

// actuateVertical applies vertical resource recommendations in place for pods
// matching selector and evicts infeasible pods when EvictOnFailure is enabled.
func (c *Controller) actuateVertical(policy *xasv1.ScalingPolicy, selector string, rec *pb.Recommendation) {
	if selector == "" {
		return
	}
	hasVerticalRec := len(rec.GetLabelledContainerResources()) > 0 || len(rec.GetPodContainerResources()) > 0 || len(rec.GetWorkloadResources()) > 0
	evictOnFailure := policy.Spec.Vertical != nil &&
		policy.Spec.Vertical.ActuationPolicy != nil &&
		policy.Spec.Vertical.ActuationPolicy.InPlaceFallback == "EvictOnFailure"
	if !hasVerticalRec && !evictOnFailure {
		return
	}

	pods, err := c.kubeclientset.CoreV1().Pods(policy.Namespace).List(context.TODO(), metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		slog.Error("Failed to list pods for actuation", "policy", policy.Name, "error", err)
		return
	}

	for i := range pods.Items {
		pod := &pods.Items[i]
		if evictOnFailure && string(pod.Status.Resize) == string(corev1.PodResizeStatusInfeasible) {
			slog.Info("Evicting pod due to infeasible resize", "pod", pod.Name)
			if err := c.kubeclientset.CoreV1().Pods(policy.Namespace).Delete(context.TODO(), pod.Name, metav1.DeleteOptions{}); err != nil {
				slog.Error("Failed to evict pod after infeasible resize", "pod", pod.Name, "error", err)
			}
			continue
		}
		if !hasVerticalRec {
			continue
		}
		for _, res := range selectResourcesForPod(pod, rec, c.nodeLister) {
			c.patchPodResize(policy.Namespace, pod, res.GetContainerName(), res.GetRequests(), res.GetLimits())
		}
	}
}

// patchPodResize patches a pod's /resize subresource. An empty containerName
// targets the pod-level resources (pod.spec.resources).
func (c *Controller) patchPodResize(namespace string, pod *corev1.Pod, containerName string, requests, limits map[string]string) {
	patchBytes, skipReason, err := buildResizePatch(pod, containerName, requests, limits)
	if err != nil {
		slog.Error("Failed to build pod resize patch", "pod", pod.Name, "container", containerName, "error", err)
		return
	}
	if skipReason != "" {
		slog.Warn("Skipping pod resize", "pod", pod.Name, "container", containerName, "reason", skipReason)
		return
	}
	if patchBytes == nil {
		return
	}
	_, err = c.kubeclientset.CoreV1().Pods(namespace).Patch(context.TODO(), pod.Name, types.StrategicMergePatchType, patchBytes, metav1.PatchOptions{}, "resize")
	if err != nil {
		slog.Error("Failed to patch pod resize", "pod", pod.Name, "container", containerName, "error", err)
		return
	}
	slog.Info("Patched pod resize successfully", "pod", pod.Name, "container", containerName, "patch", string(patchBytes))
}
