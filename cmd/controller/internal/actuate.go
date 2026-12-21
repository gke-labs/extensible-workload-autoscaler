package internal

import (
	"context"
	"log/slog"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if evictOnFailure && isInPlaceResizeFailed(pod) {
			slog.Info("Evicting pod due to failed or pending in-place resize", "pod", pod.Name)
			if err := c.kubeclientset.CoreV1().Pods(policy.Namespace).Delete(context.TODO(), pod.Name, metav1.DeleteOptions{}); err != nil {
				slog.Error("Failed to evict pod after failed or pending in-place resize", "pod", pod.Name, "error", err)
			}
			continue
		}
		if !hasVerticalRec {
			continue
		}
		for _, res := range selectResourcesForPod(pod, rec, c.nodeLister) {
			if !c.patchPodResize(policy.Namespace, pod, res.GetContainerName(), res.GetRequests(), res.GetLimits()) && evictOnFailure {
				slog.Info("Evicting pod due to resize failure", "pod", pod.Name)
				if err := c.kubeclientset.CoreV1().Pods(policy.Namespace).Delete(context.TODO(), pod.Name, metav1.DeleteOptions{}); err != nil {
					slog.Error("Failed to evict pod after resize failure", "pod", pod.Name, "error", err)
				}
				break
			}
		}
	}
}

// patchPodResize attempts an in-place resize via pods/resize (an empty
// containerName targets pod-level resources in pod.spec.resources) and reports
// whether actuation can proceed without eviction fallback.
func (c *Controller) patchPodResize(namespace string, pod *corev1.Pod, containerName string, requests, limits map[string]string) bool {
	patchBytes, skipReason, err := buildResizePatch(pod, containerName, requests, limits)
	if err != nil {
		slog.Error("Failed to build pod resize patch", "pod", pod.Name, "container", containerName, "error", err)
		return false
	}
	if skipReason != "" {
		slog.Warn("Skipping pod resize", "pod", pod.Name, "container", containerName, "reason", skipReason)
		return containerName != "" && !podHasContainer(pod, containerName)
	}
	if patchBytes == nil {
		return true
	}
	updated, err := c.kubeclientset.CoreV1().Pods(namespace).Patch(context.TODO(), pod.Name, types.StrategicMergePatchType, patchBytes, metav1.PatchOptions{}, "resize")
	if err != nil {
		slog.Error("Failed to patch pod resize", "pod", pod.Name, "container", containerName, "error", err)
		return !(apierrors.IsInvalid(err) || apierrors.IsBadRequest(err))
	}
	if updated != nil && len(updated.Spec.Containers) > 0 {
		*pod = *updated
	}
	slog.Info("Patched pod resize successfully", "pod", pod.Name, "container", containerName, "patch", string(patchBytes))
	return true
}

func podHasContainer(pod *corev1.Pod, containerName string) bool {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == containerName {
			return true
		}
	}
	return false
}

func isInPlaceResizeFailed(pod *corev1.Pod) bool {
	if string(pod.Status.Resize) == string(corev1.PodResizeStatusInfeasible) {
		return true
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodResizePending && c.Status == corev1.ConditionTrue &&
			(c.Reason == corev1.PodReasonInfeasible || c.Reason == corev1.PodReasonDeferred) {
			return true
		}
	}
	return false
}
