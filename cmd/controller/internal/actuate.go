package internal

import (
	"context"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
)

// actuateVertical applies vertical resource recommendations in place for pods
// matching selector and evicts infeasible pods when EvictOnFailure is enabled.
func (c *Controller) actuateVertical(ctx context.Context, policy *xasv1.ScalingPolicy, selector string, rec *pb.Recommendation) {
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

	pods, err := c.kubeclientset.CoreV1().Pods(policy.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		if ctx.Err() == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
				ErrorContext(ctx, "Failed to list pods for actuation", log.ErrAttr(err))
		}
		return
	}

	for i := range pods.Items {
		pod := &pods.Items[i]
		podAttr := log.PodAttr(log.KObj(pod))
		if evictOnFailure && isInPlaceResizeFailed(pod) {
			if err := c.kubeclientset.CoreV1().Pods(policy.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
				if ctx.Err() == nil {
					log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.PodKey)).
						ErrorContext(ctx, "Failed to evict pod after failed or pending in-place resize", podAttr, log.ErrAttr(err))
				}
			} else {
				slog.InfoContext(ctx, "Evicted pod due to failed or pending in-place resize", podAttr)
			}
			continue
		}
		if !hasVerticalRec {
			continue
		}
		for _, res := range selectResourcesForPod(pod, rec, c.nodeLister) {
			if !c.patchPodResize(ctx, policy.Namespace, pod, res.GetContainerName(), res.GetRequests(), res.GetLimits()) && evictOnFailure {
				if err := c.kubeclientset.CoreV1().Pods(policy.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
					if ctx.Err() == nil {
						log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.PodKey)).
							ErrorContext(ctx, "Failed to evict pod after resize failure", podAttr, log.ErrAttr(err))
					}
				} else {
					slog.InfoContext(ctx, "Evicted pod due to resize failure", podAttr)
				}
				break
			}
		}
	}
}

// patchPodResize attempts an in-place resize via pods/resize (an empty
// containerName targets pod-level resources in pod.spec.resources) and reports
// whether actuation can proceed without eviction fallback.
func (c *Controller) patchPodResize(ctx context.Context, namespace string, pod *corev1.Pod, containerName string, requests, limits map[string]string) bool {
	podAttr := log.PodAttr(log.KObj(pod))
	var containerAttr slog.Attr
	if containerName != "" {
		containerAttr = log.ContainerAttr(containerName)
	}
	patchBytes, skipReason, err := buildResizePatch(pod, containerName, requests, limits)
	if err != nil {
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.PodKey, log.ContainerKey)).
			ErrorContext(ctx, "Failed to build pod resize patch", podAttr, containerAttr, log.ErrAttr(err))
		return false
	}
	if skipReason != "" {
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.PodKey, log.ContainerKey)).
			WarnContext(ctx, "Skipping pod resize", podAttr, containerAttr, "reason", skipReason)
		return containerName != "" && !podHasContainer(pod, containerName)
	}
	if patchBytes == nil {
		return true
	}
	_, err = c.kubeclientset.CoreV1().Pods(namespace).Patch(ctx, pod.Name, types.StrategicMergePatchType, patchBytes, metav1.PatchOptions{}, "resize")
	if err != nil {
		if ctx.Err() == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey, log.PodKey, log.ContainerKey)).
				ErrorContext(ctx, "Failed to patch pod resize", podAttr, containerAttr, log.ErrAttr(err))
		}
		return !(apierrors.IsInvalid(err) || apierrors.IsBadRequest(err))
	}
	slog.InfoContext(ctx, "Patched pod resize", podAttr, containerAttr, "patch", string(patchBytes))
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
