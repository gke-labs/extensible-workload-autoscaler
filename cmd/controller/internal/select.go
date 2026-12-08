package internal

import (
	corev1 "k8s.io/api/core/v1"
	corelisters "k8s.io/client-go/listers/core/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// selectResourcesForPod picks the container resource recommendations applying to
// pod in precedence order: label-keyed, then deprecated pod-specific, then
// workload-wide fallback.
func selectResourcesForPod(pod *corev1.Pod, rec *pb.Recommendation, nodeLister corelisters.NodeLister) []*pb.ContainerResource {
	if pod == nil || rec == nil {
		return nil
	}

	var matched []*pb.ContainerResource
	for _, lcr := range rec.GetLabelledContainerResources() {
		if lcr == nil || !lcr.HasContainerResources() || !lcr.HasLabel() {
			continue
		}
		if matchPodLabel(pod, lcr.GetLabel().GetKey(), lcr.GetLabel().GetValue(), nodeLister) {
			matched = append(matched, lcr.GetContainerResources())
		}
	}
	if len(matched) > 0 {
		return matched
	}

	for _, pr := range rec.GetPodContainerResources() {
		if pr != nil && pr.HasContainerResources() && pod.Name != "" && pr.GetPodName() == pod.Name {
			matched = append(matched, pr.GetContainerResources())
		}
	}
	if len(matched) > 0 {
		return matched
	}

	for _, wr := range rec.GetWorkloadResources() {
		if wr != nil {
			matched = append(matched, wr)
		}
	}
	return matched
}

func matchPodLabel(pod *corev1.Pod, key, val string, nodeLister corelisters.NodeLister) bool {
	switch key {
	case label.Pod:
		return pod.Name != "" && val == pod.Name
	case label.Hostname:
		node := targetNodeName(pod)
		return node != "" && val == node
	default:
		if v, ok := pod.Labels[key]; ok && v == val {
			return true
		}
		nodeName := targetNodeName(pod)
		if nodeName == "" || nodeLister == nil {
			return false
		}
		node, err := nodeLister.Get(nodeName)
		if err != nil || node == nil {
			return false
		}
		v, ok := node.Labels[key]
		return ok && v == val
	}
}

func targetNodeName(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	return pod.Spec.NodeName
}
