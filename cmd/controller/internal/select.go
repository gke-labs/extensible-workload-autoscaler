package internal

import (
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	corelisters "k8s.io/client-go/listers/core/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// selectResourcesForPod picks the container resource recommendations applying to
// pod in precedence order: label-keyed, then deprecated pod-specific, then
// workload-wide fallback, merging multiple matches by maximum per container and
// resource.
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
		return maxPerContainer(matched)
	}

	for _, pr := range rec.GetPodContainerResources() {
		if pr != nil && pr.HasContainerResources() && pod.Name != "" && pr.GetPodName() == pod.Name {
			matched = append(matched, pr.GetContainerResources())
		}
	}
	if len(matched) > 0 {
		return maxPerContainer(matched)
	}

	for _, wr := range rec.GetWorkloadResources() {
		if wr != nil {
			matched = append(matched, wr)
		}
	}
	return maxPerContainer(matched)
}

func maxPerContainer(resources []*pb.ContainerResource) []*pb.ContainerResource {
	type containerMaps struct {
		requests map[string]string
		limits   map[string]string
	}
	byName := make(map[string]*containerMaps)
	for _, r := range resources {
		if r == nil {
			continue
		}
		name := r.GetContainerName()
		cm, ok := byName[name]
		if !ok {
			cm = &containerMaps{
				requests: make(map[string]string),
				limits:   make(map[string]string),
			}
			byName[name] = cm
		}
		mergeMaxQuantities(cm.requests, r.GetRequests())
		mergeMaxQuantities(cm.limits, r.GetLimits())
	}
	if len(byName) == 0 {
		return nil
	}
	out := make([]*pb.ContainerResource, 0, len(byName))
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		cm := byName[name]
		out = append(out, pb.ContainerResource_builder{
			ContainerName: new(name),
			Requests:      nonEmptyMap(cm.requests),
			Limits:        nonEmptyMap(cm.limits),
		}.Build())
	}
	return out
}

func nonEmptyMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return m
}

func mergeMaxQuantities(dst, src map[string]string) {
	for resName, srcVal := range src {
		if srcVal == "" {
			continue
		}
		srcQ, err := resource.ParseQuantity(srcVal)
		if err != nil {
			continue
		}
		dstVal, ok := dst[resName]
		if !ok || dstVal == "" {
			dst[resName] = srcVal
			continue
		}
		if dstQ, err := resource.ParseQuantity(dstVal); err != nil || dstQ.Cmp(srcQ) < 0 {
			dst[resName] = srcVal
		}
	}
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

// targetNodeName returns the node name from pod.Spec.NodeName, or from a
// single-term, single-node metadata.name nodeAffinity (as set by DaemonSet).
func targetNodeName(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	if pod.Spec.NodeName != "" {
		return pod.Spec.NodeName
	}
	if pod.Spec.Affinity == nil ||
		pod.Spec.Affinity.NodeAffinity == nil ||
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return ""
	}
	terms := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) != 1 {
		return ""
	}
	var target string
	for _, req := range terms[0].MatchFields {
		if req.Key != "metadata.name" {
			continue
		}
		if req.Operator != corev1.NodeSelectorOpIn || len(req.Values) != 1 || req.Values[0] == "" {
			return ""
		}
		if target != "" && target != req.Values[0] {
			return ""
		}
		target = req.Values[0]
	}
	return target
}
