package internal

import (
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// buildResizePatch returns the strategic merge patch to send to the pod's
// "resize" subresource to apply the given resources.
//
// A non-empty containerName targets that container's resources. An empty
// containerName targets the pod-level resources (pod.spec.resources), as
// documented in ContainerResource.container_name.
//
// It returns a nil patch when the pod already has the requested values, and a
// non-empty skipReason when the pod cannot be resized in place.
func buildResizePatch(pod *corev1.Pod, containerName string, requests, limits map[string]string) (patch []byte, skipReason string, err error) {
	reqs := parseResourceList(requests)
	lims := parseResourceList(limits)
	if len(reqs) == 0 && len(lims) == 0 {
		return nil, "", nil
	}

	// In-place resize cannot change the QoS class of a pod, and a BestEffort pod
	// becomes Burstable or Guaranteed as soon as any request or limit is set.
	if pod.Status.QOSClass == corev1.PodQOSBestEffort {
		return nil, "pod is BestEffort: in-place resize cannot add resources without changing its QoS class", nil
	}

	if containerName == "" {
		return buildPodLevelResizePatch(pod, reqs, lims)
	}
	return buildContainerResizePatch(pod, containerName, reqs, lims)
}

// buildContainerResizePatch adjusts the recommended container resources so that
// the resize is accepted by the API server, then builds the patch:
//   - container limits >= container requests, raising an existing limit that
//     the new request would exceed;
//   - when the pod has pod-level resources, the container fits under them:
//     aggregate container requests <= pod requests, and container limits <=
//     pod limits;
//   - the QoS class is preserved: in a Guaranteed pod without pod-level
//     resources the container keeps limits == requests, and a Burstable pod is
//     not turned into a Guaranteed one.
func buildContainerResizePatch(pod *corev1.Pod, containerName string, reqs, lims corev1.ResourceList) ([]byte, string, error) {
	var target *corev1.Container
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == containerName {
			target = &pod.Spec.Containers[i]
			break
		}
	}
	if target == nil {
		return nil, fmt.Sprintf("container %q not found", containerName), nil
	}
	current := target.Resources
	podLevel := pod.Spec.Resources

	// With pod-level resources, QoS is derived from them, so container
	// resources only need to fit under them. Clamp to pod-level bounds BEFORE
	// raising existing limits so a request clamped below current.Limits does
	// not needlessly inflate limits.
	if podLevel != nil {
		others := aggregateRequestsExcept(pod, containerName)
		for name, q := range reqs {
			if podBudget, ok := podRequestBudget(podLevel, name); ok {
				room := podBudget.DeepCopy()
				room.Sub(others[name])
				if room.Sign() <= 0 {
					delete(reqs, name)
					if _, hasCurReq := current.Requests[name]; !hasCurReq {
						delete(lims, name)
					}
					continue
				}
				if q.Cmp(room) > 0 {
					reqs[name] = room
				}
			}
			if podLim, ok := podLevel.Limits[name]; ok {
				if req := reqs[name]; req.Cmp(podLim) > 0 {
					reqs[name] = podLim.DeepCopy()
				}
			}
		}
		for name, q := range lims {
			if podLim, ok := podLevel.Limits[name]; ok && q.Cmp(podLim) > 0 {
				lims[name] = podLim.DeepCopy()
			}
			// A limit without a container request defaults the container's
			// request to that limit, so it must also fit within pod budget.
			_, hasReq := reqs[name]
			_, hasCurReq := current.Requests[name]
			if !hasReq && !hasCurReq {
				if podBudget, ok := podRequestBudget(podLevel, name); ok {
					room := podBudget.DeepCopy()
					room.Sub(others[name])
					if room.Sign() <= 0 {
						delete(lims, name)
						continue
					}
					if lim := lims[name]; lim.Cmp(room) > 0 {
						lims[name] = room
					}
				}
			}
		}
		// Capping a limit may have brought it below its request.
		for name, lim := range lims {
			if req, ok := reqs[name]; ok && req.Cmp(lim) > 0 {
				reqs[name] = lim.DeepCopy()
			}
		}
		if len(reqs) == 0 && len(lims) == 0 {
			return nil, "", nil
		}
	}

	if pod.Status.QOSClass == corev1.PodQOSGuaranteed && podLevel == nil {
		lims = corev1.ResourceList{}
		for name, q := range reqs {
			lims[name] = q.DeepCopy()
		}
	} else {
		for name, q := range lims {
			req, ok := reqs[name]
			if !ok {
				req = current.Requests[name]
			}
			lims[name] = maxQuantity(q, req)
		}
		// A request raised above an existing limit must raise the limit too.
		for name, q := range reqs {
			if _, ok := lims[name]; ok {
				continue
			}
			if cur, ok := current.Limits[name]; ok && cur.Cmp(q) < 0 {
				lims[name] = q.DeepCopy()
			}
		}
	}

	if podLevel == nil && pod.Status.QOSClass != corev1.PodQOSGuaranteed &&
		containersGuaranteed(pod, containerName, merge(current.Requests, reqs), merge(current.Limits, lims)) {
		// Drop recommended limits that would make the pod Guaranteed, unless
		// keeping the pod's existing limit would leave requests > limits.
		for name, lim := range lims {
			req, ok := reqs[name]
			if !ok {
				req = current.Requests[name]
			}
			if req.Cmp(lim) != 0 {
				continue
			}
			if curLim, hasCurLim := current.Limits[name]; hasCurLim && curLim.Cmp(req) < 0 {
				continue
			}
			delete(lims, name)
		}
		if containersGuaranteed(pod, containerName, merge(current.Requests, reqs), merge(current.Limits, lims)) {
			return nil, "resize would change the pod QoS class from Burstable to Guaranteed", nil
		}
	}

	if !differs(current.Requests, reqs) && !differs(current.Limits, lims) {
		return nil, "", nil
	}

	resources := resourcesPatch(reqs, lims)
	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"containers": []map[string]any{
				{"name": containerName, "resources": resources},
			},
		},
	})
	return patch, "", err
}

// podRequestBudget returns the effective pod-level request ceiling for
// resource name: podLevel.Requests[name] when set, otherwise
// podLevel.Limits[name] (which Kubernetes enforces against aggregate container
// requests when pod-level requests are omitted).
func podRequestBudget(podLevel *corev1.ResourceRequirements, name corev1.ResourceName) (resource.Quantity, bool) {
	if podLevel == nil {
		return resource.Quantity{}, false
	}
	if q, ok := podLevel.Requests[name]; ok {
		return q, true
	}
	if q, ok := podLevel.Limits[name]; ok {
		return q, true
	}
	return resource.Quantity{}, false
}

// effectivePodRequests returns rr's effective resource requests, defaulting
// unset requests from explicit limits to match Kubernetes Pod defaulting.
func effectivePodRequests(rr corev1.ResourceRequirements) corev1.ResourceList {
	out := corev1.ResourceList{}
	for name, q := range rr.Limits {
		out[name] = q.DeepCopy()
	}
	for name, q := range rr.Requests {
		out[name] = q.DeepCopy()
	}
	return out
}

// isPodGuaranteed reports whether pod's spec yields the Guaranteed QoS class
// (evaluating spec.resources when populated, or every container and init
// container otherwise).
func isPodGuaranteed(pod *corev1.Pod) bool {
	if pod.Spec.Resources != nil && (len(pod.Spec.Resources.Requests) > 0 || len(pod.Spec.Resources.Limits) > 0) {
		return isGuaranteed(effectivePodRequests(*pod.Spec.Resources), pod.Spec.Resources.Limits)
	}
	return len(pod.Spec.Containers) > 0 && containersGuaranteed(pod, "", nil, nil)
}

// effectiveContainerRequests returns c's effective resource requests,
// defaulting unset requests from explicit limits to match Kubernetes Pod
// defaulting and validation.
func effectiveContainerRequests(c corev1.Container) corev1.ResourceList {
	return effectivePodRequests(c.Resources)
}

func addResourceList(dst, src corev1.ResourceList) {
	for name, q := range src {
		sum := dst[name]
		sum.Add(q)
		dst[name] = sum
	}
}

func mergeMaxResourceList(dst, src corev1.ResourceList) {
	for name, q := range src {
		if cur, ok := dst[name]; !ok || q.Cmp(cur) > 0 {
			dst[name] = q.DeepCopy()
		}
	}
}

// aggregateRequestsExcept returns the aggregate effective requests of the
// pod's containers (including restartable init containers), leaving out the
// named container.
func aggregateRequestsExcept(pod *corev1.Pod, containerName string) corev1.ResourceList {
	agg := corev1.ResourceList{}
	for _, c := range pod.Spec.Containers {
		if c.Name == containerName {
			continue
		}
		addResourceList(agg, effectiveContainerRequests(c))
	}
	for _, c := range pod.Spec.InitContainers {
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			addResourceList(agg, effectiveContainerRequests(c))
		}
	}
	return agg
}

// containersGuaranteed reports whether, with the named container given the
// requests and limits, every container (including init containers) of the pod
// would have CPU and memory requests == limits, i.e. the pod would be
// Guaranteed.
func containersGuaranteed(pod *corev1.Pod, containerName string, reqs, lims corev1.ResourceList) bool {
	for _, c := range pod.Spec.InitContainers {
		if !isGuaranteed(effectiveContainerRequests(c), c.Resources.Limits) {
			return false
		}
	}
	for _, c := range pod.Spec.Containers {
		r, l := effectiveContainerRequests(c), c.Resources.Limits
		if c.Name == containerName {
			r, l = reqs, lims
		}
		if !isGuaranteed(r, l) {
			return false
		}
	}
	return true
}

// buildPodLevelResizePatch adjusts the recommended pod-level resources so that
// the resize is accepted by the API server, then builds the patch:
//   - pod requests >= aggregate container requests;
//   - pod limits >= pod requests, and >= every container's limit;
//   - the QoS class is preserved: Guaranteed pods keep limits == requests, and
//     Burstable pods are not turned into Guaranteed ones.
func buildPodLevelResizePatch(pod *corev1.Pod, reqs, lims corev1.ResourceList) ([]byte, string, error) {
	var current corev1.ResourceRequirements
	if pod.Spec.Resources != nil {
		current = *pod.Spec.Resources
	}

	aggReqs, maxLims := containerResourceBounds(pod)
	for name, q := range reqs {
		floor := aggReqs[name]
		if pod.Status.QOSClass == corev1.PodQOSGuaranteed {
			// Guaranteed pod-level resize forces limits == requests, so
			// requests must also be >= every container's explicit limit.
			floor = maxQuantity(floor, maxLims[name])
		}
		if floor.Sign() > 0 && q.Cmp(floor) < 0 {
			reqs[name] = floor.DeepCopy()
		}
	}

	if pod.Status.QOSClass == corev1.PodQOSGuaranteed {
		if len(reqs) > 0 {
			// When spec.resources is absent or missing cpu/memory on a
			// Guaranteed pod, Kubernetes derives QoS from spec.resources once
			// set. Seed any missing Guaranteed resource from container bounds so
			// spec.resources carries requests == limits for both cpu and memory
			// and preserves Guaranteed QoS in-place.
			for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
				if _, ok := reqs[name]; ok {
					continue
				}
				if _, ok := current.Requests[name]; ok {
					continue
				}
				if _, ok := current.Limits[name]; ok {
					continue
				}
				floor := maxQuantity(aggReqs[name], maxLims[name])
				if floor.Sign() > 0 {
					reqs[name] = floor
				}
			}
		}
		lims = corev1.ResourceList{}
		for name, q := range reqs {
			lims[name] = q.DeepCopy()
		}
		if len(reqs) > 0 && !isGuaranteed(merge(effectivePodRequests(current), reqs), merge(current.Limits, lims)) {
			return nil, "resize would change the pod QoS class from Guaranteed to Burstable", nil
		}
	} else {
		for name, q := range lims {
			req, ok := reqs[name]
			if !ok {
				req = current.Requests[name]
			}
			lims[name] = maxQuantity(q, req, aggReqs[name], maxLims[name])
		}
		// A request raised above an existing limit must raise the limit too.
		for name, q := range reqs {
			if _, ok := lims[name]; ok {
				continue
			}
			if cur, ok := current.Limits[name]; ok && cur.Cmp(q) < 0 {
				lims[name] = q.DeepCopy()
			}
		}
		if isGuaranteed(merge(current.Requests, reqs), merge(current.Limits, lims)) {
			// Drop recommended limits that would make the pod Guaranteed,
			// unless keeping the pod's existing limit would leave
			// requests > limits or violate container bounds.
			for name, lim := range lims {
				req, ok := reqs[name]
				if !ok {
					req = current.Requests[name]
				}
				if req.Cmp(lim) != 0 {
					continue
				}
				minValidLim := maxQuantity(req, aggReqs[name], maxLims[name])
				if curLim, hasCurLim := current.Limits[name]; hasCurLim && curLim.Cmp(minValidLim) < 0 {
					continue
				}
				delete(lims, name)
			}
			if isGuaranteed(merge(current.Requests, reqs), merge(current.Limits, lims)) {
				return nil, "resize would change the pod QoS class from Burstable to Guaranteed", nil
			}
		}
	}

	if !differs(current.Requests, reqs) && !differs(current.Limits, lims) {
		return nil, "", nil
	}

	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{"resources": resourcesPatch(reqs, lims)},
	})
	return patch, "", err
}

// containerResourceBounds returns:
//   - aggReqs: the effective aggregate container requests under Kubernetes'
//     PodRequests formula:
//     max(sum(regular containers) + sum(restartable init containers),
//     max_i(regular init_i + sum(preceding restartable init containers)))
//     defaulting unset container requests from explicit limits;
//   - maxLims: the largest explicit limit set on any regular container or
//     restartable init container.
func containerResourceBounds(pod *corev1.Pod) (aggReqs, maxLims corev1.ResourceList) {
	aggReqs, maxLims = corev1.ResourceList{}, corev1.ResourceList{}
	restartableSum := corev1.ResourceList{}
	maxInit := corev1.ResourceList{}

	for _, c := range pod.Spec.InitContainers {
		effReq := effectiveContainerRequests(c)
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			addResourceList(restartableSum, effReq)
			mergeMaxResourceList(maxInit, restartableSum)
			mergeMaxResourceList(maxLims, c.Resources.Limits)
		} else {
			initPeak := restartableSum.DeepCopy()
			addResourceList(initPeak, effReq)
			mergeMaxResourceList(maxInit, initPeak)
		}
	}

	appSum := restartableSum.DeepCopy()
	for _, c := range pod.Spec.Containers {
		addResourceList(appSum, effectiveContainerRequests(c))
		mergeMaxResourceList(maxLims, c.Resources.Limits)
	}

	mergeMaxResourceList(aggReqs, appSum)
	mergeMaxResourceList(aggReqs, maxInit)
	return aggReqs, maxLims
}

// isGuaranteed reports whether pod-level resources give the Guaranteed QoS
// class: both CPU and memory set, with requests == limits.
func isGuaranteed(reqs, lims corev1.ResourceList) bool {
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		req, okReq := reqs[name]
		lim, okLim := lims[name]
		if !okReq || !okLim || req.Cmp(lim) != 0 {
			return false
		}
	}
	return true
}

func parseResourceList(values map[string]string) corev1.ResourceList {
	list := corev1.ResourceList{}
	for name, v := range values {
		q, err := resource.ParseQuantity(v)
		if err != nil {
			continue
		}
		list[corev1.ResourceName(name)] = q
	}
	return list
}

// differs reports whether any value in want is missing from, or different in,
// current.
func differs(current, want corev1.ResourceList) bool {
	for name, q := range want {
		if cur, ok := current[name]; !ok || cur.Cmp(q) != 0 {
			return true
		}
	}
	return false
}

// merge returns base overridden by overlay.
func merge(base, overlay corev1.ResourceList) corev1.ResourceList {
	out := corev1.ResourceList{}
	for name, q := range base {
		out[name] = q
	}
	for name, q := range overlay {
		out[name] = q
	}
	return out
}

func maxQuantity(qs ...resource.Quantity) resource.Quantity {
	var out resource.Quantity
	for _, q := range qs {
		if q.Cmp(out) > 0 {
			out = q
		}
	}
	return out.DeepCopy()
}

func resourcesPatch(reqs, lims corev1.ResourceList) map[string]any {
	out := map[string]any{}
	if len(reqs) > 0 {
		out["requests"] = toStringMap(reqs)
	}
	if len(lims) > 0 {
		out["limits"] = toStringMap(lims)
	}
	return out
}

func toStringMap(list corev1.ResourceList) map[string]string {
	out := make(map[string]string, len(list))
	for name, q := range list {
		out[string(name)] = q.String()
	}
	return out
}
