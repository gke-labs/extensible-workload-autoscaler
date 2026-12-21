package internal

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net/http"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

type jsonPatchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

// WebhookHandler returns an HTTP handler serving the mutating admission webhook
// for newly created Pods.
func (c *Controller) WebhookHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/", c.handleAdmitPod)
	return mux
}

func (c *Controller) handleAdmitPod(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var review admissionv1.AdmissionReview
	if err := json.NewDecoder(r.Body).Decode(&review); err != nil {
		http.Error(w, fmt.Sprintf("invalid admission review: %v", err), http.StatusBadRequest)
		return
	}
	if review.Request == nil {
		http.Error(w, "missing admission request", http.StatusBadRequest)
		return
	}

	out := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{
			APIVersion: admissionv1.SchemeGroupVersion.String(),
			Kind:       "AdmissionReview",
		},
		Response: c.admitPod(review.Request),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(out); err != nil {
		slog.Error("Failed to encode admission response", "error", err)
	}
}

func (c *Controller) admitPod(req *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	resp := &admissionv1.AdmissionResponse{
		UID:     req.UID,
		Allowed: true,
	}
	if req.Operation != admissionv1.Create || req.Kind.Kind != "Pod" || req.Kind.Group != "" || req.SubResource != "" {
		return resp
	}

	var pod corev1.Pod
	if err := json.Unmarshal(req.Object.Raw, &pod); err != nil {
		return &admissionv1.AdmissionResponse{
			UID:     req.UID,
			Allowed: false,
			Result:  &metav1.Status{Message: fmt.Sprintf("decoding pod: %v", err)},
		}
	}
	if pod.Namespace == "" {
		pod.Namespace = req.Namespace
	}
	if pod.Name == "" {
		pod.Name = req.Name
	}

	rec := c.state.recommendationForPod(&pod)
	if rec == nil {
		return resp
	}
	selected := selectResourcesForPod(&pod, rec, c.nodeLister)
	if len(selected) == 0 {
		return resp
	}
	ops := buildAdmissionPatch(&pod, selected)
	if len(ops) == 0 {
		return resp
	}
	patchBytes, err := json.Marshal(ops)
	if err != nil {
		slog.Error("Failed to marshal admission JSONPatch", "pod", pod.Name, "error", err)
		return resp
	}
	pt := admissionv1.PatchTypeJSONPatch
	resp.Patch = patchBytes
	resp.PatchType = &pt
	return resp
}

func buildAdmissionPatch(pod *corev1.Pod, selected []*pb.ContainerResource) []jsonPatchOp {
	// Mutate a working copy sequentially so multi-container patches track
	// cumulative headroom under pod.spec.resources and pod-level patches see
	// the exact container bounds.
	mutated := pod.DeepCopy()
	var ops []jsonPatchOp
	for _, res := range selected {
		if res == nil {
			continue
		}
		if res.GetContainerName() == "" {
			merged, changed := mergeAdmissionPodResources(mutated, res.GetRequests(), res.GetLimits())
			if changed {
				mutated.Spec.Resources = merged.DeepCopy()
				ops = append(ops, jsonPatchOp{Op: "add", Path: "/spec/resources", Value: merged})
			}
			continue
		}
		idx := containerIndex(mutated, res.GetContainerName())
		if idx < 0 {
			continue
		}
		merged, changed := mergeAdmissionContainerResources(mutated, idx, res.GetRequests(), res.GetLimits())
		if changed {
			mutated.Spec.Containers[idx].Resources = *merged.DeepCopy()
			ops = append(ops, jsonPatchOp{
				Op:    "add",
				Path:  fmt.Sprintf("/spec/containers/%d/resources", idx),
				Value: merged,
			})
		}
	}
	return ops
}

func containerIndex(pod *corev1.Pod, name string) int {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return i
		}
	}
	return -1
}

// hasUnequalLimits reports whether any explicitly recommended limit differs
// from its recommended request (e.g. a configured limitRatio != 1).
func hasUnequalLimits(reqs, lims corev1.ResourceList) bool {
	for name, lim := range lims {
		req, ok := reqs[name]
		if !ok || req.Cmp(lim) != 0 {
			return true
		}
	}
	return false
}

// mergeAdmissionPodResources applies pod-level recommendations while enforcing
// Kubernetes pod-level resource bounds: pod requests >= aggregate container
// requests, and pod limits >= max(pod requests, aggregate container requests,
// max container limits). Guaranteed pods keep limits == requests for both cpu
// and memory unless the recommendation explicitly requests unequal limits.
func mergeAdmissionPodResources(pod *corev1.Pod, recReqs, recLims map[string]string) (corev1.ResourceRequirements, bool) {
	var current corev1.ResourceRequirements
	if pod.Spec.Resources != nil {
		current = *pod.Spec.Resources
	}
	reqs := parseResourceList(recReqs)
	lims := parseResourceList(recLims)
	if len(reqs) == 0 && len(lims) == 0 {
		return current, false
	}

	keepGuaranteed := isPodGuaranteed(pod) && !hasUnequalLimits(reqs, lims)

	aggReqs, maxLims := containerResourceBounds(pod)
	for name, q := range reqs {
		floor := aggReqs[name]
		if keepGuaranteed {
			floor = maxQuantity(floor, maxLims[name])
		}
		if floor.Sign() > 0 && q.Cmp(floor) < 0 {
			reqs[name] = floor.DeepCopy()
		}
	}
	if keepGuaranteed && len(reqs) > 0 {
		// Seed missing cpu/memory from container bounds when pod.Spec.Resources
		// does not yet specify them, and mirror limits == requests so admission
		// preserves Guaranteed QoS.
		effCurReqs := effectivePodRequests(current)
		for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
			if _, ok := reqs[name]; ok {
				continue
			}
			if curReq, ok := effCurReqs[name]; ok {
				if _, hasReq := current.Requests[name]; !hasReq {
					reqs[name] = curReq.DeepCopy()
				}
				continue
			}
			floor := maxQuantity(aggReqs[name], maxLims[name])
			if floor.Sign() > 0 {
				reqs[name] = floor
			}
		}
		lims = corev1.ResourceList{}
		for name, q := range reqs {
			lims[name] = q.DeepCopy()
		}
	} else {
		for name, q := range lims {
			lims[name] = maxQuantity(q, reqs[name], aggReqs[name], maxLims[name])
		}
	}

	updated, changed := mergeAdmissionResourceLists(current, reqs, lims)
	if !changed {
		return current, false
	}
	// Ensure any existing pod limits remain >= max(pod requests, aggregate
	// container requests, max container limits).
	for name, curLim := range updated.Limits {
		floor := maxQuantity(curLim, updated.Requests[name], aggReqs[name], maxLims[name])
		if floor.Cmp(curLim) > 0 {
			updated.Limits[name] = floor
		}
	}
	changed = !resourceListEqual(updated.Requests, current.Requests) || !resourceListEqual(updated.Limits, current.Limits)
	return updated, changed
}

// mergeAdmissionContainerResources applies container-level recommendations
// while clamping requests and limits to fit under pod.spec.resources when set.
func mergeAdmissionContainerResources(pod *corev1.Pod, idx int, recReqs, recLims map[string]string) (corev1.ResourceRequirements, bool) {
	current := pod.Spec.Containers[idx].Resources
	reqs := parseResourceList(recReqs)
	lims := parseResourceList(recLims)
	if len(reqs) == 0 && len(lims) == 0 {
		return current, false
	}

	if podLevel := pod.Spec.Resources; podLevel != nil {
		others := aggregateRequestsExcept(pod, pod.Spec.Containers[idx].Name)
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
	}

	if pod.Spec.Resources == nil && isPodGuaranteed(pod) && !hasUnequalLimits(reqs, lims) && len(reqs) > 0 {
		lims = corev1.ResourceList{}
		for name, q := range reqs {
			lims[name] = q.DeepCopy()
		}
	}

	return mergeAdmissionResourceLists(current, reqs, lims)
}

func mergeAdmissionResourceLists(current corev1.ResourceRequirements, reqs, lims corev1.ResourceList) (corev1.ResourceRequirements, bool) {
	if len(reqs) == 0 && len(lims) == 0 {
		return current, false
	}

	updated := *current.DeepCopy()
	if len(reqs) > 0 && updated.Requests == nil {
		updated.Requests = corev1.ResourceList{}
	}
	for name, q := range reqs {
		updated.Requests[name] = q.DeepCopy()
	}

	for name, q := range lims {
		if updated.Limits == nil {
			updated.Limits = corev1.ResourceList{}
		}
		updated.Limits[name] = maxQuantity(q, updated.Requests[name]).DeepCopy()
	}
	// Keep existing limits >= new requests so Kubernetes Pod validation accepts the mutated spec.
	for name, req := range reqs {
		if _, explicit := lims[name]; explicit {
			continue
		}
		if curLim, ok := updated.Limits[name]; ok && curLim.Cmp(req) < 0 {
			updated.Limits[name] = req.DeepCopy()
		}
	}

	changed := !resourceListEqual(updated.Requests, current.Requests) || !resourceListEqual(updated.Limits, current.Limits)
	return updated, changed
}

func resourceListEqual(a, b corev1.ResourceList) bool {
	return maps.EqualFunc(a, b, func(x, y resource.Quantity) bool {
		return x.Cmp(y) == 0
	})
}
