package internal

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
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
		log.OnceEvery(10*time.Minute).Error("Failed to encode admission response", log.ErrAttr(err))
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
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.PodKey)).
			Error("Failed to marshal admission JSONPatch", log.ClusterAttr(c.clusterName), log.PodAttr(log.KObj(&pod)), log.ErrAttr(err))
		return resp
	}
	pt := admissionv1.PatchTypeJSONPatch
	resp.Patch = patchBytes
	resp.PatchType = &pt
	return resp
}

func buildAdmissionPatch(pod *corev1.Pod, selected []*pb.ContainerResource) []jsonPatchOp {
	var ops []jsonPatchOp
	for _, res := range selected {
		if res == nil {
			continue
		}
		if res.GetContainerName() == "" {
			var cur corev1.ResourceRequirements
			if pod.Spec.Resources != nil {
				cur = *pod.Spec.Resources
			}
			merged, changed := mergeAdmissionResources(cur, res.GetRequests(), res.GetLimits())
			if changed {
				ops = append(ops, jsonPatchOp{Op: "add", Path: "/spec/resources", Value: merged})
			}
			continue
		}
		idx := containerIndex(pod, res.GetContainerName())
		if idx < 0 {
			continue
		}
		merged, changed := mergeAdmissionResources(pod.Spec.Containers[idx].Resources, res.GetRequests(), res.GetLimits())
		if changed {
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

func mergeAdmissionResources(current corev1.ResourceRequirements, recReqs, recLims map[string]string) (corev1.ResourceRequirements, bool) {
	reqs := parseResourceList(recReqs)
	lims := parseResourceList(recLims)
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
