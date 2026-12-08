package perpodvertical

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	corelisters "k8s.io/client-go/listers/core/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// Resource levels supported by the recommender, set with the "resourceLevel"
// param.
const (
	// LevelContainer sizes one named container of each pod, based on that
	// container's own usage.
	LevelContainer = "Container"
	// LevelPod sizes the pod-level resources (pod.spec.resources) of each pod,
	// based on the summed usage of all the pod's containers.
	LevelPod = "Pod"
)

type PerPodVerticalRecommender struct {
	NodeLister corelisters.NodeLister
}

type config struct {
	metric        string
	target        float64
	safetyMargin  float64
	resourceLevel string
	container     string // only set for LevelContainer
	resourceType  string
	labelKey      string
	limitRatio    float64 // 0 means requests only
	minCpu        int64   // milliCPU
	maxCpu        int64   // milliCPU
	minMemory     int64   // bytes
	maxMemory     int64   // bytes
}

// Recommend sizes each pod individually based on its own usage, emitting
// label-keyed per-pod recommendations alongside a workload-wide fallback equal
// to the maximum per resource across pods.
//
// With resourceLevel "Container" (the default), the configured container is
// sized from that container's usage. With resourceLevel "Pod", the pod-level
// resources are sized from the sum of the usage of all the pod's containers,
// and the recommendation is emitted with an empty container name, which targets
// pod-level resources.
//
// In both modes, the metric must be defined with scope "PodContainer" so that
// the Server keeps the raw per-container breakdown in
// ControlMetrics.pod_container_metrics. The pod-level values in pod_metrics are
// not used: for resource metrics they are a request-weighted average of the
// pod's containers, which is neither a single container's usage nor the pod's
// total usage.
func (r *PerPodVerticalRecommender) Recommend(def *pb.RecommenderDefinition, state, _ *pb.ControlMetrics, _ int32, workload *pb.Workload, workloadRef *pb.WorkloadRef) *pb.Recommendation {
	cfg, err := parseConfig(def)
	if err != nil {
		return pb.Recommendation_builder{
			Message: new(err.Error()),
		}.Build()
	}

	if state == nil || len(state.GetPodContainerMetrics()) == 0 {
		if state != nil && hasPodLevelMetric(state, cfg.metric) {
			return pb.Recommendation_builder{
				Message: new(fmt.Sprintf("metric %q has no per-container data: define it with scope \"PodContainer\"", cfg.metric)),
			}.Build()
		}
		return pb.Recommendation_builder{
			Message: new("no pod container metrics available"),
		}.Build()
	}

	labelKey := cfg.labelKey
	if labelKey == "" {
		if workloadRef.GetKind() == "DaemonSet" {
			labelKey = label.Hostname
		} else {
			labelKey = label.Pod
		}
	}
	var podNode map[string]string
	if labelKey != label.Pod {
		podNode = podNodeNames(workload)
	}

	type resourcePair struct {
		requests map[string]string
		limits   map[string]string
	}
	byLabelVal := make(map[string]*resourcePair)
	fallbackReqs := make(map[string]string)
	fallbackLims := make(map[string]string)
	hasAny := false

	for _, podName := range slices.Sorted(maps.Keys(state.GetPodContainerMetrics())) {
		val, ok := podUsage(state.GetPodContainerMetrics()[podName], cfg)
		if !ok {
			continue
		}
		hasAny = true

		// DesiredRequest = CurrentMetricValue * (SafetyMargin / TargetValue)
		desiredVal := val * (cfg.safetyMargin / cfg.target)
		requests, limits := cfg.resources(desiredVal)

		mergeMaxResources(fallbackReqs, requests)
		mergeMaxResources(fallbackLims, limits)

		labelVal, ok := r.resolveLabelValue(labelKey, podName, podNode)
		if !ok {
			continue
		}
		pair, exists := byLabelVal[labelVal]
		if !exists {
			byLabelVal[labelVal] = &resourcePair{
				requests: requests,
				limits:   limits,
			}
		} else {
			mergeMaxResources(pair.requests, requests)
			mergeMaxResources(pair.limits, limits)
		}
	}

	if !hasAny {
		return pb.Recommendation_builder{
			Message: new("no pod container metrics available"),
		}.Build()
	}

	labelledRecs := make([]*pb.LabelledContainerResource, 0, len(byLabelVal))
	for _, labelVal := range slices.Sorted(maps.Keys(byLabelVal)) {
		pair := byLabelVal[labelVal]
		labelledRecs = append(labelledRecs, pb.LabelledContainerResource_builder{
			Label: pb.MetricLabel_builder{
				Key:   new(labelKey),
				Value: new(labelVal),
			}.Build(),
			ContainerResources: pb.ContainerResource_builder{
				// Empty for LevelPod: targets the pod-level resources.
				ContainerName: new(cfg.container),
				Requests:      pair.requests,
				Limits:        pair.limits,
			}.Build(),
		}.Build())
	}

	var msg *string
	if len(labelledRecs) == 0 && labelKey != label.Pod && labelKey != label.Hostname && r.NodeLister == nil {
		msg = new(fmt.Sprintf("node lister is nil: cannot resolve label %q", labelKey))
	}

	return pb.Recommendation_builder{
		Message: msg,
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new(cfg.container),
				Requests:      fallbackReqs,
				Limits:        fallbackLims,
			}.Build(),
		},
		LabelledContainerResources: labelledRecs,
	}.Build()
}

func podNodeNames(workload *pb.Workload) map[string]string {
	nodes := make(map[string]string, len(workload.GetPods()))
	for _, p := range workload.GetPods() {
		if p != nil && p.GetName() != "" && p.GetNodeName() != "" {
			nodes[p.GetName()] = p.GetNodeName()
		}
	}
	return nodes
}

func (r *PerPodVerticalRecommender) resolveLabelValue(labelKey, podName string, podNode map[string]string) (string, bool) {
	switch labelKey {
	case label.Pod:
		return podName, podName != ""
	case label.Hostname:
		nodeName := podNode[podName]
		return nodeName, nodeName != ""
	default:
		nodeName := podNode[podName]
		if nodeName == "" || r.NodeLister == nil {
			return "", false
		}
		node, err := r.NodeLister.Get(nodeName)
		if err != nil || node == nil {
			return "", false
		}
		v, ok := node.Labels[labelKey]
		return v, ok && v != ""
	}
}

// mergeMaxResources updates dst with the maximum quantity per resource from src.
func mergeMaxResources(dst, src map[string]string) {
	for resName, srcVal := range src {
		dstVal, ok := dst[resName]
		if !ok || dstVal == "" {
			dst[resName] = srcVal
			continue
		}
		dstQ, err1 := resource.ParseQuantity(dstVal)
		srcQ, err2 := resource.ParseQuantity(srcVal)
		if (err1 != nil && err2 == nil) || (err1 == nil && err2 == nil && dstQ.Cmp(srcQ) < 0) {
			dst[resName] = srcVal
		}
	}
}

// podUsage returns the usage the pod is sized on: the configured container's
// value for LevelContainer, or the sum over all the pod's containers for
// LevelPod. It reports false if no container of the pod reports the metric.
func podUsage(pcm *pb.ContainerMetrics, cfg *config) (float64, bool) {
	byContainer := pcm.GetContainerMetrics()
	if cfg.resourceLevel == LevelContainer {
		cm, ok := byContainer[cfg.container]
		if !ok || cm == nil {
			return 0, false
		}
		v, ok := cm.GetValues()[cfg.metric]
		return v, ok
	}

	sum, found := 0.0, false
	for _, cm := range byContainer {
		if cm == nil {
			continue
		}
		if v, ok := cm.GetValues()[cfg.metric]; ok {
			sum += v
			found = true
		}
	}
	return sum, found
}

// resources formats the desired value as a resource request, bounded by the
// configured min/max, and derives the limit from limitRatio when set. The
// min/max bounds apply to the request only.
func (cfg *config) resources(desiredVal float64) (requests, limits map[string]string) {
	requests = make(map[string]string)
	limits = make(map[string]string)

	switch cfg.resourceType {
	case "cpu":
		desiredMilli := int64(math.Ceil(desiredVal * 1000.0))
		if cfg.minCpu > 0 && desiredMilli < cfg.minCpu {
			desiredMilli = cfg.minCpu
		}
		if cfg.maxCpu > 0 && desiredMilli > cfg.maxCpu {
			desiredMilli = cfg.maxCpu
		}
		requests["cpu"] = fmt.Sprintf("%dm", desiredMilli)
		if cfg.limitRatio > 0 {
			limits["cpu"] = fmt.Sprintf("%dm", int64(math.Ceil(float64(desiredMilli)*cfg.limitRatio)))
		}
	case "memory":
		desiredBytes := int64(math.Ceil(desiredVal))
		if cfg.minMemory > 0 && desiredBytes < cfg.minMemory {
			desiredBytes = cfg.minMemory
		}
		if cfg.maxMemory > 0 && desiredBytes > cfg.maxMemory {
			desiredBytes = cfg.maxMemory
		}
		requests["memory"] = fmt.Sprintf("%d", desiredBytes)
		if cfg.limitRatio > 0 {
			limits["memory"] = fmt.Sprintf("%d", int64(math.Ceil(float64(desiredBytes)*cfg.limitRatio)))
		}
	default:
		requests[cfg.resourceType] = fmt.Sprintf("%.0f", desiredVal)
		if cfg.limitRatio > 0 {
			limits[cfg.resourceType] = fmt.Sprintf("%.0f", math.Ceil(desiredVal*cfg.limitRatio))
		}
	}
	return requests, limits
}

// hasPodLevelMetric reports whether the metric is only available as a pod-level
// value, i.e. it was defined with scope "Pod" rather than "PodContainer".
func hasPodLevelMetric(state *pb.ControlMetrics, metric string) bool {
	for _, pm := range state.GetPodMetrics() {
		if _, ok := pm.GetValues()[metric]; ok {
			return true
		}
	}
	return false
}

func getParam(params map[string]string, keys ...string) string {
	for _, k := range keys {
		if v, ok := params[k]; ok && v != "" {
			return v
		}
	}
	return ""
}

func parseConfig(def *pb.RecommenderDefinition) (*config, error) {
	metric := getParam(def.GetParams(), "metric")
	if metric == "" {
		return nil, fmt.Errorf("missing metric param")
	}

	targetStr := getParam(def.GetParams(), "target")
	if targetStr == "" {
		return nil, fmt.Errorf("missing target param")
	}

	target, err := strconv.ParseFloat(targetStr, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid target format")
	}
	if target <= 0 {
		return nil, fmt.Errorf("target must be > 0")
	}

	safetyMargin := 1.0
	if smStr := getParam(def.GetParams(), "safetyMargin", "safety_margin"); smStr != "" {
		sm, err := strconv.ParseFloat(smStr, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid safetyMargin format")
		}
		if sm <= 0 {
			return nil, fmt.Errorf("safetyMargin must be > 0")
		}
		safetyMargin = sm
	}

	resourceLevel := getParam(def.GetParams(), "resourceLevel", "resource_level")
	if resourceLevel == "" {
		resourceLevel = LevelContainer
	}
	container := getParam(def.GetParams(), "container")
	switch resourceLevel {
	case LevelContainer:
		if container == "" {
			return nil, fmt.Errorf("missing container param")
		}
	case LevelPod:
		if container != "" {
			return nil, fmt.Errorf("container param is not allowed with resourceLevel %q", LevelPod)
		}
	default:
		return nil, fmt.Errorf("invalid resourceLevel %q: must be %q or %q", resourceLevel, LevelContainer, LevelPod)
	}

	limitRatio := 0.0
	if lrStr := getParam(def.GetParams(), "limitRatio", "limit_ratio"); lrStr != "" {
		lr, err := strconv.ParseFloat(lrStr, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid limitRatio format")
		}
		if lr < 1 {
			return nil, fmt.Errorf("limitRatio must be >= 1")
		}
		limitRatio = lr
	}

	resourceType := getParam(def.GetParams(), "resourceType", "resource_type")
	if resourceType == "" {
		if strings.Contains(metric, "memory") || strings.Contains(metric, "mem") {
			resourceType = "memory"
		} else {
			resourceType = "cpu"
		}
	}

	cfg := &config{
		metric:        metric,
		target:        target,
		safetyMargin:  safetyMargin,
		resourceLevel: resourceLevel,
		container:     container,
		resourceType:  resourceType,
		labelKey:      getParam(def.GetParams(), "labelKey", "label_key", "label"),
		limitRatio:    limitRatio,
	}

	if minCpuStr := getParam(def.GetParams(), "minCpu", "min_cpu"); minCpuStr != "" {
		q, err := resource.ParseQuantity(minCpuStr)
		if err != nil {
			return nil, fmt.Errorf("invalid minCpu quantity: %w", err)
		}
		cfg.minCpu = q.MilliValue()
	}

	if maxCpuStr := getParam(def.GetParams(), "maxCpu", "max_cpu"); maxCpuStr != "" {
		q, err := resource.ParseQuantity(maxCpuStr)
		if err != nil {
			return nil, fmt.Errorf("invalid maxCpu quantity: %w", err)
		}
		cfg.maxCpu = q.MilliValue()
	}

	if minMemStr := getParam(def.GetParams(), "minMemory", "min_memory"); minMemStr != "" {
		q, err := resource.ParseQuantity(minMemStr)
		if err != nil {
			return nil, fmt.Errorf("invalid minMemory quantity: %w", err)
		}
		cfg.minMemory = q.Value()
	}

	if maxMemStr := getParam(def.GetParams(), "maxMemory", "max_memory"); maxMemStr != "" {
		q, err := resource.ParseQuantity(maxMemStr)
		if err != nil {
			return nil, fmt.Errorf("invalid maxMemory quantity: %w", err)
		}
		cfg.maxMemory = q.Value()
	}

	return cfg, nil
}
