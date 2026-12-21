package perpodvertical

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// Resource levels supported by the recommender, set with the "resourceLevel"
// param.
const (
	// LevelContainer sizes one named container of each pod, based on that
	// container's own slice decaying histogram.
	LevelContainer = "Container"
	// LevelPod sizes the pod-level resources (pod.spec.resources) of each pod,
	// based on the slice decaying histogram of the pod's combined containers.
	LevelPod = "Pod"

	defaultCPUMilliFloor   int64   = 10
	defaultMemBytesFloor   int64   = 10 * 1024 * 1024 // 10Mi
	defaultSafetyMargin    float64 = 1.15
	defaultOOMBumpRatio    float64 = 1.2
	defaultOOMMinBumpBytes int64   = 100 * 1024 * 1024 // 100Mi
	defaultProvider                = "kubelet"
	defaultHalfLife                = 24 * time.Hour
	defaultPercentile              = "p90"
	defaultCPUBucket               = "0.05" // 50m
	defaultMemBucket               = "10Mi"
)

type PerPodVerticalRecommender struct{}

type resourceSpec struct {
	name           string
	metricKeys     []string
	marginKeys     []string
	limitRatioKeys []string
	defaultBucket  string
}

var resourceSpecs = []resourceSpec{
	{
		name:           "cpu",
		metricKeys:     []string{"cpu-metric", "cpuMetric", "cpu_metric"},
		marginKeys:     []string{"cpu-safety-margin", "cpuSafetyMargin", "cpu_safety_margin", "safetyMargin", "safety_margin"},
		limitRatioKeys: []string{"cpu-limit-ratio", "cpuLimitRatio", "cpu_limit_ratio", "limitRatio", "limit_ratio"},
		defaultBucket:  defaultCPUBucket,
	},
	{
		name:           "memory",
		metricKeys:     []string{"mem-metric", "memoryMetric", "memMetric", "memory_metric", "mem_metric"},
		marginKeys:     []string{"mem-safety-margin", "memorySafetyMargin", "memSafetyMargin", "memory_safety_margin", "mem_safety_margin", "safetyMargin", "safety_margin"},
		limitRatioKeys: []string{"mem-limit-ratio", "memoryLimitRatio", "memLimitRatio", "memory_limit_ratio", "mem_limit_ratio", "limitRatio", "limit_ratio"},
		defaultBucket:  defaultMemBucket,
	},
}

type resourceConfig struct {
	customMetric string
	metricParam  string
	safetyMargin float64
	limitRatio   float64
}

type config struct {
	controlled      map[string]bool
	resources       map[string]*resourceConfig
	resourceLevel   string
	container       string // only set for LevelContainer
	labelKey        string
	minCpu          int64 // milliCPU
	maxCpu          int64 // milliCPU
	minMemory       int64 // bytes
	maxMemory       int64 // bytes
	oomBumpRatio    float64
	oomMinBumpBytes int64
}

// resolveSliceLabel returns the configured slice label key, or the workload's
// default: kubernetes.io/hostname for DaemonSets and xas.dev/pod otherwise.
func resolveSliceLabel(configured string, workloadRef *pb.WorkloadRef) string {
	if configured != "" {
		return configured
	}
	if workloadRef.GetKind() == "DaemonSet" {
		return label.Hostname
	}
	return label.Pod
}

// OwnedMetrics returns the decaying distribution metrics this recommender owns:
// default CPU and memory decaying temporal aggregations (or only the controlled
// resources) when not configured by the user, or copies of user-provided
// DecayingDistribution temporal aggregation metrics when they need scope or
// label.drop adjustments for the target slice label.
func (r *PerPodVerticalRecommender) OwnedMetrics(def *pb.RecommenderDefinition, policyMetrics []*pb.MetricDefinition, workloadRef *pb.WorkloadRef) ([]*pb.MetricDefinition, error) {
	cfg, err := parseConfig(def)
	if err != nil {
		return nil, err
	}

	sliceLabel := resolveSliceLabel(cfg.labelKey, workloadRef)
	sumContainers := cfg.resourceLevel == LevelPod

	byName := make(map[string]*pb.MetricDefinition, len(policyMetrics))
	for _, m := range policyMetrics {
		byName[m.GetName()] = m
	}

	var owned []*pb.MetricDefinition
	for _, spec := range resourceSpecs {
		if !cfg.controlled[spec.name] {
			continue
		}
		rc := cfg.resources[spec.name]
		if rc.customMetric != "" {
			m, ok := byName[rc.customMetric]
			if !ok {
				return nil, fmt.Errorf("%s %q is not defined in the policy metrics", rc.metricParam, rc.customMetric)
			}
			if !isDecayingDistributionAggregation(m) {
				return nil, fmt.Errorf("%s %q must use a DecayingDistribution temporal aggregation", rc.metricParam, rc.customMetric)
			}
			needsDropPod := sliceLabel != label.Pod && !slices.Contains(m.GetLabel().GetDrop(), label.Pod)
			needsSum := sumContainers && !hasContainerSumSeries(m)
			needsClearScope := m.GetScope() != ""
			if !needsDropPod && !needsSum && !needsClearScope {
				continue
			}
			derived := cloneAsSlicedMetric(m, spec.name, sumContainers, sliceLabel)
			owned = append(owned, derived)
			continue
		}

		params := map[string]string{"type": spec.name}
		var labelFilter *pb.LabelFiltering
		if sliceLabel == label.Hostname {
			params["nodeLabel"] = label.Hostname
			labelFilter = pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build()
		} else if sliceLabel != label.Pod {
			labelFilter = pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build()
		}

		op := fmt.Sprintf("DecayingDistribution(%s,%s)", spec.defaultBucket, defaultPercentile)
		var series []*pb.SeriesAggregation
		if sumContainers {
			series = []*pb.SeriesAggregation{
				pb.SeriesAggregation_builder{
					Label: new(label.Container),
					Op:    new("Sum"),
				}.Build(),
			}
		}
		owned = append(owned, pb.MetricDefinition_builder{
			Name:        new(spec.name),
			Provider:    new(defaultProvider),
			Params:      params,
			Label:       labelFilter,
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new(op),
					Window: durationpb.New(defaultHalfLife),
				}.Build(),
				Series: series,
			}.Build(),
		}.Build())
	}
	return owned, nil
}

func isDecayingDistributionAggregation(m *pb.MetricDefinition) bool {
	if !m.HasAggregation() || !m.GetAggregation().HasTemporal() {
		return false
	}
	op := m.GetAggregation().GetTemporal().GetOp()
	return strings.HasPrefix(op, "DecayingDistribution(") && strings.HasSuffix(op, ")")
}

func hasContainerSumSeries(m *pb.MetricDefinition) bool {
	for _, s := range m.GetAggregation().GetSeries() {
		if s.GetLabel() == label.Container && s.GetOp() == "Sum" {
			return true
		}
	}
	return false
}

func cloneAsSlicedMetric(src *pb.MetricDefinition, name string, sumContainers bool, sliceLabel string) *pb.MetricDefinition {
	cloned := proto.CloneOf(src)
	cloned.SetName(name)
	cloned.ClearOwner()
	// Aggregation is incompatible with scope in the server validator.
	cloned.ClearScope()
	if sliceLabel != label.Pod && !slices.Contains(cloned.GetLabel().GetDrop(), label.Pod) {
		lf := proto.CloneOf(cloned.GetLabel())
		if lf == nil {
			lf = pb.LabelFiltering_builder{}.Build()
		}
		lf.SetDrop(append(lf.GetDrop(), label.Pod))
		cloned.SetLabel(lf)
	}
	if sumContainers && !hasContainerSumSeries(cloned) {
		agg := proto.CloneOf(cloned.GetAggregation())
		if agg == nil {
			agg = pb.Aggregation_builder{}.Build()
		}
		agg.SetSeries(append(agg.GetSeries(), pb.SeriesAggregation_builder{
			Label: new(label.Container),
			Op:    new("Sum"),
		}.Build()))
		cloned.SetAggregation(agg)
	}
	return cloned
}

// Recommend sizes each slice independently from slice-keyed decaying
// distribution percentiles, emitting label-keyed per-slice recommendations
// alongside a workload-wide fallback equal to the maximum per resource across
// slices.
func (r *PerPodVerticalRecommender) Recommend(def *pb.RecommenderDefinition, state, ownedMetrics *pb.ControlMetrics, readyReplicas int32, workload *pb.Workload, workloadRef *pb.WorkloadRef) *pb.Recommendation {
	return r.RecommendWithEvents(def, state, ownedMetrics, readyReplicas, workload, workloadRef, nil)
}

// RecommendWithEvents sizes each slice independently from slice-keyed decaying
// distribution percentiles and active pod lifecycle events (such as OOMKill
// memory bumps), emitting label-keyed per-slice recommendations alongside a
// workload-wide fallback.
func (r *PerPodVerticalRecommender) RecommendWithEvents(def *pb.RecommenderDefinition, state, ownedMetrics *pb.ControlMetrics, _ int32, workload *pb.Workload, workloadRef *pb.WorkloadRef, events []*pb.PodEvent) *pb.Recommendation {
	cfg, err := parseConfig(def)
	if err != nil {
		return pb.Recommendation_builder{
			Message: new(err.Error()),
		}.Build()
	}

	sliceLabel := resolveSliceLabel(cfg.labelKey, workloadRef)
	podsByName := indexWorkloadPods(workload)

	bySliceReqs := make(map[string]map[string]string)
	bySliceLims := make(map[string]map[string]string)
	fallbackReqs := make(map[string]string)
	fallbackLims := make(map[string]string)

	for _, spec := range resourceSpecs {
		if !cfg.controlled[spec.name] {
			continue
		}
		rc := cfg.resources[spec.name]
		sliceVals := slicePercentiles(ownedMetrics, state, spec.name, rc.customMetric, sliceLabel, cfg.resourceLevel, cfg.container)
		var oomFloors map[string]float64
		if spec.name == "memory" {
			oomFloors = oomMemoryFloorsBySlice(events, podsByName, sliceLabel, cfg.resourceLevel, cfg.container, cfg.oomBumpRatio, cfg.oomMinBumpBytes)
		}

		sliceSet := make(map[string]struct{}, len(sliceVals)+len(oomFloors))
		for s := range sliceVals {
			sliceSet[s] = struct{}{}
		}
		for s := range oomFloors {
			sliceSet[s] = struct{}{}
		}

		for _, sliceVal := range slices.Sorted(maps.Keys(sliceSet)) {
			desiredVal := max(sliceVals[sliceVal]*rc.safetyMargin, oomFloors[sliceVal])
			reqs, lims := cfg.formatResources(spec.name, rc.limitRatio, desiredVal)
			if bySliceReqs[sliceVal] == nil {
				bySliceReqs[sliceVal] = make(map[string]string)
				bySliceLims[sliceVal] = make(map[string]string)
			}
			mergeMaxResources(bySliceReqs[sliceVal], reqs)
			mergeMaxResources(bySliceLims[sliceVal], lims)
			mergeMaxResources(fallbackReqs, reqs)
			mergeMaxResources(fallbackLims, lims)
		}
	}

	if len(bySliceReqs) == 0 {
		return pb.Recommendation_builder{
			Message: new("no slice control metrics available"),
		}.Build()
	}

	sliceRecs := make([]*pb.LabelledContainerResource, 0, len(bySliceReqs))
	for _, sliceVal := range slices.Sorted(maps.Keys(bySliceReqs)) {
		sliceRecs = append(sliceRecs, pb.LabelledContainerResource_builder{
			Label: pb.MetricLabel_builder{
				Key:   new(sliceLabel),
				Value: new(sliceVal),
			}.Build(),
			ContainerResources: pb.ContainerResource_builder{
				// Empty for LevelPod: targets the pod-level resources.
				ContainerName: new(cfg.container),
				Requests:      bySliceReqs[sliceVal],
				Limits:        nonEmptyMap(bySliceLims[sliceVal]),
			}.Build(),
		}.Build())
	}

	return pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new(cfg.container),
				Requests:      fallbackReqs,
				Limits:        nonEmptyMap(fallbackLims),
			}.Build(),
		},
		LabelledContainerResources: sliceRecs,
	}.Build()
}

func indexWorkloadPods(workload *pb.Workload) map[string]*pb.PodState {
	pods := workload.GetPods()
	if len(pods) == 0 {
		return nil
	}
	byName := make(map[string]*pb.PodState, len(pods))
	for _, p := range pods {
		if p.GetName() != "" {
			byName[p.GetName()] = p
		}
	}
	return byName
}

func eventSliceValue(evt *pb.PodEvent, sliceLabel string, podsByName map[string]*pb.PodState) string {
	switch sliceLabel {
	case label.Pod:
		return evt.GetPodName()
	case label.Hostname:
		return evt.GetNodeName()
	default:
		if p := podsByName[evt.GetPodName()]; p != nil {
			if v := p.GetLabels()[sliceLabel]; v != "" {
				return v
			}
		}
		return ""
	}
}

func oomMemoryFloorsBySlice(
	events []*pb.PodEvent,
	podsByName map[string]*pb.PodState,
	sliceLabel, resourceLevel, container string,
	bumpRatio float64,
	minBumpBytes int64,
) map[string]float64 {
	var floors map[string]float64
	for _, evt := range events {
		if !evt.HasOomKilled() {
			continue
		}
		oom := evt.GetOomKilled()
		if resourceLevel == LevelContainer && oom.GetContainerName() != container {
			continue
		}
		sliceVal := eventSliceValue(evt, sliceLabel, podsByName)
		if sliceVal == "" {
			continue
		}
		oomMem := oomMemoryBytes(oom, resourceLevel)
		if oomMem <= 0 {
			continue
		}
		bumped := max(float64(oomMem)*bumpRatio, float64(oomMem)+float64(minBumpBytes))
		if floors == nil {
			floors = make(map[string]float64)
		}
		if bumped > floors[sliceVal] {
			floors[sliceVal] = bumped
		}
	}
	return floors
}

// oomMemoryBytes computes the immutable memory baseline from the OOMKilledEvent
// itself (never reading mutable Workload requests/limits, which would escalate
// repeatedly after the first resize is applied).
func oomMemoryBytes(oom *pb.OOMKilledEvent, resourceLevel string) int64 {
	switch resourceLevel {
	case LevelPod:
		return max(
			oom.GetPodMemoryLimitBytes(),
			oom.GetPodMemoryRequestBytes(),
			oom.GetContainerMemoryLimitBytes(),
			oom.GetContainerMemoryRequestBytes(),
			oom.GetMemoryUsageBytes(),
		)
	default:
		return max(
			oom.GetContainerMemoryLimitBytes(),
			oom.GetContainerMemoryRequestBytes(),
			oom.GetMemoryUsageBytes(),
		)
	}
}

func nonEmptyMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return m
}

func slicePercentiles(owned, state *pb.ControlMetrics, ownedName, customName, sliceLabel, resourceLevel, container string) map[string]float64 {
	if vals := extractSliceValues(owned, ownedName, sliceLabel, resourceLevel, container); len(vals) > 0 {
		return vals
	}
	lookupName := customName
	if lookupName == "" {
		lookupName = ownedName
	}
	return extractSliceValues(state, lookupName, sliceLabel, resourceLevel, container)
}

func extractSliceValues(cm *pb.ControlMetrics, metricName, sliceLabel, resourceLevel, container string) map[string]float64 {
	if cm == nil || metricName == "" {
		return nil
	}
	var out map[string]float64
	for _, lm := range cm.GetLabelledMetrics() {
		if lm.GetName() != metricName {
			continue
		}
		sliceVal, ok := matchSliceLabels(lm.GetLabels(), sliceLabel, resourceLevel, container)
		if !ok {
			continue
		}
		if out == nil {
			out = make(map[string]float64)
		}
		if prev, exists := out[sliceVal]; !exists || lm.GetValue() > prev {
			out[sliceVal] = lm.GetValue()
		}
	}
	return out
}

func matchSliceLabels(labels []*pb.MetricLabel, sliceLabel, resourceLevel, container string) (string, bool) {
	var sliceVal, containerVal string
	hasContainer := false
	for _, l := range labels {
		if l.GetKey() == sliceLabel {
			sliceVal = l.GetValue()
		}
		if l.GetKey() == label.Container {
			containerVal = l.GetValue()
			hasContainer = true
		}
	}
	if sliceVal == "" {
		return "", false
	}
	if resourceLevel == LevelPod {
		if hasContainer || len(labels) != 1 {
			return "", false
		}
		return sliceVal, true
	}
	// LevelContainer expects the slice label plus container label (even if sliceLabel == label.Container).
	if !hasContainer || containerVal != container || len(labels) != 2 {
		return "", false
	}
	return sliceVal, true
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

// formatResources formats the desired value as a resource request, bounded by
// the configured min/max (defaulting to 10m CPU / 10Mi memory floors), and
// derives the limit from limitRatio when set.
func (cfg *config) formatResources(resourceType string, limitRatio, desiredVal float64) (requests, limits map[string]string) {
	requests = make(map[string]string)
	limits = make(map[string]string)

	switch resourceType {
	case "cpu":
		desiredMilli := int64(math.Ceil(desiredVal * 1000.0))
		floor := defaultCPUMilliFloor
		if cfg.minCpu > 0 {
			floor = cfg.minCpu
		}
		if desiredMilli < floor {
			desiredMilli = floor
		}
		if cfg.maxCpu > 0 && desiredMilli > cfg.maxCpu {
			desiredMilli = cfg.maxCpu
		}
		requests["cpu"] = fmt.Sprintf("%dm", desiredMilli)
		if limitRatio > 0 {
			limits["cpu"] = fmt.Sprintf("%dm", int64(math.Ceil(float64(desiredMilli)*limitRatio)))
		}
	case "memory":
		desiredBytes := int64(math.Ceil(desiredVal))
		floor := defaultMemBytesFloor
		if cfg.minMemory > 0 {
			floor = cfg.minMemory
		}
		if desiredBytes < floor {
			desiredBytes = floor
		}
		if cfg.maxMemory > 0 && desiredBytes > cfg.maxMemory {
			desiredBytes = cfg.maxMemory
		}
		requests["memory"] = fmt.Sprintf("%d", desiredBytes)
		if limitRatio > 0 {
			limits["memory"] = fmt.Sprintf("%d", int64(math.Ceil(float64(desiredBytes)*limitRatio)))
		}
	}
	return requests, limits
}

func getParamWithKey(params map[string]string, keys ...string) (val, matchedKey string) {
	for _, k := range keys {
		if v := strings.TrimSpace(params[k]); v != "" {
			return v, k
		}
	}
	return "", ""
}

func getParam(params map[string]string, keys ...string) string {
	v, _ := getParamWithKey(params, keys...)
	return v
}

func parsePositiveFloat(val, name string) (float64, error) {
	v, err := strconv.ParseFloat(val, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid %s format", name)
	}
	if v <= 0 {
		return 0, fmt.Errorf("%s must be > 0", name)
	}
	return v, nil
}

func parseConfig(def *pb.RecommenderDefinition) (*config, error) {
	params := def.GetParams()

	resourceLevel := getParam(params, "resourceLevel", "resource_level")
	if resourceLevel == "" {
		resourceLevel = LevelContainer
	}
	container := getParam(params, "container")
	switch resourceLevel {
	case LevelContainer:
		if container == "" {
			return nil, errors.New("missing container param")
		}
	case LevelPod:
		if container != "" {
			return nil, fmt.Errorf("container param is not allowed with resourceLevel %q", LevelPod)
		}
	default:
		return nil, fmt.Errorf("invalid resourceLevel %q: must be %q or %q", resourceLevel, LevelContainer, LevelPod)
	}

	userMetrics := make(map[string]struct{ name, param string })
	for _, spec := range resourceSpecs {
		if val, key := getParamWithKey(params, spec.metricKeys...); val != "" {
			userMetrics[spec.name] = struct{ name, param string }{val, key}
		}
	}
	if legacyMetric := getParam(params, "metric"); legacyMetric != "" {
		rt := getParam(params, "resourceType", "resource_type")
		if rt == "" {
			if strings.Contains(legacyMetric, "memory") || strings.Contains(legacyMetric, "mem") {
				rt = "memory"
			} else {
				rt = "cpu"
			}
		}
		if _, exists := userMetrics[rt]; !exists {
			userMetrics[rt] = struct{ name, param string }{legacyMetric, "metric"}
		}
	}

	controlled, err := parseControlledResources(getParam(params, "controlled-resources", "controlledResources"), userMetrics)
	if err != nil {
		return nil, err
	}
	for resName := range userMetrics {
		if !controlled[resName] {
			return nil, fmt.Errorf("%s metric params are set, but %s is not in controlled-resources", resName, resName)
		}
	}

	resConfigs := make(map[string]*resourceConfig, len(resourceSpecs))
	for _, spec := range resourceSpecs {
		margin := defaultSafetyMargin
		if smVal, smKey := getParamWithKey(params, spec.marginKeys...); smVal != "" {
			margin, err = parsePositiveFloat(smVal, smKey)
			if err != nil {
				return nil, err
			}
		}
		limitRatio := 0.0
		if lrVal, lrKey := getParamWithKey(params, spec.limitRatioKeys...); lrVal != "" {
			lr, err := strconv.ParseFloat(lrVal, 64)
			if err != nil || math.IsNaN(lr) || math.IsInf(lr, 0) {
				return nil, fmt.Errorf("invalid %s format", lrKey)
			}
			if lr < 1 {
				return nil, fmt.Errorf("%s must be >= 1", lrKey)
			}
			// Only enforce controlled-resources mismatch when a resource-specific key was set.
			if lrKey != "limitRatio" && lrKey != "limit_ratio" && !controlled[spec.name] {
				return nil, fmt.Errorf("%s is set, but %s is not in controlled-resources", lrKey, spec.name)
			}
			limitRatio = lr
		}
		if !controlled[spec.name] {
			continue
		}
		um := userMetrics[spec.name]
		resConfigs[spec.name] = &resourceConfig{
			customMetric: um.name,
			metricParam:  um.param,
			safetyMargin: margin,
			limitRatio:   limitRatio,
		}
	}

	cfg := &config{
		controlled:      controlled,
		resources:       resConfigs,
		resourceLevel:   resourceLevel,
		container:       container,
		labelKey:        getParam(params, "labelKey", "label_key", "label"),
		oomBumpRatio:    defaultOOMBumpRatio,
		oomMinBumpBytes: defaultOOMMinBumpBytes,
	}

	if val, key := getParamWithKey(params, "oom-bump-up-ratio", "oomBumpUpRatio", "oom_bump_up_ratio"); val != "" {
		v, err := strconv.ParseFloat(val, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("invalid %s format", key)
		}
		if v < 1 {
			return nil, fmt.Errorf("%s must be >= 1", key)
		}
		cfg.oomBumpRatio = v
	}
	if val, key := getParamWithKey(params, "oom-min-bump-up", "oomMinBumpUp", "oom_min_bump_up"); val != "" {
		q, err := resource.ParseQuantity(val)
		if err != nil {
			return nil, fmt.Errorf("invalid %s quantity: %w", key, err)
		}
		if q.Value() < 0 {
			return nil, fmt.Errorf("%s must be >= 0", key)
		}
		cfg.oomMinBumpBytes = q.Value()
	}

	if minCpuStr := getParam(params, "minCpu", "min_cpu"); minCpuStr != "" {
		q, err := resource.ParseQuantity(minCpuStr)
		if err != nil {
			return nil, fmt.Errorf("invalid minCpu quantity: %w", err)
		}
		cfg.minCpu = q.MilliValue()
	}
	if maxCpuStr := getParam(params, "maxCpu", "max_cpu"); maxCpuStr != "" {
		q, err := resource.ParseQuantity(maxCpuStr)
		if err != nil {
			return nil, fmt.Errorf("invalid maxCpu quantity: %w", err)
		}
		cfg.maxCpu = q.MilliValue()
	}
	if minMemStr := getParam(params, "minMemory", "min_memory"); minMemStr != "" {
		q, err := resource.ParseQuantity(minMemStr)
		if err != nil {
			return nil, fmt.Errorf("invalid minMemory quantity: %w", err)
		}
		cfg.minMemory = q.Value()
	}
	if maxMemStr := getParam(params, "maxMemory", "max_memory"); maxMemStr != "" {
		q, err := resource.ParseQuantity(maxMemStr)
		if err != nil {
			return nil, fmt.Errorf("invalid maxMemory quantity: %w", err)
		}
		cfg.maxMemory = q.Value()
	}

	return cfg, nil
}

func parseControlledResources(param string, userMetrics map[string]struct{ name, param string }) (map[string]bool, error) {
	controlled := make(map[string]bool, len(resourceSpecs))
	if param == "" {
		for _, spec := range resourceSpecs {
			_, set := userMetrics[spec.name]
			controlled[spec.name] = set || len(userMetrics) == 0
		}
		return controlled, nil
	}

	for _, name := range strings.Split(param, ",") {
		name = strings.TrimSpace(name)
		known := false
		for _, spec := range resourceSpecs {
			if spec.name == name {
				known = true
				break
			}
		}
		if !known {
			return nil, fmt.Errorf("invalid controlled-resources %q: %q is not one of cpu, memory", param, name)
		}
		controlled[name] = true
	}
	return controlled, nil
}
