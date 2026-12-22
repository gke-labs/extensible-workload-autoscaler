package perpodvertical

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/recommender/params"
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

	defaultCPUMilliFloor int64   = 10
	defaultMemBytesFloor int64   = 10 * 1024 * 1024 // 10Mi
	defaultSafetyMargin  float64 = 1.15
	defaultProvider              = "kubelet"
	defaultHalfLife              = 24 * time.Hour
	defaultPercentile            = "p90"
	defaultCPUBucket             = "0.05" // 50m
	defaultMemBucket             = "10Mi"
)

type PerPodVerticalRecommender struct{}

type resourceSpec struct {
	name          string
	metricParam   string
	defaultBucket string
}

var resourceSpecs = []resourceSpec{
	{
		name:          "cpu",
		metricParam:   "cpuMetric",
		defaultBucket: defaultCPUBucket,
	},
	{
		name:          "memory",
		metricParam:   "memoryMetric",
		defaultBucket: defaultMemBucket,
	},
}

type resourceConfig struct {
	customMetric string
	metricParam  string
	safetyMargin float64
	limitRatio   float64
}

type config struct {
	controlled    map[string]bool
	resources     map[string]*resourceConfig
	resourceLevel string
	container     string // only set for LevelContainer
	labelKey      string
	minCpu        int64 // milliCPU
	maxCpu        int64 // milliCPU
	minMemory     int64 // bytes
	maxMemory     int64 // bytes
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
// DecayingDistribution temporal aggregation metrics when they need label.drop
// or container-sum adjustments for the target slice label.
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
			if !needsDropPod && !needsSum {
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
func (r *PerPodVerticalRecommender) Recommend(def *pb.RecommenderDefinition, state, ownedMetrics *pb.ControlMetrics, _ int32, _ *pb.Workload, workloadRef *pb.WorkloadRef) *pb.Recommendation {
	cfg, err := parseConfig(def)
	if err != nil {
		return pb.Recommendation_builder{
			Message: new(err.Error()),
		}.Build()
	}

	sliceLabel := resolveSliceLabel(cfg.labelKey, workloadRef)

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
		for _, sliceVal := range slices.Sorted(maps.Keys(sliceVals)) {
			desiredVal := sliceVals[sliceVal] * rc.safetyMargin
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

type rawConfig struct {
	ResourceLevel       string             `param:"resourceLevel,default=Container,oneof=Container|Pod"`
	Container           string             `param:"container,optional"`
	ControlledResources []string           `param:"controlledResources,optional,oneof=cpu|memory"`
	LabelKey            string             `param:"labelKey,optional"`
	CPUMetric           string             `param:"cpuMetric,optional"`
	MemoryMetric        string             `param:"memoryMetric,optional"`
	SafetyMargin        *float64           `param:"safetyMargin,optional,gt=0"`
	CPUSafetyMargin     *float64           `param:"cpuSafetyMargin,optional,gt=0"`
	MemorySafetyMargin  *float64           `param:"memorySafetyMargin,optional,gt=0"`
	LimitRatio          *float64           `param:"limitRatio,optional,min=1"`
	CPULimitRatio       *float64           `param:"cpuLimitRatio,optional,min=1"`
	MemoryLimitRatio    *float64           `param:"memoryLimitRatio,optional,min=1"`
	MinCPU              *resource.Quantity `param:"minCpu,optional,gt=0"`
	MaxCPU              *resource.Quantity `param:"maxCpu,optional,gt=0"`
	MinMemory           *resource.Quantity `param:"minMemory,optional,gt=0"`
	MaxMemory           *resource.Quantity `param:"maxMemory,optional,gt=0"`
}

func parseConfig(def *pb.RecommenderDefinition) (*config, error) {
	var raw rawConfig
	if err := params.Parse(&raw, def.GetParams()); err != nil {
		return nil, err
	}

	switch raw.ResourceLevel {
	case LevelContainer:
		if raw.Container == "" {
			return nil, errors.New(`missing required parameter "container"`)
		}
	case LevelPod:
		if raw.Container != "" {
			return nil, fmt.Errorf("container param is not allowed with resourceLevel %q", LevelPod)
		}
	}

	rawMetrics := map[string]string{
		"cpu":    raw.CPUMetric,
		"memory": raw.MemoryMetric,
	}
	userMetrics := make(map[string]string, len(resourceSpecs))
	for _, spec := range resourceSpecs {
		if m := rawMetrics[spec.name]; m != "" {
			userMetrics[spec.name] = m
		}
	}

	controlled := make(map[string]bool, len(resourceSpecs))
	if len(raw.ControlledResources) == 0 {
		for _, spec := range resourceSpecs {
			_, set := userMetrics[spec.name]
			controlled[spec.name] = set || len(userMetrics) == 0
		}
	} else {
		for _, name := range raw.ControlledResources {
			controlled[name] = true
		}
	}
	for _, spec := range resourceSpecs {
		if _, ok := userMetrics[spec.name]; ok && !controlled[spec.name] {
			return nil, fmt.Errorf("%s is set, but %s is not in controlledResources", spec.metricParam, spec.name)
		}
	}

	resMargins := map[string]*float64{
		"cpu":    raw.CPUSafetyMargin,
		"memory": raw.MemorySafetyMargin,
	}
	resLimitRatios := map[string]*float64{
		"cpu":    raw.CPULimitRatio,
		"memory": raw.MemoryLimitRatio,
	}

	resConfigs := make(map[string]*resourceConfig, len(resourceSpecs))
	for _, spec := range resourceSpecs {
		margin := defaultSafetyMargin
		if raw.SafetyMargin != nil {
			margin = *raw.SafetyMargin
		}
		if m := resMargins[spec.name]; m != nil {
			margin = *m
		}

		limitRatio := 0.0
		if raw.LimitRatio != nil {
			limitRatio = *raw.LimitRatio
		}
		if lr := resLimitRatios[spec.name]; lr != nil {
			if !controlled[spec.name] {
				return nil, fmt.Errorf("%sLimitRatio is set, but %s is not in controlledResources", spec.name, spec.name)
			}
			limitRatio = *lr
		}
		if !controlled[spec.name] {
			continue
		}
		resConfigs[spec.name] = &resourceConfig{
			customMetric: userMetrics[spec.name],
			metricParam:  spec.metricParam,
			safetyMargin: margin,
			limitRatio:   limitRatio,
		}
	}

	if raw.MinCPU != nil && raw.MaxCPU != nil && raw.MinCPU.Cmp(*raw.MaxCPU) > 0 {
		return nil, errors.New("minCpu must be <= maxCpu")
	}
	if raw.MinMemory != nil && raw.MaxMemory != nil && raw.MinMemory.Cmp(*raw.MaxMemory) > 0 {
		return nil, errors.New("minMemory must be <= maxMemory")
	}

	cfg := &config{
		controlled:    controlled,
		resources:     resConfigs,
		resourceLevel: raw.ResourceLevel,
		container:     raw.Container,
		labelKey:      raw.LabelKey,
	}
	if raw.MinCPU != nil {
		cfg.minCpu = raw.MinCPU.MilliValue()
	}
	if raw.MaxCPU != nil {
		cfg.maxCpu = raw.MaxCPU.MilliValue()
	}
	if raw.MinMemory != nil {
		cfg.minMemory = raw.MinMemory.Value()
	}
	if raw.MaxMemory != nil {
		cfg.maxMemory = raw.MaxMemory.Value()
	}
	return cfg, nil
}
