package vertical

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// sliceTarget identifies one (slice, container) recommendation slot.
// container is "" for LevelPod.
type sliceTarget struct {
	sliceVal  string
	container string
}

func compareSliceTarget(a, b sliceTarget) int {
	return cmp.Or(cmp.Compare(a.sliceVal, b.sliceVal), cmp.Compare(a.container, b.container))
}

// OwnedMetrics returns the decaying distribution metrics owned for cfg and
// sliceLabel: default CPU and memory decaying temporal aggregations (for each
// controlled resource without a custom metric), or sliced copies of
// user-provided DecayingDistribution metrics when they need scope, pod-label
// dropping, hostname nodeLabel, or pod-level container summation adjustments.
func OwnedMetrics(cfg *Config, policyMetrics []*pb.MetricDefinition, sliceLabel string) ([]*pb.MetricDefinition, error) {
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
			needsNodeLabel := sliceLabel == label.Hostname && m.GetProvider() == DefaultProvider && m.GetParams()["nodeLabel"] != label.Hostname
			needsSum := sumContainers && !hasContainerSumSeries(m)
			needsClearScope := m.GetScope() != ""
			if !needsDropPod && !needsNodeLabel && !needsSum && !needsClearScope {
				continue
			}
			owned = append(owned, cloneAsSlicedMetric(m, spec.name, sumContainers, sliceLabel))
			continue
		}

		if sliceLabel != label.Pod && sliceLabel != label.Hostname {
			return nil, fmt.Errorf("default %s metrics only support %s and %s; configure a custom DecayingDistribution metric via %s emitting %q",
				DefaultProvider, label.Pod, label.Hostname, spec.metricKey, sliceLabel)
		}

		params := map[string]string{"type": spec.name}
		var labelFilter *pb.LabelFiltering
		if sliceLabel == label.Hostname {
			params["nodeLabel"] = label.Hostname
			labelFilter = pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build()
		}

		op := fmt.Sprintf("DecayingDistribution(%s,%s)", spec.defaultBucket, rc.percentile)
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
			Provider:    new(DefaultProvider),
			Params:      params,
			Label:       labelFilter,
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new(op),
					Window: durationpb.New(rc.halfLife),
				}.Build(),
				Series: series,
			}.Build(),
		}.Build())
	}
	return owned, nil
}

// Recommend sizes each (slice, container) slot independently from slice-keyed
// decaying distribution percentiles and active pod lifecycle events (such as
// OOMKill memory bumps), emitting label-keyed per-slice recommendations
// alongside a per-container workload-wide fallback equal to the maximum per
// resource across slices.
func Recommend(
	cfg *Config,
	state, ownedMetrics *pb.ControlMetrics,
	workload *pb.Workload,
	events []*pb.PodEvent,
	sliceLabel string,
) *pb.Recommendation {
	podsByName := indexWorkloadPods(workload)
	var allowedContainers map[string]bool
	if cfg.resourceLevel == LevelContainer {
		if len(cfg.containers) > 0 {
			allowedContainers = cfg.containers
		} else {
			allowedContainers = workloadContainers(workload)
		}
	}

	byTargetReqs := make(map[sliceTarget]map[string]string)
	byTargetLims := make(map[sliceTarget]map[string]string)
	fallbackReqs := make(map[string]map[string]string)
	fallbackLims := make(map[string]map[string]string)

	for _, spec := range resourceSpecs {
		if !cfg.controlled[spec.name] {
			continue
		}
		rc := cfg.resources[spec.name]
		sliceVals := slicePercentiles(ownedMetrics, state, spec.name, rc.customMetric, sliceLabel, cfg, allowedContainers)
		var oomFloors map[sliceTarget]float64
		if spec.name == "memory" {
			oomFloors = oomMemoryFloorsBySlice(events, podsByName, sliceLabel, cfg, allowedContainers)
		}

		targetSet := make(map[sliceTarget]struct{}, len(sliceVals)+len(oomFloors))
		coveredSlices := make(map[string]bool, len(sliceVals)+len(oomFloors))
		for k := range sliceVals {
			targetSet[k] = struct{}{}
			coveredSlices[k.sliceVal] = true
		}
		for k := range oomFloors {
			targetSet[k] = struct{}{}
			coveredSlices[k.sliceVal] = true
		}
		uncoveredWorkloadSlice := hasUncoveredWorkloadSlice(workload, sliceLabel, coveredSlices)

		targets := slices.Collect(maps.Keys(targetSet))
		slices.SortFunc(targets, compareSliceTarget)
		for _, target := range targets {
			metricVal, hasMetric := sliceVals[target]
			desiredVal := max(metricVal*rc.safetyMargin, oomFloors[target])
			reqs, lims := cfg.formatResources(spec.name, rc.limitRatio, desiredVal)
			if byTargetReqs[target] == nil {
				byTargetReqs[target] = make(map[string]string)
				byTargetLims[target] = make(map[string]string)
			}
			mergeMaxResources(byTargetReqs[target], reqs)
			mergeMaxResources(byTargetLims[target], lims)

			// Only populate the workload-wide fallback from metric-backed
			// slices, and withhold single-slice OOM floors from the fallback
			// while other live workload slices still lack entries, so an
			// emergency OOM bump on one slice cannot contaminate unrelated
			// healthy pods via WorkloadResources fallback.
			if hasMetric {
				fbReqs, fbLims := reqs, lims
				if uncoveredWorkloadSlice {
					fbReqs, fbLims = cfg.formatResources(spec.name, rc.limitRatio, metricVal*rc.safetyMargin)
				}
				if fallbackReqs[target.container] == nil {
					fallbackReqs[target.container] = make(map[string]string)
					fallbackLims[target.container] = make(map[string]string)
				}
				mergeMaxResources(fallbackReqs[target.container], fbReqs)
				mergeMaxResources(fallbackLims[target.container], fbLims)
			}
		}
	}

	if len(byTargetReqs) == 0 {
		return pb.Recommendation_builder{
			Message: new("no slice control metrics available"),
		}.Build()
	}

	sortedTargets := slices.Collect(maps.Keys(byTargetReqs))
	slices.SortFunc(sortedTargets, compareSliceTarget)
	sliceRecs := make([]*pb.LabelledContainerResource, 0, len(sortedTargets))
	for _, target := range sortedTargets {
		sliceRecs = append(sliceRecs, pb.LabelledContainerResource_builder{
			Label: pb.MetricLabel_builder{
				Key:   new(sliceLabel),
				Value: new(target.sliceVal),
			}.Build(),
			ContainerResources: pb.ContainerResource_builder{
				// Empty for LevelPod: targets pod-level resources.
				ContainerName: new(target.container),
				Requests:      byTargetReqs[target],
				Limits:        nonEmptyMap(byTargetLims[target]),
			}.Build(),
		}.Build())
	}

	var workloadRecs []*pb.ContainerResource
	if len(fallbackReqs) > 0 {
		workloadRecs = make([]*pb.ContainerResource, 0, len(fallbackReqs))
		for _, cName := range slices.Sorted(maps.Keys(fallbackReqs)) {
			workloadRecs = append(workloadRecs, pb.ContainerResource_builder{
				ContainerName: new(cName),
				Requests:      fallbackReqs[cName],
				Limits:        nonEmptyMap(fallbackLims[cName]),
			}.Build())
		}
	}

	return pb.Recommendation_builder{
		WorkloadResources:          workloadRecs,
		LabelledContainerResources: sliceRecs,
	}.Build()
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
	if sliceLabel == label.Hostname && cloned.GetProvider() == DefaultProvider && cloned.GetParams()["nodeLabel"] != label.Hostname {
		params := maps.Clone(cloned.GetParams())
		if params == nil {
			params = make(map[string]string, 1)
		}
		params["nodeLabel"] = label.Hostname
		cloned.SetParams(params)
	}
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

func podSliceValue(p *pb.PodState, sliceLabel string) string {
	if p == nil {
		return ""
	}
	switch sliceLabel {
	case label.Pod:
		return p.GetName()
	default:
		return p.GetLabels()[sliceLabel]
	}
}

// hasUncoveredWorkloadSlice reports whether single-slice OOM floors should be
// withheld from the workload-wide fallback. For hostname-keyed slices
// (DaemonSets), PodState does not carry node names and recreated pods on the
// OOM'd node match their per-node slice directly, so emergency OOM floors are
// never leaked into WorkloadResources fallback. For pod- or pod-label-keyed
// slices, it reports whether workload contains any live non-terminating pod
// whose slice value is not present in covered.
func hasUncoveredWorkloadSlice(workload *pb.Workload, sliceLabel string, covered map[string]bool) bool {
	if sliceLabel == label.Hostname {
		return true
	}
	for _, p := range workload.GetPods() {
		if p.HasDeletionTimestamp() {
			continue
		}
		if phase := p.GetPhase(); phase == "Succeeded" || phase == "Failed" {
			continue
		}
		sv := podSliceValue(p, sliceLabel)
		if sv != "" && !covered[sv] {
			return true
		}
	}
	return false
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

func eventSliceValue(
	evt *pb.PodEvent,
	sliceLabel string,
	podsByName map[string]*pb.PodState,
) string {
	switch sliceLabel {
	case label.Pod:
		return evt.GetPodName()
	case label.Hostname:
		return evt.GetNodeName()
	default:
		if p := podsByName[evt.GetPodName()]; p != nil {
			return p.GetLabels()[sliceLabel]
		}
		return ""
	}
}

// workloadContainers returns the set of regular container names reported in
// workload (populated by xas-controller strictly from pod.Spec.Containers), or
// nil when workload carries no container metadata.
func workloadContainers(workload *pb.Workload) map[string]bool {
	var out map[string]bool
	for _, p := range workload.GetPods() {
		for _, c := range p.GetContainers() {
			if name := c.GetName(); name != "" {
				if out == nil {
					out = make(map[string]bool)
				}
				out[name] = true
			}
		}
	}
	return out
}

func matchesAllowedContainer(allowed map[string]bool, name string) bool {
	if len(allowed) == 0 {
		return true
	}
	return allowed[name]
}

func oomMemoryFloorsBySlice(
	events []*pb.PodEvent,
	podsByName map[string]*pb.PodState,
	sliceLabel string,
	cfg *Config,
	allowedContainers map[string]bool,
) map[sliceTarget]float64 {
	var floors map[sliceTarget]float64
	for _, evt := range events {
		if !evt.HasOomKilled() {
			continue
		}
		oom := evt.GetOomKilled()
		var targetContainer string
		if cfg.resourceLevel == LevelContainer {
			targetContainer = oom.GetContainerName()
			if targetContainer == "" || !matchesAllowedContainer(allowedContainers, targetContainer) {
				continue
			}
		}
		sliceVal := eventSliceValue(evt, sliceLabel, podsByName)
		if sliceVal == "" {
			continue
		}
		oomMem := oomMemoryBytes(oom, cfg.resourceLevel)
		if oomMem <= 0 {
			continue
		}
		bumped := max(float64(oomMem)*cfg.oomBumpRatio, float64(oomMem)+float64(cfg.oomMinBumpBytes))
		key := sliceTarget{sliceVal: sliceVal, container: targetContainer}
		if floors == nil {
			floors = make(map[sliceTarget]float64)
		}
		if bumped > floors[key] {
			floors[key] = bumped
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

func slicePercentiles(owned, state *pb.ControlMetrics, ownedName, customName, sliceLabel string, cfg *Config, allowedContainers map[string]bool) map[sliceTarget]float64 {
	if vals := extractSliceValues(owned, ownedName, sliceLabel, cfg, allowedContainers); len(vals) > 0 {
		return vals
	}
	if customName == "" {
		return nil
	}
	return extractSliceValues(state, customName, sliceLabel, cfg, allowedContainers)
}

func extractSliceValues(cm *pb.ControlMetrics, metricName, sliceLabel string, cfg *Config, allowedContainers map[string]bool) map[sliceTarget]float64 {
	if cm == nil || metricName == "" {
		return nil
	}
	var out map[sliceTarget]float64
	for _, lm := range cm.GetLabelledMetrics() {
		if lm.GetName() != metricName {
			continue
		}
		v := lm.GetValue()
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			continue
		}
		target, ok := matchSliceLabels(lm.GetLabels(), sliceLabel, cfg, allowedContainers)
		if !ok {
			continue
		}
		if out == nil {
			out = make(map[sliceTarget]float64)
		}
		if prev, exists := out[target]; !exists || v > prev {
			out[target] = v
		}
	}
	return out
}

func matchSliceLabels(labels []*pb.MetricLabel, sliceLabel string, cfg *Config, allowedContainers map[string]bool) (sliceTarget, bool) {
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
		return sliceTarget{}, false
	}
	if cfg.resourceLevel == LevelPod {
		if hasContainer || len(labels) != 1 {
			return sliceTarget{}, false
		}
		return sliceTarget{sliceVal: sliceVal}, true
	}
	if !hasContainer || containerVal == "" || !matchesAllowedContainer(allowedContainers, containerVal) || len(labels) != 2 {
		return sliceTarget{}, false
	}
	return sliceTarget{sliceVal: sliceVal, container: containerVal}, true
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

// ceilInt64 returns ceil(v) saturated to [0, math.MaxInt64].
func ceilInt64(v float64) int64 {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	c := math.Ceil(v)
	if math.IsInf(c, 1) || c >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(c)
}

// formatResources formats the desired value as a resource request, bounded by
// the configured min/max (defaulting to 10m CPU / 10Mi memory floors), and
// derives the limit from limitRatio when set.
func (cfg *Config) formatResources(resourceType string, limitRatio, desiredVal float64) (requests, limits map[string]string) {
	requests = make(map[string]string)
	limits = make(map[string]string)

	switch resourceType {
	case "cpu":
		desiredMilli := ceilInt64(desiredVal * 1000.0)
		if desiredMilli < cfg.minCPU {
			desiredMilli = cfg.minCPU
		}
		if cfg.maxCPU > 0 && desiredMilli > cfg.maxCPU {
			desiredMilli = cfg.maxCPU
		}
		requests["cpu"] = fmt.Sprintf("%dm", desiredMilli)
		if limitRatio > 0 {
			limits["cpu"] = fmt.Sprintf("%dm", ceilInt64(float64(desiredMilli)*limitRatio))
		}
	case "memory":
		desiredBytes := ceilInt64(desiredVal)
		if desiredBytes < cfg.minMemory {
			desiredBytes = cfg.minMemory
		}
		if cfg.maxMemory > 0 && desiredBytes > cfg.maxMemory {
			desiredBytes = cfg.maxMemory
		}
		requests["memory"] = fmt.Sprintf("%d", desiredBytes)
		if limitRatio > 0 {
			limits["memory"] = fmt.Sprintf("%d", ceilInt64(float64(desiredBytes)*limitRatio))
		}
	}
	return requests, limits
}
