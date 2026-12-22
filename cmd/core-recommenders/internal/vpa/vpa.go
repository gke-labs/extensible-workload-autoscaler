package vpa

import (
	"fmt"
	"maps"
	"math"
	"math/big"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/recommender/params"
)

const (
	minCPUMilli                 = 10   // 10 millicores: represents the minimum CPU value returned by the recommender
	minMEMMiB                   = 10   // 10 MiB: represents the minimum Memory value returned by the recommender
	defaultCPUSafetyMarginFloat = 1.15 // represents 15% headroom
	defaultMemSafetyMarginFloat = 1.15 // represents 15% headroom

	// Defaults of the owned metrics of a resource for which the user declares
	// no metric.
	defaultProvider  = "kubelet"
	defaultHalfLife  = 24 * time.Hour
	defaultCPUBucket = "0.05"     // 50m
	defaultMemBucket = "10485760" // 10Mi
)

// slot is one of the metrics VPA uses for each resource it controls.
type slot int

const (
	targetSlot slot = iota
	lowerBoundSlot
	upperBoundSlot
	numSlots
)

// slotSpec describes a slot: the suffixes of its param and of its owned
// metric name, and the percentile of its owned metric.
type slotSpec struct {
	paramSuffix string
	ownedSuffix string
	percentile  string
}

var slots = [numSlots]slotSpec{
	targetSlot:     {paramSuffix: "Metric", ownedSuffix: "-target", percentile: "p90"},
	lowerBoundSlot: {paramSuffix: "LowerBoundMetric", ownedSuffix: "-lower-bound", percentile: "p50"},
	upperBoundSlot: {paramSuffix: "UpperBoundMetric", ownedSuffix: "-upper-bound", percentile: "p99"},
}

// resourceSpec describes how VPA sizes a resource.
type resourceSpec struct {
	// name is the resource name in the recommendation, the prefix of the
	// owned metric names and resource params, and the "type" param of the
	// default kubelet metric.
	name              string
	defaultBucketSize string
	defaultMargin     float64
	unit              string
	// value returns the recommended value of the resource, in unit, for the
	// max value of the metric across all pods.
	value func(podMetrics map[string]*pb.ContainerMetrics, containerName, metric string, safetyMargin float64) (int64, bool)
}

var resources = []resourceSpec{
	{name: "cpu", defaultBucketSize: defaultCPUBucket, defaultMargin: defaultCPUSafetyMarginFloat, unit: "m", value: cpuMilliFor},
	{name: "memory", defaultBucketSize: defaultMemBucket, defaultMargin: defaultMemSafetyMarginFloat, unit: "Mi", value: memMiBFor},
}

func (s resourceSpec) param(sl slot) string {
	return s.name + slots[sl].paramSuffix
}

func (s resourceSpec) ownedName(sl slot) string {
	return s.name + slots[sl].ownedSuffix
}

type VPARecommender struct{}

// metricRef is the metric used for a slot: either a policy-wide metric the
// user configured, or a metric owned by the recommender.
type metricRef struct {
	name  string
	owned bool
}

// resourceConfig holds the configuration of a controlled resource.
type resourceConfig struct {
	safetyMargin float64
	metrics      [numSlots]metricRef
	// limitRatio is the limit/request ratio of the recommended limit. Nil
	// means the pods' current ratio.
	limitRatio *big.Rat
}

// config holds the parsed configuration for this recommender instance
type config struct {
	containerName string
	// resources holds the controlled resources, keyed by resource name.
	resources map[string]*resourceConfig
}

// OwnedMetrics returns the metrics VPA owns: one per slot the user didn't
// configure, for each controlled resource. Owned metrics copy the source
// (provider, params, label filtering, eligibility, cross-series aggregation)
// and the half-life and bucket size of the user's metrics for the same
// resource, if any, so all the metrics of a resource share them; otherwise
// they use the defaults, which consider the samples of the pods that start up
// or shut down, as the VPA does.
//
// It returns an error if the configuration is invalid, including when a
// configured metric isn't defined in the policy, doesn't use a
// DecayingDistribution temporal aggregation, or differs from the other metrics
// of its resource in half-life or bucket size.
func (r *VPARecommender) OwnedMetrics(def *pb.RecommenderDefinition, policyMetrics []*pb.MetricDefinition, _ *pb.WorkloadRef) ([]*pb.MetricDefinition, error) {
	cfg, err := parseConfig(def)
	if err != nil {
		return nil, err
	}
	byName := make(map[string]*pb.MetricDefinition, len(policyMetrics))
	for _, m := range policyMetrics {
		byName[m.GetName()] = m
	}

	var owned []*pb.MetricDefinition
	for _, res := range resources {
		rc, ok := cfg.resources[res.name]
		if !ok {
			continue
		}

		// The user's metrics for this resource. The first one is the
		// template of the owned metrics.
		var template *pb.MetricDefinition
		var templateParam, templateBucket string
		var templateHalfLife time.Duration
		for sl := range numSlots {
			ref := rc.metrics[sl]
			if ref.owned {
				continue
			}
			m, ok := byName[ref.name]
			if !ok {
				return nil, fmt.Errorf("%s %q is not defined in the policy metrics", res.param(sl), ref.name)
			}
			bucketSize, halfLife, ok := parseDecayingDistribution(m)
			if !ok {
				return nil, fmt.Errorf("%s %q must use a DecayingDistribution temporal aggregation", res.param(sl), ref.name)
			}
			if template == nil {
				template, templateParam, templateBucket, templateHalfLife = m, res.param(sl), bucketSize, halfLife
				continue
			}
			if halfLife != templateHalfLife || bucketSize != templateBucket {
				return nil, fmt.Errorf("the %s metrics must have the same halfLife and bucketSize: %s %q has %v and %q, %s %q has %v and %q",
					res.name, templateParam, template.GetName(), templateHalfLife, templateBucket, res.param(sl), ref.name, halfLife, bucketSize)
			}
		}
		if template == nil {
			templateBucket = res.defaultBucketSize
			templateHalfLife = defaultHalfLife
			template = pb.MetricDefinition_builder{
				Provider: new(defaultProvider),
				Params:   map[string]string{"type": res.name},
				// Size the pods for their whole life, startup included.
				Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Window: durationpb.New(defaultHalfLife),
					}.Build(),
				}.Build(),
			}.Build()
		}

		for sl := range numSlots {
			ref := rc.metrics[sl]
			if !ref.owned {
				continue
			}
			agg := proto.CloneOf(template.GetAggregation())
			agg.GetTemporal().SetOp(fmt.Sprintf("DecayingDistribution(%s,%s)", templateBucket, slots[sl].percentile))
			owned = append(owned, pb.MetricDefinition_builder{
				Name:        new(ref.name),
				Provider:    new(template.GetProvider()),
				Params:      maps.Clone(template.GetParams()),
				Label:       proto.CloneOf(template.GetLabel()),
				Eligibility: proto.CloneOf(template.GetEligibility()),
				Aggregation: agg,
			}.Build())
		}
	}
	return owned, nil
}

// parseDecayingDistribution extracts the bucket size and half-life from a
// metric definition whose temporal aggregation is
// "DecayingDistribution(<bucketSize>,<percentile>)".
func parseDecayingDistribution(m *pb.MetricDefinition) (bucketSize string, halfLife time.Duration, ok bool) {
	t := m.GetAggregation().GetTemporal()
	if t == nil {
		return "", 0, false
	}
	inner, found := strings.CutPrefix(t.GetOp(), "DecayingDistribution(")
	if !found || !strings.HasSuffix(inner, ")") {
		return "", 0, false
	}
	parts := strings.Split(strings.TrimSuffix(inner, ")"), ",")
	if len(parts) != 2 {
		return "", 0, false
	}
	bucketSize = strings.TrimSpace(parts[0])
	if bucketSize == "" || strings.TrimSpace(parts[1]) == "" {
		return "", 0, false
	}
	return bucketSize, t.GetWindow().AsDuration(), true
}

// Recommend calculates the resource recommendations based on control metrics.
// Slots configured by the user are read from the policy-wide metrics, and the
// others from the metrics owned by the recommender.
//
// It computes the target and the bounds of each resource for the container,
// and recommends the same requests for every pod of the workload: the pods'
// current requests if they all agree and don't need an update (see
// needsUpdate), otherwise the target. The limits keep the limit/request ratio
// of the cpuLimitRatio / memoryLimitRatio params, or else the pods' current
// one (see limitFor). The target and bounds are reported in the message.
func (r *VPARecommender) Recommend(def *pb.RecommenderDefinition, state, ownedMetrics *pb.ControlMetrics, _ int32, workload *pb.Workload, _ *pb.WorkloadRef) *pb.Recommendation {
	var warnings []string

	//Parse the configuration from def.Params using parseConfig.
	cfg, err := parseConfig(def)

	// If parsing fails, return a Recommendation with the error message in the Message field.
	if err != nil {
		return pb.Recommendation_builder{
			Message: new(fmt.Sprintf("Unable to parse recommender configuration: %v", err)),
		}.Build()
	}

	if state == nil && ownedMetrics == nil {
		return pb.Recommendation_builder{
			Message: new("ControlMetrics is missing"),
		}.Build()
	}
	if len(state.GetPodContainerMetrics()) == 0 && len(ownedMetrics.GetPodContainerMetrics()) == 0 {
		return pb.Recommendation_builder{
			Message: new("Metrics must be broken by Pod and container"),
		}.Build()
	}

	requests := make(map[string]string, 2)
	recs := make(map[string]resourceRecommendation, 2)
	var summary []string

	for _, res := range resources {
		rc, ok := cfg.resources[res.name]
		if !ok {
			continue
		}
		// describe names the metric of a slot in warnings.
		describe := func(sl slot) string {
			ref := rc.metrics[sl]
			if ref.owned {
				return fmt.Sprintf("owned metric %q", ref.name)
			}
			return fmt.Sprintf("%s %q", res.param(sl), ref.name)
		}
		value := func(sl slot) (int64, bool) {
			ref := rc.metrics[sl]
			src := state
			if ref.owned {
				src = ownedMetrics
			}
			return res.value(src.GetPodContainerMetrics(), cfg.containerName, ref.name, rc.safetyMargin)
		}
		quantity := func(v int64) *resource.Quantity {
			q := resource.MustParse(fmt.Sprintf("%d%s", v, res.unit))
			return &q
		}

		target, found := value(targetSlot)
		if !found {
			warnings = append(warnings, fmt.Sprintf("%s not found in state", describe(targetSlot)))
			continue
		}
		rec := resourceRecommendation{Target: *quantity(target)}

		// The bounds are clamped so that lower <= target <= upper. A bound
		// whose metric has no data is left out (unbounded).
		lower, upper := "-", "-"
		if v, ok := value(lowerBoundSlot); ok {
			rec.Lower = quantity(min(v, target))
			lower = rec.Lower.String()
		} else {
			warnings = append(warnings, fmt.Sprintf("%s not found in state, no lower bound for %s", describe(lowerBoundSlot), res.name))
		}
		if v, ok := value(upperBoundSlot); ok {
			rec.Upper = quantity(max(v, target))
			upper = rec.Upper.String()
		} else {
			warnings = append(warnings, fmt.Sprintf("%s not found in state, no upper bound for %s", describe(upperBoundSlot), res.name))
		}
		requests[res.name] = rec.Target.String()
		recs[res.name] = rec
		summary = append(summary, fmt.Sprintf("%s: target %s [%s, %s]", res.name, rec.Target.String(), lower, upper))
	}

	// If no valid recommendations were generated, returning a recommendation with an error
	if len(requests) == 0 {
		warnings = append(warnings, "Unable to create recommendation as no value memory or cpu values were found")

		return pb.Recommendation_builder{
			Message: new(fmt.Sprintf("No Recommendations generated: %s", strings.Join(warnings, "; "))),
		}.Build()
	}

	// Without the pods' current requests, every pod would be resized.
	if len(workload.GetPods()) == 0 {
		return pb.Recommendation_builder{
			Message: new(fmt.Sprintf("%s; no pods reported for the workload yet", strings.Join(summary, "; "))),
		}.Build()
	}
	var containers []*pb.ContainerState
	var current []map[string]string
	for _, pod := range workload.GetPods() {
		idx := slices.IndexFunc(pod.GetContainers(), func(c *pb.ContainerState) bool { return c.GetName() == cfg.containerName })
		if idx >= 0 {
			containers = append(containers, pod.GetContainers()[idx])
			current = append(current, pod.GetContainers()[idx].GetRequests())
		}
	}
	if len(current) == 0 {
		return pb.Recommendation_builder{
			Message: new(fmt.Sprintf("%s; no pod of the workload has the container %q", strings.Join(summary, "; "), cfg.containerName)),
		}.Build()
	}

	// Every pod gets the same requests. Keep the pods' current requests while
	// they agree and don't need an update; otherwise move all pods to the
	// target.
	decision := "resizing to the target"
	if agreed, ok := commonRequests(current, recs); !ok {
		decision += fmt.Sprintf(": pods have different requests (%d pods)", len(current))
	} else if update, reason := needsUpdate(agreed, recs); update {
		decision += ": " + reason
	} else {
		decision = fmt.Sprintf("keeping the current requests: %s", reason)
		for name := range requests {
			requests[name] = agreed[name]
		}
	}

	// The limits keep the configured limit/request ratio, or the pods'
	// current one. Without either, the container gets no limit.
	limits := make(map[string]string, len(requests))
	for name, req := range requests {
		if lim, ok := limitFor(name, req, cfg.resources[name].limitRatio, containers); ok {
			limits[name] = lim
		}
	}

	msg := fmt.Sprintf("%s; %s", strings.Join(summary, "; "), decision)
	if len(warnings) > 0 {
		msg += fmt.Sprintf("; warnings: %s", strings.Join(warnings, "; "))
	}
	return pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{pb.ContainerResource_builder{
			ContainerName: new(cfg.containerName),
			Requests:      requests,
			Limits:        limits,
		}.Build()},
		Message: new(msg),
	}.Build()
}

// cpuMilliFor returns the recommended CPU, in millicores, for the max value of
// the metric across all pods: converted from fractional cores (e.g., 0.15) to
// millicores (e.g., 150m) with the safety margin, rounded up to the nearest
// whole millicore, and at least minCPUMilli.
func cpuMilliFor(podMetrics map[string]*pb.ContainerMetrics, containerName, metric string, safetyMargin float64) (int64, bool) {
	val, found := getMaxVal(podMetrics, containerName, metric)
	if !found {
		return 0, false
	}
	return max(minCPUMilli, int64(math.Ceil(val*safetyMargin*1000))), true
}

// memMiBFor returns the recommended memory, in MiB, for the max value of the
// metric across all pods: converted from bytes (e.g., 268435456) to MiB (e.g.,
// 256Mi) with the safety margin, rounded up to the nearest whole MiB, and at
// least minMEMMiB.
func memMiBFor(podMetrics map[string]*pb.ContainerMetrics, containerName, metric string, safetyMargin float64) (int64, bool) {
	val, found := getMaxVal(podMetrics, containerName, metric)
	if !found {
		return 0, false
	}
	return max(minMEMMiB, int64(math.Ceil(val*safetyMargin/1024/1024))), true
}

// getMaxVal returns the max value of the metric for the container across all
// pods.
func getMaxVal(podMetrics map[string]*pb.ContainerMetrics, containerName, metric string) (float64, bool) {
	var maxVal float64
	found := false

	for _, podMetric := range podMetrics {
		containerMetric, ok := podMetric.GetContainerMetrics()[containerName]
		if !ok || containerMetric == nil {
			continue
		}
		val, ok := containerMetric.GetValues()[metric]
		if ok {
			if !found || val > maxVal {
				maxVal = val
			}
			found = true
		}
	}
	return maxVal, found
}

type rawConfig struct {
	Container              string   `param:"container"`
	ControlledResources    []string `param:"controlledResources,optional,oneof=cpu|memory"`
	CPUMetric              string   `param:"cpuMetric,optional"`
	CPULowerBoundMetric    string   `param:"cpuLowerBoundMetric,optional"`
	CPUUpperBoundMetric    string   `param:"cpuUpperBoundMetric,optional"`
	MemoryMetric           string   `param:"memoryMetric,optional"`
	MemoryLowerBoundMetric string   `param:"memoryLowerBoundMetric,optional"`
	MemoryUpperBoundMetric string   `param:"memoryUpperBoundMetric,optional"`
	CPUSafetyMargin        float64  `param:"cpuSafetyMargin,optional,gt=0"`
	MemorySafetyMargin     float64  `param:"memorySafetyMargin,optional,gt=0"`
	CPULimitRatio          *big.Rat `param:"cpuLimitRatio,optional"`
	MemoryLimitRatio       *big.Rat `param:"memoryLimitRatio,optional"`
}

// parseConfig extracts and validates parameters from the recommender
// definition. It doesn't check the configured metrics against the policy; see
// OwnedMetrics.
func parseConfig(def *pb.RecommenderDefinition) (*config, error) {
	raw := rawConfig{
		CPUSafetyMargin:    defaultCPUSafetyMarginFloat,
		MemorySafetyMargin: defaultMemSafetyMarginFloat,
	}
	if err := params.Parse(&raw, def.GetParams()); err != nil {
		return nil, err
	}

	rawMetrics := map[string][numSlots]string{
		"cpu":    {targetSlot: raw.CPUMetric, lowerBoundSlot: raw.CPULowerBoundMetric, upperBoundSlot: raw.CPUUpperBoundMetric},
		"memory": {targetSlot: raw.MemoryMetric, lowerBoundSlot: raw.MemoryLowerBoundMetric, upperBoundSlot: raw.MemoryUpperBoundMetric},
	}
	userMetrics := make(map[string][numSlots]string, len(resources))
	for _, res := range resources {
		names := rawMetrics[res.name]
		if names[targetSlot] != "" || names[lowerBoundSlot] != "" || names[upperBoundSlot] != "" {
			userMetrics[res.name] = names
		}
	}

	controlled := make(map[string]bool, len(resources))
	if len(raw.ControlledResources) == 0 {
		for _, res := range resources {
			_, set := userMetrics[res.name]
			controlled[res.name] = set || len(userMetrics) == 0
		}
	} else {
		for _, name := range raw.ControlledResources {
			controlled[name] = true
		}
	}
	for _, res := range resources {
		if _, ok := userMetrics[res.name]; ok && !controlled[res.name] {
			return nil, fmt.Errorf("%s metric params are set, but %s is not in controlledResources", res.name, res.name)
		}
	}

	margins := map[string]float64{"cpu": raw.CPUSafetyMargin, "memory": raw.MemorySafetyMargin}
	ratios := map[string]*big.Rat{"cpu": raw.CPULimitRatio, "memory": raw.MemoryLimitRatio}

	cfg := &config{
		containerName: raw.Container,
		resources:     make(map[string]*resourceConfig, len(controlled)),
	}
	for _, res := range resources {
		ratio := ratios[res.name]
		if ratio != nil {
			ratioParam := res.name + "LimitRatio"
			if ratio.Cmp(big.NewRat(1, 1)) < 0 {
				return nil, fmt.Errorf("parameter %q: must be >= 1, got %q", ratioParam, def.GetParams()[ratioParam])
			}
			if !controlled[res.name] {
				return nil, fmt.Errorf("%s is set, but %s is not in controlledResources", ratioParam, res.name)
			}
		}
		if !controlled[res.name] {
			continue
		}
		rc := &resourceConfig{safetyMargin: margins[res.name], limitRatio: ratio}
		names := userMetrics[res.name]
		for sl := range numSlots {
			if names[sl] != "" {
				rc.metrics[sl] = metricRef{name: names[sl]}
			} else {
				rc.metrics[sl] = metricRef{name: res.ownedName(sl), owned: true}
			}
		}
		cfg.resources[res.name] = rc
	}
	return cfg, nil
}
