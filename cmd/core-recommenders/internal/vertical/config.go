// Package vertical provides shared configuration parsing, owned decaying
// distribution metric generation, resource sizing, and OOM memory floor
// computation for slice-based vertical recommenders (PerPodVertical and
// DaemonSet).
package vertical

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// Resource levels supported by vertical recommenders, configured via the
// "resourceLevel" parameter.
const (
	// LevelContainer sizes container resources per slice based on each
	// container's own slice decaying histogram.
	LevelContainer = "Container"
	// LevelPod sizes pod-level resources (pod.spec.resources) per slice based
	// on the slice decaying histogram of the pod's combined containers.
	LevelPod = "Pod"

	DefaultCPUMilliFloor   int64   = 10
	DefaultMemBytesFloor   int64   = 10 * 1024 * 1024 // 10Mi
	DefaultSafetyMargin    float64 = 1.15
	DefaultOOMBumpRatio    float64 = 1.2
	DefaultOOMMinBumpBytes int64   = 100 * 1024 * 1024 // 100Mi
	DefaultProvider                = "kubelet"
	DefaultHalfLife                = 24 * time.Hour
	DefaultPercentile              = "p90"
	DefaultCPUBucket               = "0.05" // 50m
	DefaultMemBucket               = "10Mi"
)

type resourceSpec struct {
	name          string
	metricKey     string
	percentileKey string
	halfLifeKey   string
	marginKey     string
	ratioKey      string
	defaultBucket string
}

var (
	resourceSpecs = []resourceSpec{
		{
			name:          "cpu",
			metricKey:     "cpuMetric",
			percentileKey: "cpuPercentile",
			halfLifeKey:   "cpuHalfLife",
			marginKey:     "cpuSafetyMargin",
			ratioKey:      "cpuLimitRatio",
			defaultBucket: DefaultCPUBucket,
		},
		{
			name:          "memory",
			metricKey:     "memoryMetric",
			percentileKey: "memoryPercentile",
			halfLifeKey:   "memoryHalfLife",
			marginKey:     "memorySafetyMargin",
			ratioKey:      "memoryLimitRatio",
			defaultBucket: DefaultMemBucket,
		},
	}

	allowedKeys = map[string]bool{
		"resourceLevel":       true,
		"containers":          true,
		"controlledResources": true,
		"cpuPercentile":       true,
		"memoryPercentile":    true,
		"cpuHalfLife":         true,
		"memoryHalfLife":      true,
		"cpuSafetyMargin":     true,
		"memorySafetyMargin":  true,
		"cpuLimitRatio":       true,
		"memoryLimitRatio":    true,
		"minCpu":              true,
		"maxCpu":              true,
		"minMemory":           true,
		"maxMemory":           true,
		"oomBumpUpRatio":      true,
		"oomMinBumpUp":        true,
	}

	customMetricKeys = map[string]bool{
		"cpuMetric":    true,
		"memoryMetric": true,
	}
)

type resourceConfig struct {
	customMetric string
	metricParam  string
	percentile   string
	halfLife     time.Duration
	safetyMargin float64
	limitRatio   float64
}

// ParseOptions controls optional recommender-specific parameter capabilities.
type ParseOptions struct {
	// AllowLabelKey permits configuring the "labelKey" parameter to choose the
	// slice label (used by PerPodVertical; disallowed on DaemonSet).
	AllowLabelKey bool
	// AllowCustomMetrics permits configuring "cpuMetric" and "memoryMetric" to
	// reference policy-wide DecayingDistribution metrics (used by
	// PerPodVertical; disallowed on DaemonSet).
	AllowCustomMetrics bool
}

// Config holds validated parameters for a slice-based vertical recommender.
type Config struct {
	controlled      map[string]bool
	resources       map[string]*resourceConfig
	resourceLevel   string
	containers      map[string]bool // empty for LevelContainer means all containers
	labelKey        string
	minCPU          int64 // milliCPU
	maxCPU          int64 // milliCPU
	minMemory       int64 // bytes
	maxMemory       int64 // bytes
	oomBumpRatio    float64
	oomMinBumpBytes int64
}

// LabelKey returns the explicitly configured slice label key, or "" when unset.
func (c *Config) LabelKey() string {
	return c.labelKey
}

// ParseConfig parses and validates strict camelCase vertical recommender
// parameters from def. It rejects unknown parameter keys (allowing "labelKey"
// only when opts.AllowLabelKey is true and "cpuMetric"/"memoryMetric" only
// when opts.AllowCustomMetrics is true), allows omitting "containers" at
// LevelContainer (sizing all regular containers independently), and verifies
// resource-specific metrics, histogram knobs, margins, ratios, bounds, and OOM
// knobs match controlledResources.
func ParseConfig(def *pb.RecommenderDefinition, opts ParseOptions) (*Config, error) {
	params := def.GetParams()

	// Reject unknown keys deterministically so typos fail fast.
	var unknown []string
	for k := range params {
		if allowedKeys[k] ||
			(opts.AllowLabelKey && k == "labelKey") ||
			(opts.AllowCustomMetrics && customMetricKeys[k]) {
			continue
		}
		unknown = append(unknown, k)
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return nil, fmt.Errorf("unknown parameter %q", unknown[0])
	}

	var labelKey string
	if opts.AllowLabelKey {
		labelKey = strings.TrimSpace(params["labelKey"])
		if labelKey == label.Container {
			return nil, fmt.Errorf("labelKey %q is reserved for container identity", label.Container)
		}
	}

	resourceLevel := strings.TrimSpace(params["resourceLevel"])
	if resourceLevel == "" {
		resourceLevel = LevelContainer
	}
	containersRaw := strings.TrimSpace(params["containers"])
	var containers map[string]bool
	switch resourceLevel {
	case LevelContainer:
		if containersRaw != "" {
			var err error
			containers, err = parseContainerList(containersRaw)
			if err != nil {
				return nil, err
			}
		}
	case LevelPod:
		if containersRaw != "" {
			return nil, fmt.Errorf("containers param is not allowed with resourceLevel %q", LevelPod)
		}
	default:
		return nil, fmt.Errorf("invalid resourceLevel %q: must be %q or %q", resourceLevel, LevelContainer, LevelPod)
	}

	userMetrics := make(map[string]struct{ name, param string })
	if opts.AllowCustomMetrics {
		for _, spec := range resourceSpecs {
			if val := strings.TrimSpace(params[spec.metricKey]); val != "" {
				userMetrics[spec.name] = struct{ name, param string }{val, spec.metricKey}
			}
		}
	}

	controlled, err := parseControlledResources(strings.TrimSpace(params["controlledResources"]), userMetrics)
	if err != nil {
		return nil, err
	}
	for _, spec := range resourceSpecs {
		if um, ok := userMetrics[spec.name]; ok && !controlled[spec.name] {
			return nil, fmt.Errorf("%s is set, but %s is not in controlledResources", um.param, spec.name)
		}
	}

	resConfigs := make(map[string]*resourceConfig, len(resourceSpecs))
	for _, spec := range resourceSpecs {
		um := userMetrics[spec.name]

		percentile := DefaultPercentile
		if pVal := strings.TrimSpace(params[spec.percentileKey]); pVal != "" {
			if !controlled[spec.name] {
				return nil, fmt.Errorf("%s is set, but %s is not in controlledResources", spec.percentileKey, spec.name)
			}
			if um.name != "" {
				return nil, fmt.Errorf("%s cannot be set when %s is configured", spec.percentileKey, um.param)
			}
			percentile, err = parsePercentile(pVal, spec.percentileKey)
			if err != nil {
				return nil, err
			}
		}

		halfLife := DefaultHalfLife
		if hlVal := strings.TrimSpace(params[spec.halfLifeKey]); hlVal != "" {
			if !controlled[spec.name] {
				return nil, fmt.Errorf("%s is set, but %s is not in controlledResources", spec.halfLifeKey, spec.name)
			}
			if um.name != "" {
				return nil, fmt.Errorf("%s cannot be set when %s is configured", spec.halfLifeKey, um.param)
			}
			halfLife, err = parsePositiveDuration(hlVal, spec.halfLifeKey)
			if err != nil {
				return nil, err
			}
		}

		margin := DefaultSafetyMargin
		if smVal := strings.TrimSpace(params[spec.marginKey]); smVal != "" {
			if !controlled[spec.name] {
				return nil, fmt.Errorf("%s is set, but %s is not in controlledResources", spec.marginKey, spec.name)
			}
			margin, err = parsePositiveFloat(smVal, spec.marginKey)
			if err != nil {
				return nil, err
			}
		}
		limitRatio := 0.0
		if lrVal := strings.TrimSpace(params[spec.ratioKey]); lrVal != "" {
			if !controlled[spec.name] {
				return nil, fmt.Errorf("%s is set, but %s is not in controlledResources", spec.ratioKey, spec.name)
			}
			limitRatio, err = parseRatioAtLeastOne(lrVal, spec.ratioKey)
			if err != nil {
				return nil, err
			}
		}
		if !controlled[spec.name] {
			continue
		}
		resConfigs[spec.name] = &resourceConfig{
			customMetric: um.name,
			metricParam:  um.param,
			percentile:   percentile,
			halfLife:     halfLife,
			safetyMargin: margin,
			limitRatio:   limitRatio,
		}
	}

	cfg := &Config{
		controlled:      controlled,
		resources:       resConfigs,
		resourceLevel:   resourceLevel,
		containers:      containers,
		labelKey:        labelKey,
		minCPU:          DefaultCPUMilliFloor,
		minMemory:       DefaultMemBytesFloor,
		oomBumpRatio:    DefaultOOMBumpRatio,
		oomMinBumpBytes: DefaultOOMMinBumpBytes,
	}

	if val := strings.TrimSpace(params["oomBumpUpRatio"]); val != "" {
		if !controlled["memory"] {
			return nil, errors.New("oomBumpUpRatio is set, but memory is not in controlledResources")
		}
		cfg.oomBumpRatio, err = parseRatioAtLeastOne(val, "oomBumpUpRatio")
		if err != nil {
			return nil, err
		}
	}
	if val := strings.TrimSpace(params["oomMinBumpUp"]); val != "" {
		if !controlled["memory"] {
			return nil, errors.New("oomMinBumpUp is set, but memory is not in controlledResources")
		}
		cfg.oomMinBumpBytes, err = parseNonNegativeBytes(val, "oomMinBumpUp")
		if err != nil {
			return nil, err
		}
	}

	if val := strings.TrimSpace(params["minCpu"]); val != "" {
		if !controlled["cpu"] {
			return nil, errors.New("minCpu is set, but cpu is not in controlledResources")
		}
		cfg.minCPU, err = parseNonNegativeMilli(val, "minCpu")
		if err != nil {
			return nil, err
		}
	}
	if val := strings.TrimSpace(params["maxCpu"]); val != "" {
		if !controlled["cpu"] {
			return nil, errors.New("maxCpu is set, but cpu is not in controlledResources")
		}
		cfg.maxCPU, err = parsePositiveMilli(val, "maxCpu")
		if err != nil {
			return nil, err
		}
	}
	if cfg.maxCPU > 0 && cfg.minCPU > cfg.maxCPU {
		return nil, fmt.Errorf("minCpu (%dm) must be <= maxCpu (%dm)", cfg.minCPU, cfg.maxCPU)
	}

	if val := strings.TrimSpace(params["minMemory"]); val != "" {
		if !controlled["memory"] {
			return nil, errors.New("minMemory is set, but memory is not in controlledResources")
		}
		cfg.minMemory, err = parseNonNegativeBytes(val, "minMemory")
		if err != nil {
			return nil, err
		}
	}
	if val := strings.TrimSpace(params["maxMemory"]); val != "" {
		if !controlled["memory"] {
			return nil, errors.New("maxMemory is set, but memory is not in controlledResources")
		}
		cfg.maxMemory, err = parsePositiveBytes(val, "maxMemory")
		if err != nil {
			return nil, err
		}
	}
	if cfg.maxMemory > 0 && cfg.minMemory > cfg.maxMemory {
		return nil, fmt.Errorf("minMemory (%d) must be <= maxMemory (%d)", cfg.minMemory, cfg.maxMemory)
	}

	return cfg, nil
}

func parseContainerList(raw string) (map[string]bool, error) {
	parts := strings.Split(raw, ",")
	out := make(map[string]bool, len(parts))
	for _, p := range parts {
		name := strings.TrimSpace(p)
		if name == "" {
			return nil, fmt.Errorf("invalid containers %q: contains empty container name", raw)
		}
		out[name] = true
	}
	return out, nil
}

func parsePercentile(val, name string) (string, error) {
	if len(val) < 2 || val[0] != 'p' || !isPlainDecimal(val[1:]) {
		return "", fmt.Errorf("invalid %s %q: must be between p0 and p100 (e.g. p90, p95, p99)", name, val)
	}
	num, err := strconv.ParseFloat(val[1:], 64)
	if err != nil || math.IsNaN(num) || math.IsInf(num, 0) || num < 0 || num > 100 {
		return "", fmt.Errorf("invalid %s %q: must be between p0 and p100 (e.g. p90, p95, p99)", name, val)
	}
	return val, nil
}

// isPlainDecimal reports whether s is a non-empty unsigned decimal literal
// matching ^[0-9]+(\.[0-9]+)?$.
func isPlainDecimal(s string) bool {
	if len(s) == 0 || s[0] < '0' || s[0] > '9' || s[len(s)-1] == '.' {
		return false
	}
	seenDot := false
	for i := range len(s) {
		c := s[i]
		if c == '.' {
			if seenDot {
				return false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func parsePositiveDuration(val, name string) (time.Duration, error) {
	d, err := time.ParseDuration(val)
	if err != nil {
		return 0, fmt.Errorf("invalid %s duration: %w", name, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s must be > 0", name)
	}
	return d, nil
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

func parseRatioAtLeastOne(val, name string) (float64, error) {
	v, err := strconv.ParseFloat(val, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid %s format", name)
	}
	if v < 1 {
		return 0, fmt.Errorf("%s must be >= 1", name)
	}
	return v, nil
}

func parseNonNegativeMilli(val, name string) (int64, error) {
	q, err := resource.ParseQuantity(val)
	if err != nil {
		return 0, fmt.Errorf("invalid %s quantity: %w", name, err)
	}
	if q.Sign() < 0 {
		return 0, fmt.Errorf("%s must be >= 0", name)
	}
	return q.MilliValue(), nil
}

func parsePositiveMilli(val, name string) (int64, error) {
	q, err := resource.ParseQuantity(val)
	if err != nil {
		return 0, fmt.Errorf("invalid %s quantity: %w", name, err)
	}
	if q.MilliValue() <= 0 {
		return 0, fmt.Errorf("%s must be > 0", name)
	}
	return q.MilliValue(), nil
}

func parseNonNegativeBytes(val, name string) (int64, error) {
	q, err := resource.ParseQuantity(val)
	if err != nil {
		return 0, fmt.Errorf("invalid %s quantity: %w", name, err)
	}
	if q.Sign() < 0 {
		return 0, fmt.Errorf("%s must be >= 0", name)
	}
	return q.Value(), nil
}

func parsePositiveBytes(val, name string) (int64, error) {
	q, err := resource.ParseQuantity(val)
	if err != nil {
		return 0, fmt.Errorf("invalid %s quantity: %w", name, err)
	}
	if q.Value() <= 0 {
		return 0, fmt.Errorf("%s must be > 0", name)
	}
	return q.Value(), nil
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
			return nil, fmt.Errorf("invalid controlledResources %q: %q is not one of cpu, memory", param, name)
		}
		controlled[name] = true
	}
	return controlled, nil
}
