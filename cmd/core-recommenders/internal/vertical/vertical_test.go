package vertical

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

func TestParseConfigValidation(t *testing.T) {
	tests := []struct {
		name    string
		params  map[string]string
		opts    ParseOptions
		wantErr string
	}{
		{
			name:   "empty_params_valid_for_all_containers",
			params: nil,
		},
		{
			name:   "single_and_multi_containers_valid",
			params: map[string]string{"containers": "agent, sidecar", "cpuSafetyMargin": "1.2", "memoryLimitRatio": "1.25"},
		},
		{
			name: "histogram_params_valid",
			params: map[string]string{
				"cpuPercentile":    "p95",
				"memoryPercentile": "p99.5",
				"cpuHalfLife":      "12h",
				"memoryHalfLife":   "48h",
			},
		},
		{
			name: "percentile_boundaries_p0_and_p100_valid",
			params: map[string]string{
				"cpuPercentile":    "p0",
				"memoryPercentile": "p100",
			},
		},
		{
			name: "max_below_default_floor_allowed_with_explicit_lower_min",
			params: map[string]string{
				"minCpu":    "0",
				"maxCpu":    "5m",
				"minMemory": "1Mi",
				"maxMemory": "4Mi",
			},
		},
		{
			name:   "labelKey_allowed_when_enabled",
			params: map[string]string{"labelKey": "gpu-tier"},
			opts:   ParseOptions{AllowLabelKey: true},
		},
		{
			name:    "labelKey_rejected_when_disabled",
			params:  map[string]string{"labelKey": "gpu-tier"},
			wantErr: `unknown parameter "labelKey"`,
		},
		{
			name:    "reserved_container_labelKey_rejected_when_enabled",
			params:  map[string]string{"labelKey": label.Container},
			opts:    ParseOptions{AllowLabelKey: true},
			wantErr: `labelKey "xas.dev/container" is reserved`,
		},
		{
			name:    "cpuMetric_rejected_when_custom_metrics_disabled",
			params:  map[string]string{"cpuMetric": "custom_cpu"},
			wantErr: `unknown parameter "cpuMetric"`,
		},
		{
			name:    "memoryMetric_rejected_when_custom_metrics_disabled",
			params:  map[string]string{"memoryMetric": "custom_mem"},
			wantErr: `unknown parameter "memoryMetric"`,
		},
		{
			name:   "custom_metric_allowed_when_enabled",
			params: map[string]string{"cpuMetric": "custom_cpu"},
			opts:   ParseOptions{AllowCustomMetrics: true},
		},
		{
			name:   "resource_specific_histogram_param_allowed_on_other_default_resource",
			params: map[string]string{"controlledResources": "cpu,memory", "cpuMetric": "custom_cpu", "memoryPercentile": "p99", "memoryHalfLife": "48h"},
			opts:   ParseOptions{AllowCustomMetrics: true},
		},
		{
			name:    "shared_shorthand_params_rejected",
			params:  map[string]string{"safetyMargin": "1.2"},
			wantErr: `unknown parameter "safetyMargin"`,
		},
		{
			name:    "shared_limitRatio_rejected",
			params:  map[string]string{"limitRatio": "1.5"},
			wantErr: `unknown parameter "limitRatio"`,
		},
		{
			name:    "shared_percentile_rejected",
			params:  map[string]string{"percentile": "p95"},
			wantErr: `unknown parameter "percentile"`,
		},
		{
			name:    "shared_halfLife_rejected",
			params:  map[string]string{"halfLife": "12h"},
			wantErr: `unknown parameter "halfLife"`,
		},
		{
			name:    "resource_percentile_rejected_with_custom_metric",
			params:  map[string]string{"cpuMetric": "custom_cpu", "cpuPercentile": "p95"},
			opts:    ParseOptions{AllowCustomMetrics: true},
			wantErr: "cpuPercentile cannot be set when cpuMetric is configured",
		},
		{
			name:    "resource_halfLife_rejected_with_custom_metric",
			params:  map[string]string{"memoryMetric": "custom_mem", "memoryHalfLife": "12h"},
			opts:    ParseOptions{AllowCustomMetrics: true},
			wantErr: "memoryHalfLife cannot be set when memoryMetric is configured",
		},
		{
			name:    "unknown_param_rejected",
			params:  map[string]string{"maxCPU": "2"},
			wantErr: `unknown parameter "maxCPU"`,
		},
		{
			name:    "kebab_case_rejected",
			params:  map[string]string{"controlled-resources": "cpu"},
			wantErr: `unknown parameter "controlled-resources"`,
		},
		{
			name:    "snake_case_rejected",
			params:  map[string]string{"min_cpu": "100m"},
			wantErr: `unknown parameter "min_cpu"`,
		},
		{
			name:    "legacy_metric_rejected",
			params:  map[string]string{"metric": "cpu"},
			wantErr: `unknown parameter "metric"`,
		},
		{
			name:    "singular_container_rejected",
			params:  map[string]string{"container": "app"},
			wantErr: `unknown parameter "container"`,
		},
		{
			name:    "empty_element_in_containers_rejected",
			params:  map[string]string{"containers": "agent,"},
			wantErr: "contains empty container name",
		},
		{
			name:    "containers_forbidden_at_pod_level",
			params:  map[string]string{"resourceLevel": "Pod", "containers": "agent"},
			wantErr: `containers param is not allowed with resourceLevel "Pod"`,
		},
		{
			name:    "invalid_resource_level",
			params:  map[string]string{"resourceLevel": "Node"},
			wantErr: `invalid resourceLevel "Node"`,
		},
		{
			name:    "invalid_controlled_resources",
			params:  map[string]string{"controlledResources": "cpu,ephemeral-storage"},
			wantErr: "is not one of cpu, memory",
		},
		{
			name:    "uncontrolled_cpu_metric_rejected",
			params:  map[string]string{"controlledResources": "memory", "cpuMetric": "custom_cpu"},
			opts:    ParseOptions{AllowCustomMetrics: true},
			wantErr: "cpuMetric is set, but cpu is not in controlledResources",
		},
		{
			name:    "uncontrolled_memory_metric_rejected",
			params:  map[string]string{"controlledResources": "cpu", "memoryMetric": "custom_mem"},
			opts:    ParseOptions{AllowCustomMetrics: true},
			wantErr: "memoryMetric is set, but memory is not in controlledResources",
		},
		{
			name:    "implicit_controlled_resources_rejects_uncontrolled_memory_param",
			params:  map[string]string{"cpuMetric": "custom_cpu", "memorySafetyMargin": "1.2"},
			opts:    ParseOptions{AllowCustomMetrics: true},
			wantErr: "memorySafetyMargin is set, but memory is not in controlledResources",
		},
		{
			name:    "uncontrolled_cpu_percentile_rejected",
			params:  map[string]string{"controlledResources": "memory", "cpuPercentile": "p95"},
			wantErr: "cpuPercentile is set, but cpu is not in controlledResources",
		},
		{
			name:    "uncontrolled_memory_halfLife_rejected",
			params:  map[string]string{"controlledResources": "cpu", "memoryHalfLife": "48h"},
			wantErr: "memoryHalfLife is set, but memory is not in controlledResources",
		},
		{
			name:    "invalid_percentile_missing_p",
			params:  map[string]string{"cpuPercentile": "95"},
			wantErr: `invalid cpuPercentile "95"`,
		},
		{
			name:    "invalid_percentile_uppercase_p",
			params:  map[string]string{"cpuPercentile": "P95"},
			wantErr: `invalid cpuPercentile "P95"`,
		},
		{
			name:    "invalid_percentile_over_100",
			params:  map[string]string{"cpuPercentile": "p101"},
			wantErr: `invalid cpuPercentile "p101"`,
		},
		{
			name:    "invalid_percentile_negative",
			params:  map[string]string{"memoryPercentile": "p-5"},
			wantErr: `invalid memoryPercentile "p-5"`,
		},
		{
			name:    "invalid_percentile_underscore",
			params:  map[string]string{"cpuPercentile": "p9_0"},
			wantErr: `invalid cpuPercentile "p9_0"`,
		},
		{
			name:    "invalid_percentile_scientific",
			params:  map[string]string{"cpuPercentile": "p1e1"},
			wantErr: `invalid cpuPercentile "p1e1"`,
		},
		{
			name:    "invalid_percentile_hex_float",
			params:  map[string]string{"cpuPercentile": "p0x1p4"},
			wantErr: `invalid cpuPercentile "p0x1p4"`,
		},
		{
			name:    "invalid_percentile_trailing_dot",
			params:  map[string]string{"cpuPercentile": "p90."},
			wantErr: `invalid cpuPercentile "p90."`,
		},
		{
			name:    "invalid_percentile_leading_dot",
			params:  map[string]string{"cpuPercentile": "p.5"},
			wantErr: `invalid cpuPercentile "p.5"`,
		},
		{
			name:    "invalid_percentile_multiple_dots",
			params:  map[string]string{"cpuPercentile": "p9.9.9"},
			wantErr: `invalid cpuPercentile "p9.9.9"`,
		},
		{
			name:    "invalid_halfLife_format",
			params:  map[string]string{"cpuHalfLife": "7d"},
			wantErr: "invalid cpuHalfLife duration",
		},
		{
			name:    "zero_halfLife_rejected",
			params:  map[string]string{"cpuHalfLife": "0s"},
			wantErr: "cpuHalfLife must be > 0",
		},
		{
			name:    "negative_halfLife_rejected",
			params:  map[string]string{"memoryHalfLife": "-1h"},
			wantErr: "memoryHalfLife must be > 0",
		},
		{
			name:    "uncontrolled_cpu_limit_ratio_rejected",
			params:  map[string]string{"controlledResources": "memory", "cpuLimitRatio": "1.5"},
			wantErr: "cpuLimitRatio is set, but cpu is not in controlledResources",
		},
		{
			name:    "uncontrolled_memory_limit_ratio_rejected",
			params:  map[string]string{"controlledResources": "cpu", "memoryLimitRatio": "1.5"},
			wantErr: "memoryLimitRatio is set, but memory is not in controlledResources",
		},
		{
			name:    "uncontrolled_memory_margin_rejected",
			params:  map[string]string{"controlledResources": "cpu", "memorySafetyMargin": "1.2"},
			wantErr: "memorySafetyMargin is set, but memory is not in controlledResources",
		},
		{
			name:    "uncontrolled_cpu_bound_rejected",
			params:  map[string]string{"controlledResources": "memory", "minCpu": "100m"},
			wantErr: "minCpu is set, but cpu is not in controlledResources",
		},
		{
			name:    "uncontrolled_oom_bump_rejected",
			params:  map[string]string{"controlledResources": "cpu", "oomBumpUpRatio": "1.5"},
			wantErr: "oomBumpUpRatio is set, but memory is not in controlledResources",
		},
		{
			name:    "uncontrolled_oom_min_bump_rejected",
			params:  map[string]string{"controlledResources": "cpu", "oomMinBumpUp": "50Mi"},
			wantErr: "oomMinBumpUp is set, but memory is not in controlledResources",
		},
		{
			name:    "cpu_safety_margin_non_positive_rejected",
			params:  map[string]string{"cpuSafetyMargin": "0"},
			wantErr: "cpuSafetyMargin must be > 0",
		},
		{
			name:    "cpu_limit_ratio_below_1_rejected",
			params:  map[string]string{"cpuLimitRatio": "0.5"},
			wantErr: "cpuLimitRatio must be >= 1",
		},
		{
			name:    "negative_min_cpu",
			params:  map[string]string{"minCpu": "-100m"},
			wantErr: "minCpu must be >= 0",
		},
		{
			name:    "zero_max_cpu",
			params:  map[string]string{"maxCpu": "0"},
			wantErr: "maxCpu must be > 0",
		},
		{
			name:    "min_cpu_exceeds_max_cpu_rejected",
			params:  map[string]string{"minCpu": "500m", "maxCpu": "100m"},
			wantErr: "minCpu (500m) must be <= maxCpu (100m)",
		},
		{
			name:    "max_cpu_below_default_floor_rejected",
			params:  map[string]string{"maxCpu": "5m"},
			wantErr: "minCpu (10m) must be <= maxCpu (5m)",
		},
		{
			name:    "negative_min_memory",
			params:  map[string]string{"minMemory": "-10Mi"},
			wantErr: "minMemory must be >= 0",
		},
		{
			name:    "zero_max_memory",
			params:  map[string]string{"maxMemory": "0"},
			wantErr: "maxMemory must be > 0",
		},
		{
			name:    "min_memory_exceeds_max_memory",
			params:  map[string]string{"minMemory": "512Mi", "maxMemory": "256Mi"},
			wantErr: "must be <= maxMemory",
		},
		{
			name:    "max_memory_below_default_floor_rejected",
			params:  map[string]string{"maxMemory": "4Mi"},
			wantErr: "must be <= maxMemory",
		},
		{
			name:    "oom_ratio_below_1",
			params:  map[string]string{"oomBumpUpRatio": "0.9"},
			wantErr: "oomBumpUpRatio must be >= 1",
		},
		{
			name:    "oom_min_bump_negative",
			params:  map[string]string{"oomMinBumpUp": "-1Mi"},
			wantErr: "oomMinBumpUp must be >= 0",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ParseConfig(pb.RecommenderDefinition_builder{Params: tc.params}.Build(), tc.opts)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("ParseConfig() error = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseConfig() unexpected error: %v", err)
			}
			if cfg == nil {
				t.Fatalf("ParseConfig() returned nil config")
			}
		})
	}
}

func TestOwnedMetricsPodLevelHostnameWithHistogramParams(t *testing.T) {
	cfg, err := ParseConfig(pb.RecommenderDefinition_builder{
		Params: map[string]string{
			"resourceLevel":       LevelPod,
			"controlledResources": "memory",
			"memoryPercentile":    "p99",
			"memoryHalfLife":      "48h",
		},
	}.Build(), ParseOptions{})
	if err != nil {
		t.Fatalf("ParseConfig() error = %v", err)
	}

	got, err := OwnedMetrics(cfg, nil, label.Hostname)
	if err != nil {
		t.Fatalf("OwnedMetrics() error = %v", err)
	}

	want := []*pb.MetricDefinition{
		pb.MetricDefinition_builder{
			Name:        new("memory"),
			Provider:    new(DefaultProvider),
			Params:      map[string]string{"type": "memory", "nodeLabel": label.Hostname},
			Label:       pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build(),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(10Mi,p99)"),
					Window: durationpb.New(48 * time.Hour),
				}.Build(),
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{
						Label: new(label.Container),
						Op:    new("Sum"),
					}.Build(),
				},
			}.Build(),
		}.Build(),
	}
	if diff := cmp.Diff(want, got, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("OwnedMetrics() mismatch (-want +got):\n%s", diff)
	}
}

func TestRecommendIgnoresNonFiniteAndNegativeSamples(t *testing.T) {
	cfg, err := ParseConfig(pb.RecommenderDefinition_builder{
		Params: map[string]string{
			"controlledResources": "cpu",
			"cpuSafetyMargin":     "1",
			"containers":          "app",
		},
	}.Build(), ParseOptions{})
	if err != nil {
		t.Fatalf("ParseConfig() error = %v", err)
	}

	metric := func(node string, v float64) *pb.LabelledControlMetrics {
		return pb.LabelledControlMetrics_builder{
			Name:  new("cpu"),
			Value: new(v),
			Labels: []*pb.MetricLabel{
				pb.MetricLabel_builder{Key: new(label.Hostname), Value: new(node)}.Build(),
				pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
			},
		}.Build()
	}

	owned := pb.ControlMetrics_builder{
		LabelledMetrics: []*pb.LabelledControlMetrics{
			metric("node-nan", math.NaN()),
			metric("node-inf", math.Inf(1)),
			metric("node-neg", -0.5),
			metric("node-ok", 0.25),
		},
	}.Build()

	got := Recommend(cfg, nil, owned, nil, nil, label.Hostname)
	if len(got.GetLabelledContainerResources()) != 1 {
		t.Fatalf("LabelledContainerResources len = %d, want 1: %v", len(got.GetLabelledContainerResources()), got.GetLabelledContainerResources())
	}
	lcr := got.GetLabelledContainerResources()[0]
	if lcr.GetLabel().GetValue() != "node-ok" || lcr.GetContainerResources().GetRequests()["cpu"] != "250m" {
		t.Errorf("LabelledContainerResource = %v, want node-ok with 250m CPU", lcr)
	}
}

func TestRecommendDefaultMetricsIgnorePolicyWideState(t *testing.T) {
	metric := func(name, node string, v float64) *pb.LabelledControlMetrics {
		return pb.LabelledControlMetrics_builder{
			Name:  new(name),
			Value: new(v),
			Labels: []*pb.MetricLabel{
				pb.MetricLabel_builder{Key: new(label.Hostname), Value: new(node)}.Build(),
				pb.MetricLabel_builder{Key: new(label.Container), Value: new("agent")}.Build(),
			},
		}.Build()
	}

	// Policy-wide state contains unrelated "cpu" and "memory" gauges (e.g.
	// utilization metrics defined for another recommender).
	policyState := pb.ControlMetrics_builder{
		LabelledMetrics: []*pb.LabelledControlMetrics{
			metric("cpu", "node-1", 0.75),
			metric("memory", "node-1", 0.50),
			metric("custom_cpu", "node-1", 0.40),
		},
	}.Build()

	t.Run("default_owned_metrics_do_not_fall_back_to_policy_state", func(t *testing.T) {
		cfg, err := ParseConfig(pb.RecommenderDefinition_builder{
			Params: map[string]string{"containers": "agent"},
		}.Build(), ParseOptions{})
		if err != nil {
			t.Fatalf("ParseConfig() error = %v", err)
		}
		got := Recommend(cfg, policyState, nil, nil, nil, label.Hostname)
		if got.GetMessage() != "no slice control metrics available" {
			t.Errorf("Recommend() = %v, want no slice control metrics available", got)
		}
	})

	t.Run("custom_metric_reads_from_policy_state_when_owned_empty", func(t *testing.T) {
		cfg, err := ParseConfig(pb.RecommenderDefinition_builder{
			Params: map[string]string{
				"containers":          "agent",
				"controlledResources": "cpu",
				"cpuMetric":           "custom_cpu",
				"cpuSafetyMargin":     "1",
			},
		}.Build(), ParseOptions{AllowCustomMetrics: true})
		if err != nil {
			t.Fatalf("ParseConfig() error = %v", err)
		}
		got := Recommend(cfg, policyState, nil, nil, nil, label.Hostname)
		if len(got.GetLabelledContainerResources()) != 1 || got.GetLabelledContainerResources()[0].GetContainerResources().GetRequests()["cpu"] != "400m" {
			t.Errorf("Recommend() = %v, want node-1 with 400m CPU", got)
		}
	})
}

func TestRecommendOverflowSaturation(t *testing.T) {
	metric := func(name, node string, v float64) *pb.LabelledControlMetrics {
		return pb.LabelledControlMetrics_builder{
			Name:  new(name),
			Value: new(v),
			Labels: []*pb.MetricLabel{
				pb.MetricLabel_builder{Key: new(label.Hostname), Value: new(node)}.Build(),
				pb.MetricLabel_builder{Key: new(label.Container), Value: new("agent")}.Build(),
			},
		}.Build()
	}

	owned := pb.ControlMetrics_builder{
		LabelledMetrics: []*pb.LabelledControlMetrics{
			metric("cpu", "node-1", 1e300),
			metric("memory", "node-1", 1e300),
		},
	}.Build()

	t.Run("clamped_to_max_bounds_instead_of_wrapping_to_floor", func(t *testing.T) {
		cfg, err := ParseConfig(pb.RecommenderDefinition_builder{
			Params: map[string]string{
				"containers":       "agent",
				"maxCpu":           "4",
				"maxMemory":        "8Gi",
				"cpuLimitRatio":    "1.5",
				"memoryLimitRatio": "1.5",
			},
		}.Build(), ParseOptions{})
		if err != nil {
			t.Fatalf("ParseConfig() error = %v", err)
		}
		got := Recommend(cfg, nil, owned, nil, nil, label.Hostname)
		res := got.GetLabelledContainerResources()[0].GetContainerResources()
		if res.GetRequests()["cpu"] != "4000m" || res.GetLimits()["cpu"] != "6000m" {
			t.Errorf("Overflow CPU req/lim = (%q, %q), want (4000m, 6000m)", res.GetRequests()["cpu"], res.GetLimits()["cpu"])
		}
		if res.GetRequests()["memory"] != "8589934592" || res.GetLimits()["memory"] != "12884901888" {
			t.Errorf("Overflow memory req/lim = (%q, %q), want (8589934592, 12884901888)", res.GetRequests()["memory"], res.GetLimits()["memory"])
		}
	})

	t.Run("unbounded_overflow_saturates_to_positive_max_int64", func(t *testing.T) {
		cfg, err := ParseConfig(pb.RecommenderDefinition_builder{
			Params: map[string]string{
				"containers":       "agent",
				"cpuLimitRatio":    "2",
				"memoryLimitRatio": "2",
			},
		}.Build(), ParseOptions{})
		if err != nil {
			t.Fatalf("ParseConfig() error = %v", err)
		}
		got := Recommend(cfg, nil, owned, nil, nil, label.Hostname)
		res := got.GetLabelledContainerResources()[0].GetContainerResources()
		for _, field := range []string{res.GetRequests()["cpu"], res.GetLimits()["cpu"], res.GetRequests()["memory"], res.GetLimits()["memory"]} {
			if strings.HasPrefix(field, "-") {
				t.Errorf("Overflow resource wrapped negative: %q", field)
			}
		}
		if res.GetRequests()["cpu"] != "9223372036854775807m" || res.GetLimits()["cpu"] != "9223372036854775807m" {
			t.Errorf("Unbounded overflow CPU = (%q, %q), want MaxInt64", res.GetRequests()["cpu"], res.GetLimits()["cpu"])
		}
		if res.GetRequests()["memory"] != "9223372036854775807" || res.GetLimits()["memory"] != "9223372036854775807" {
			t.Errorf("Unbounded overflow memory = (%q, %q), want MaxInt64", res.GetRequests()["memory"], res.GetLimits()["memory"])
		}
	})
}

func TestRecommendExplicitZeroMinFloorOverridesDefaults(t *testing.T) {
	metric := func(name, node string, v float64) *pb.LabelledControlMetrics {
		return pb.LabelledControlMetrics_builder{
			Name:  new(name),
			Value: new(v),
			Labels: []*pb.MetricLabel{
				pb.MetricLabel_builder{Key: new(label.Hostname), Value: new(node)}.Build(),
				pb.MetricLabel_builder{Key: new(label.Container), Value: new("agent")}.Build(),
			},
		}.Build()
	}

	owned := pb.ControlMetrics_builder{
		LabelledMetrics: []*pb.LabelledControlMetrics{
			metric("cpu", "node-1", 0.002),
			metric("memory", "node-1", 4096),
		},
	}.Build()

	cfg, err := ParseConfig(pb.RecommenderDefinition_builder{
		Params: map[string]string{
			"cpuSafetyMargin":    "1",
			"memorySafetyMargin": "1",
			"minCpu":             "0",
			"minMemory":          "0",
		},
	}.Build(), ParseOptions{})
	if err != nil {
		t.Fatalf("ParseConfig() error = %v", err)
	}
	got := Recommend(cfg, nil, owned, nil, nil, label.Hostname)
	res := got.GetLabelledContainerResources()[0].GetContainerResources()
	if res.GetRequests()["cpu"] != "2m" || res.GetRequests()["memory"] != "4096" {
		t.Errorf("Explicit zero floors = (%q, %q), want (2m, 4096)", res.GetRequests()["cpu"], res.GetRequests()["memory"])
	}
}

func TestRecommendOOMFallbackIsolation(t *testing.T) {
	const MiB = 1024 * 1024

	cfg, err := ParseConfig(pb.RecommenderDefinition_builder{
		Params: map[string]string{
			"controlledResources": "memory",
			"memorySafetyMargin":  "1",
		},
	}.Build(), ParseOptions{})
	if err != nil {
		t.Fatalf("ParseConfig() error = %v", err)
	}

	memMetric := func(node string, v float64) *pb.LabelledControlMetrics {
		return pb.LabelledControlMetrics_builder{
			Name:  new("memory"),
			Value: new(v),
			Labels: []*pb.MetricLabel{
				pb.MetricLabel_builder{Key: new(label.Hostname), Value: new(node)}.Build(),
				pb.MetricLabel_builder{Key: new(label.Container), Value: new("agent")}.Build(),
			},
		}.Build()
	}

	oomEvt := pb.PodEvent_builder{
		Id:       new("e1"),
		PodName:  new("agent-1"),
		NodeName: new("node-1"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new("agent"),
			ContainerMemoryLimitBytes: new(int64(128 * MiB)),
			ExitCode:                  new(int32(137)),
		}.Build(),
	}.Build()

	twoPodWorkload := pb.Workload_builder{
		Pods: []*pb.PodState{
			pb.PodState_builder{
				Name:       new("agent-1"),
				Phase:      new("Running"),
				Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("agent")}.Build()},
			}.Build(),
			pb.PodState_builder{
				Name:       new("agent-2"),
				Phase:      new("Running"),
				Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("agent")}.Build()},
			}.Build(),
		},
	}.Build()

	podMemMetric := func(pod string, v float64) *pb.LabelledControlMetrics {
		return pb.LabelledControlMetrics_builder{
			Name:  new("memory"),
			Value: new(v),
			Labels: []*pb.MetricLabel{
				pb.MetricLabel_builder{Key: new(label.Pod), Value: new(pod)}.Build(),
				pb.MetricLabel_builder{Key: new(label.Container), Value: new("agent")}.Build(),
			},
		}.Build()
	}

	t.Run("oom_only_evaluation_omits_workload_fallback", func(t *testing.T) {
		got := Recommend(cfg, nil, nil, twoPodWorkload, []*pb.PodEvent{oomEvt}, label.Hostname)
		if len(got.GetWorkloadResources()) != 0 {
			t.Errorf("WorkloadResources = %v, want empty on OOM-only evaluation", got.GetWorkloadResources())
		}
		if len(got.GetLabelledContainerResources()) != 1 {
			t.Fatalf("LabelledContainerResources len = %d, want 1", len(got.GetLabelledContainerResources()))
		}
		lcr := got.GetLabelledContainerResources()[0]
		if lcr.GetLabel().GetValue() != "node-1" || lcr.GetContainerResources().GetRequests()["memory"] != "239075328" {
			t.Errorf("LabelledContainerResource = %v, want node-1 with 239075328 bytes", lcr)
		}
	})

	t.Run("hostname_slices_never_leak_single_node_oom_floor_into_workload_fallback", func(t *testing.T) {
		owned := pb.ControlMetrics_builder{
			LabelledMetrics: []*pb.LabelledControlMetrics{
				memMetric("node-1", 64*MiB),
				memMetric("node-2", 64*MiB),
			},
		}.Build()
		got := Recommend(cfg, nil, owned, twoPodWorkload, []*pb.PodEvent{oomEvt}, label.Hostname)
		if len(got.GetLabelledContainerResources()) != 2 || got.GetLabelledContainerResources()[0].GetContainerResources().GetRequests()["memory"] != "239075328" {
			t.Errorf("Node-1 recommendation = %v, want OOM floor 239075328", got.GetLabelledContainerResources())
		}
		if len(got.GetWorkloadResources()) != 1 || got.GetWorkloadResources()[0].GetRequests()["memory"] != "67108864" {
			t.Errorf("WorkloadResources = %v, want metric-only fallback 67108864 (not node-1 OOM floor)", got.GetWorkloadResources())
		}
	})

	t.Run("pod_slices_withhold_oom_floor_while_sibling_pod_uncovered", func(t *testing.T) {
		owned := pb.ControlMetrics_builder{
			LabelledMetrics: []*pb.LabelledControlMetrics{
				podMemMetric("agent-1", 64*MiB),
			},
		}.Build()
		got := Recommend(cfg, nil, owned, twoPodWorkload, []*pb.PodEvent{oomEvt}, label.Pod)
		if len(got.GetLabelledContainerResources()) != 1 || got.GetLabelledContainerResources()[0].GetContainerResources().GetRequests()["memory"] != "239075328" {
			t.Errorf("Pod agent-1 recommendation = %v, want OOM floor 239075328", got.GetLabelledContainerResources())
		}
		if len(got.GetWorkloadResources()) != 1 || got.GetWorkloadResources()[0].GetRequests()["memory"] != "67108864" {
			t.Errorf("WorkloadResources = %v, want metric-only fallback 67108864", got.GetWorkloadResources())
		}
	})

	t.Run("all_pod_slices_covered_includes_oom_floor_in_fallback", func(t *testing.T) {
		owned := pb.ControlMetrics_builder{
			LabelledMetrics: []*pb.LabelledControlMetrics{
				podMemMetric("agent-1", 64*MiB),
				podMemMetric("agent-2", 64*MiB),
			},
		}.Build()
		got := Recommend(cfg, nil, owned, twoPodWorkload, []*pb.PodEvent{oomEvt}, label.Pod)
		if len(got.GetWorkloadResources()) != 1 || got.GetWorkloadResources()[0].GetRequests()["memory"] != "239075328" {
			t.Errorf("WorkloadResources = %v, want OOM-inclusive fallback 239075328 when all pod slices are covered", got.GetWorkloadResources())
		}
	})

	t.Run("terminating_or_failed_uncovered_pod_does_not_withhold_oom_floor", func(t *testing.T) {
		wl := pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{
					Name:       new("agent-1"),
					Phase:      new("Running"),
					Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("agent")}.Build()},
				}.Build(),
				pb.PodState_builder{
					Name:              new("agent-old"),
					Phase:             new("Running"),
					DeletionTimestamp: timestamppb.New(time.Unix(100, 0)),
				}.Build(),
				pb.PodState_builder{
					Name:  new("agent-failed"),
					Phase: new("Failed"),
				}.Build(),
			},
		}.Build()
		owned := pb.ControlMetrics_builder{
			LabelledMetrics: []*pb.LabelledControlMetrics{
				podMemMetric("agent-1", 64*MiB),
			},
		}.Build()
		got := Recommend(cfg, nil, owned, wl, []*pb.PodEvent{oomEvt}, label.Pod)
		if len(got.GetWorkloadResources()) != 1 || got.GetWorkloadResources()[0].GetRequests()["memory"] != "239075328" {
			t.Errorf("WorkloadResources = %v, want OOM-inclusive fallback 239075328", got.GetWorkloadResources())
		}
	})
}
