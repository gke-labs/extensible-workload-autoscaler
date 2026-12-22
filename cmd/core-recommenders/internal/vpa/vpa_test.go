package vpa

import (
	"math/big"
	"strings"
	"testing"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestRecommend(t *testing.T) {
	tests := []struct {
		name            string
		def             *pb.RecommenderDefinition
		state           *pb.ControlMetrics
		want            *pb.Recommendation
		wantMsgContains string
	}{
		{
			name: "Invalid cfg in def should return with error message in Message",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":           "app",
					"controlledResources": "gpu", // only cpu and memory are supported
				},
			}.Build(),
			state:           nil, // not required here
			want:            pb.Recommendation_builder{}.Build(),
			wantMsgContains: "Unable to parse recommender configuration",
		},
		{
			name: "Missing container name in params should return with error message in Message",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"cpuMetric":    "cpu_p95",
					"memoryMetric": "mem_p95",
				},
			}.Build(),
			state:           &pb.ControlMetrics{},
			want:            pb.Recommendation_builder{}.Build(),
			wantMsgContains: `missing required parameter "container"`,
		},
		{
			name: "Wrong container name (typo) not present in ContainerMetrics should return inactive recommendation",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":    "wrong-container-name",
					"cpuMetric":    "cpu_p95",
					"memoryMetric": "mem_p95",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod-1": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{
								Values: map[string]float64{
									"mem_p95": 268435456,
									"cpu_p95": 0.5,
								},
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
			want:            pb.Recommendation_builder{}.Build(),
			wantMsgContains: "No Recommendations generated",
		},
		{
			name: "Metrics in Global Values instead of PodMetrics should return error message",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":    "app",
					"cpuMetric":    "cpu_p95",
					"memoryMetric": "mem_p95",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				Values: map[string]float64{
					"mem_p95": 268435456,
					"cpu_p95": 0.5,
				},
			}.Build(),
			want:            pb.Recommendation_builder{}.Build(),
			wantMsgContains: "Metrics must be broken by Pod and container",
		},
		{
			name: "Missing state should return with error message in Message",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":    "app",
					"cpuMetric":    "cpu_p95",
					"memoryMetric": "mem_p95",
				},
			}.Build(),
			state:           nil, //purposefully omitted here
			want:            pb.Recommendation_builder{}.Build(),
			wantMsgContains: "ControlMetrics is missing",
		},
		{
			name: "Missing state.PodMetrics should return with error message in Message",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":    "app",
					"cpuMetric":    "cpu_p95",
					"memoryMetric": "mem_p95",
				},
			}.Build(),
			state:           &pb.ControlMetrics{},
			want:            pb.Recommendation_builder{}.Build(),
			wantMsgContains: "Metrics must be broken by Pod and container",
		},
		{
			name: "Missing cpu metric definition, present mem metric definition should result in message with warnings, request limit with no cpu values",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":          "app",
					"cpuMetric":          "cpup95", // bad metric name, not in state
					"memoryMetric":       "mem_p95",
					"memorySafetyMargin": "1.10",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod-1": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{
								Values: map[string]float64{
									"mem_p95": 268435456,
									"cpu_p95": 0.5,
								},
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{
						ContainerName: new("app"),
						Requests: map[string]string{
							"memory": "282Mi",
						},
						Limits: map[string]string{
							"memory": "282Mi",
						},
					}.Build(),
				},
			}.Build(),
			wantMsgContains: "warnings: cpuMetric \"cpup95\" not found in state",
		},
		{
			name: "Missing mem metric definition, present cpu metric definition should result in message with warnings, request limit with no mem values",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":          "app",
					"cpuMetric":          "cpu_p95",
					"memoryMetric":       "memp95", // bad metric name, not in state
					"memorySafetyMargin": "1.10",
					"cpuSafetyMargin":    "1.10",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod-1": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{
								Values: map[string]float64{
									"mem_p95": 268435456,
									"cpu_p95": 0.5,
								},
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{
						ContainerName: new("app"),
						Requests: map[string]string{
							"cpu": "550m",
						},
						Limits: map[string]string{
							"cpu": "550m",
						},
					}.Build(),
				},
			}.Build(),
			wantMsgContains: "memoryMetric \"memp95\" not found in state",
		},
		{
			name: "Missing both cpu and mem metric definition should result in warning and nil WorkloadRecommendation",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":          "app",
					"cpuMetric":          "cpup95", // bad metric name, not in state
					"memoryMetric":       "memp95", // bad metric name, not in state
					"memorySafetyMargin": "1.10",
					"cpuSafetyMargin":    "1.10",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod-1": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{
								Values: map[string]float64{
									"mem_p95": 268435456,
									"cpu_p95": 0.5,
								},
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
			want: pb.Recommendation_builder{
				WorkloadResources: nil,
			}.Build(),
			wantMsgContains: "Unable to create recommendation as no value memory or cpu values were found",
		},
		{
			name: "verify CPU and Mem fractional core math and max aggregation across multiple pods",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":          "app",
					"cpuMetric":          "cpu_p95",
					"memoryMetric":       "mem_p95",
					"memorySafetyMargin": "1.10",
					"cpuSafetyMargin":    "1.10",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod-1": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{
								Values: map[string]float64{
									"mem_p95": 134217728, // 128 MiB (lower)
									"cpu_p95": 0.5,       // 500m (higher)
								},
							}.Build(),
							"sidecar": pb.MetricValues_builder{
								Values: map[string]float64{
									"mem_p95": 999999999, // ignored because container is "sidecar"
									"cpu_p95": 4.0,
								},
							}.Build(),
						},
					}.Build(),
					"pod-2": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{
								Values: map[string]float64{
									"mem_p95": 268435456, // 256 MiB (higher)
									"cpu_p95": 0.2,       // 200m (lower)
								},
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{
						ContainerName: new("app"),
						Requests: map[string]string{
							"cpu":    "550m",
							"memory": "282Mi",
						},
						Limits: map[string]string{
							"cpu":    "550m",
							"memory": "282Mi",
						},
					}.Build(),
				},
			}.Build(),
			wantMsgContains: "; warnings: owned metric \"cpu-lower-bound\" not found in state, no lower bound for cpu",
		},
		{
			name: "verify that low cpu and mem values are clamped by the floors",
			def: pb.RecommenderDefinition_builder{
				Params: map[string]string{
					"container":          "app",
					"cpuMetric":          "cpu_p95",
					"memoryMetric":       "mem_p95",
					"memorySafetyMargin": "1.10",
					"cpuSafetyMargin":    "1.10",
				},
			}.Build(),
			state: pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"pod-1": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{
								Values: map[string]float64{
									"mem_p95": 1048576, // value too low, should get clamped at minMEMMiB
									"cpu_p95": 0.005,   // value too low, should get clamped at minCPUMilli
								},
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
			want: pb.Recommendation_builder{
				WorkloadResources: []*pb.ContainerResource{
					pb.ContainerResource_builder{
						ContainerName: new("app"),
						Requests: map[string]string{
							"cpu":    "10m",
							"memory": "10Mi",
						},
						Limits: map[string]string{
							"cpu":    "10m",
							"memory": "10Mi",
						},
					}.Build(),
				},
			}.Build(),
			wantMsgContains: "resizing to the target",
		},
	}

	// The single pod of the workload has requests far from any target, so the
	// recommendation is always the target. Its limits equal its requests, so
	// the recommended limits equal the recommended requests.
	current := map[string]string{"cpu": "1m", "memory": "1Mi"}
	workload := pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{
		Name:       new("pod-1"),
		Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app"), Requests: current, Limits: current}.Build()},
	}.Build()}}.Build()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &VPARecommender{}
			got := r.Recommend(tt.def, tt.state, nil, 0, workload, nil)

			if tt.wantMsgContains != "" {
				if !strings.Contains(got.GetMessage(), tt.wantMsgContains) {
					t.Errorf("got.Message = %q, want it to contain %q", got.GetMessage(), tt.wantMsgContains)
				}
			}

			// 2. Compare the rest of the fields (ignoring Message if we checked it via substring)
			opts := []cmp.Option{protocmp.Transform(), protocmp.IgnoreDefaultScalars()}
			if tt.wantMsgContains != "" {
				opts = append(opts, protocmp.IgnoreFields(&pb.Recommendation{}, "message"))
			}
			if diff := cmp.Diff(tt.want, got, opts...); diff != "" {
				t.Errorf("Recommend() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestParseConfig(t *testing.T) {
	tests := []struct {
		name    string
		params  map[string]string
		want    *config
		wantErr string
	}{
		{
			name: "both targets and custom margins",
			params: map[string]string{
				"container":          "app",
				"cpuMetric":          "cpu_p95",
				"memoryMetric":       "mem_p95",
				"cpuSafetyMargin":    "1.25",
				"memorySafetyMargin": "1.10",
			},
			want: &config{
				containerName: "app",
				resources: map[string]*resourceConfig{
					"cpu":    {safetyMargin: 1.25, metrics: refs(user("cpu_p95"), owned("cpu-lower-bound"), owned("cpu-upper-bound"))},
					"memory": {safetyMargin: 1.10, metrics: refs(user("mem_p95"), owned("memory-lower-bound"), owned("memory-upper-bound"))},
				},
			},
		},
		{
			name: "only mem metrics controls memory only",
			params: map[string]string{
				"container":          "app",
				"memoryMetric":       "mem_p95",
				"memorySafetyMargin": "1.10",
			},
			want: &config{
				containerName: "app",
				resources: map[string]*resourceConfig{
					"memory": {safetyMargin: 1.10, metrics: refs(user("mem_p95"), owned("memory-lower-bound"), owned("memory-upper-bound"))},
				},
			},
		},
		{
			name: "only a cpu bound controls cpu only, and owns the target",
			params: map[string]string{
				"container":           "app",
				"cpuUpperBoundMetric": " cpu_p99 ",
			},
			want: &config{
				containerName: "app",
				resources: map[string]*resourceConfig{
					"cpu": {safetyMargin: defaultCPUSafetyMarginFloat, metrics: refs(owned("cpu-target"), owned("cpu-lower-bound"), user("cpu_p99"))},
				},
			},
		},
		{
			name: "no metrics owns all of them for cpu and memory",
			params: map[string]string{
				"container":          "app",
				"memorySafetyMargin": "1.25",
				"cpuSafetyMargin":    "1.10",
			},
			want: &config{
				containerName: "app",
				resources: map[string]*resourceConfig{
					"cpu":    {safetyMargin: 1.10, metrics: refs(owned("cpu-target"), owned("cpu-lower-bound"), owned("cpu-upper-bound"))},
					"memory": {safetyMargin: 1.25, metrics: refs(owned("memory-target"), owned("memory-lower-bound"), owned("memory-upper-bound"))},
				},
			},
		},
		{
			name: "all slots configured",
			params: map[string]string{
				"container":              "app",
				"cpuMetric":              "cpu_p90",
				"cpuLowerBoundMetric":    "cpu_p50",
				"cpuUpperBoundMetric":    "cpu_p99",
				"memoryMetric":           "mem_p90",
				"memoryLowerBoundMetric": "mem_p50",
				"memoryUpperBoundMetric": "mem_p99",
			},
			want: &config{
				containerName: "app",
				resources: map[string]*resourceConfig{
					"cpu":    {safetyMargin: defaultCPUSafetyMarginFloat, metrics: refs(user("cpu_p90"), user("cpu_p50"), user("cpu_p99"))},
					"memory": {safetyMargin: defaultMemSafetyMarginFloat, metrics: refs(user("mem_p90"), user("mem_p50"), user("mem_p99"))},
				},
			},
		},
		{
			name: "controlledResources memory",
			params: map[string]string{
				"container":           "app",
				"controlledResources": "memory",
			},
			want: &config{
				containerName: "app",
				resources: map[string]*resourceConfig{
					"memory": {safetyMargin: defaultMemSafetyMarginFloat, metrics: refs(owned("memory-target"), owned("memory-lower-bound"), owned("memory-upper-bound"))},
				},
			},
		},
		{
			name: "controlledResources adds a resource without metric params",
			params: map[string]string{
				"container":           "app",
				"controlledResources": " cpu , memory ",
				"cpuMetric":           "cpu_p95",
			},
			want: &config{
				containerName: "app",
				resources: map[string]*resourceConfig{
					"cpu":    {safetyMargin: defaultCPUSafetyMarginFloat, metrics: refs(user("cpu_p95"), owned("cpu-lower-bound"), owned("cpu-upper-bound"))},
					"memory": {safetyMargin: defaultMemSafetyMarginFloat, metrics: refs(owned("memory-target"), owned("memory-lower-bound"), owned("memory-upper-bound"))},
				},
			},
		},
		{
			name: "missing container",
			params: map[string]string{
				"cpuMetric":    "cpu_p95",
				"memoryMetric": "mem_p95",
			},
			wantErr: `missing required parameter "container"`,
		},
		{
			name: "invalid safety margin",
			params: map[string]string{
				"container":       "app",
				"cpuSafetyMargin": "lots",
			},
			wantErr: `invalid parameter "cpuSafetyMargin"`,
		},
		{
			name: "unknown controlled resource",
			params: map[string]string{
				"container":           "app",
				"controlledResources": "cpu,gpu",
			},
			wantErr: `parameter "controlledResources": must be one of [cpu, memory], got "gpu"`,
		},
		{
			name: "metric param for an uncontrolled resource",
			params: map[string]string{
				"container":              "app",
				"controlledResources":    "cpu",
				"memoryLowerBoundMetric": "mem_p50",
			},
			wantErr: "memory metric params are set, but memory is not in controlledResources",
		},
		{
			name: "valid_limit_ratios",
			params: map[string]string{
				"container":        "app",
				"cpuLimitRatio":    "5",
				"memoryLimitRatio": "1.25",
			},
			want: &config{
				containerName: "app",
				resources: map[string]*resourceConfig{
					"cpu":    {safetyMargin: defaultCPUSafetyMarginFloat, limitRatio: big.NewRat(5, 1), metrics: refs(owned("cpu-target"), owned("cpu-lower-bound"), owned("cpu-upper-bound"))},
					"memory": {safetyMargin: defaultMemSafetyMarginFloat, limitRatio: big.NewRat(5, 4), metrics: refs(owned("memory-target"), owned("memory-lower-bound"), owned("memory-upper-bound"))},
				},
			},
		},
		{
			name: "limit_ratio_below_one",
			params: map[string]string{
				"container":     "app",
				"cpuLimitRatio": "0.5",
			},
			wantErr: `parameter "cpuLimitRatio": must be >= 1, got "0.5"`,
		},
		{
			name: "limit_ratio_not_a_number",
			params: map[string]string{
				"container":        "app",
				"memoryLimitRatio": "x",
			},
			wantErr: `invalid parameter "memoryLimitRatio"`,
		},
		{
			name: "limit_ratio_uncontrolled_resource",
			params: map[string]string{
				"container":           "app",
				"controlledResources": "cpu",
				"memoryLimitRatio":    "2",
			},
			wantErr: "memoryLimitRatio is set, but memory is not in controlledResources",
		},
	}

	cmpRat := cmp.Comparer(func(a, b *big.Rat) bool {
		if a == nil || b == nil {
			return a == b
		}
		return a.Cmp(b) == 0
	})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseConfig(pb.RecommenderDefinition_builder{Params: tt.params}.Build())
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parseConfig() error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseConfig() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(config{}, resourceConfig{}, metricRef{}), cmpRat); diff != "" {
				t.Errorf("parseConfig() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func user(name string) metricRef  { return metricRef{name: name} }
func owned(name string) metricRef { return metricRef{name: name, owned: true} }

// refs returns the metrics of the target, lower bound and upper bound slots.
func refs(target, lower, upper metricRef) [numSlots]metricRef {
	return [numSlots]metricRef{targetSlot: target, lowerBoundSlot: lower, upperBoundSlot: upper}
}
