/*
Copyright 2026 The xAS Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	envtestK8sVersion = "1.33.0"
)

var (
	k8sClient client.Client
)

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	assetsDir, err := resolveEnvtestAssets()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to locate envtest binaries: %v\n", err)
		return 1
	}

	testEnv := &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../../manifests/crd"},
		BinaryAssetsDirectory: assetsDir,
	}

	cfg, err := testEnv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start envtest environment: %v\n", err)
		return 1
	}
	defer func() {
		if stopErr := testEnv.Stop(); stopErr != nil {
			fmt.Fprintf(os.Stderr, "Failed to stop envtest environment: %v\n", stopErr)
		}
	}()

	if err := AddToScheme(scheme.Scheme); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to register xas v1 scheme: %v\n", err)
		return 1
	}

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create k8s client: %v\n", err)
		return 1
	}

	return m.Run()
}

func resolveEnvtestAssets() (string, error) {
	if assets := os.Getenv("KUBEBUILDER_ASSETS"); assets != "" {
		return assets, nil
	}
	cmd := exec.Command("bash", "../../../hack/run-tool.sh", "setup-envtest", "use", "--print", "path", envtestK8sVersion)
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return "", fmt.Errorf("setup-envtest failed: %w\n%s", err, string(exitErr.Stderr))
		}
		return "", fmt.Errorf("setup-envtest failed: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// newValidScalingPolicy returns a minimal valid ScalingPolicy and applies any
// provided mutators so individual validation tests only specify the field(s)
// under test.
func newValidScalingPolicy(mutators ...func(*ScalingPolicy)) *ScalingPolicy {
	p := &ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "test-policy-",
			Namespace:    "default",
		},
		Spec: ScalingPolicySpec{
			ScaleTargetRef: CrossVersionObjectReference{
				Kind:       "Deployment",
				Name:       "my-app",
				APIVersion: "apps/v1",
			},
		},
	}
	for _, mutate := range mutators {
		mutate(p)
	}
	return p
}

func policyWithRecommenderName(name string) *ScalingPolicy {
	return newValidScalingPolicy(func(p *ScalingPolicy) {
		p.Spec.Scaling = []RecommenderDefinition{
			{
				Recommender: "linear",
				Name:        name,
			},
		}
	})
}

func policyWithSeriesAggregation(op, label string) *ScalingPolicy {
	return newValidScalingPolicy(func(p *ScalingPolicy) {
		p.Spec.Metrics = []MetricDefinition{
			{
				Name:     "test_metric",
				Provider: "prometheus",
				Aggregation: &Aggregation{
					Series: []SeriesAggregation{
						{
							Op:    op,
							Label: label,
						},
					},
				},
			},
		}
	})
}

func policyWithSeriesAggregationOp(op string) *ScalingPolicy {
	return policyWithSeriesAggregation(op, "")
}

func TestScalingPolicyValidationValidCases(t *testing.T) {
	tests := []struct {
		name string
		obj  client.Object
	}{
		// Recommender names.
		{
			name: "recommender_name_single_lowercase_letter",
			obj:  policyWithRecommenderName("a"),
		},
		{
			name: "recommender_name_alphanumeric_with_hyphens_and_underscores",
			obj:  policyWithRecommenderName("my-rec_1"),
		},
		{
			name: "recommender_name_consecutive_separators",
			obj:  policyWithRecommenderName("a-_b"),
		},
		{
			name: "recommender_name_max_length_63",
			obj:  policyWithRecommenderName(strings.Repeat("a", 63)),
		},

		// Series aggregation op.
		{
			name: "series_aggregation_op_sum",
			obj:  policyWithSeriesAggregationOp("Sum"),
		},
		{
			name: "series_aggregation_op_avg",
			obj:  policyWithSeriesAggregationOp("Avg"),
		},
		{
			name: "series_aggregation_op_min",
			obj:  policyWithSeriesAggregationOp("Min"),
		},
		{
			name: "series_aggregation_op_max",
			obj:  policyWithSeriesAggregationOp("Max"),
		},
		{
			name: "series_aggregation_op_utilization",
			obj:  policyWithSeriesAggregation("Utilization", "xas.dev/container"),
		},
		{
			name: "series_aggregation_op_omitted",
			obj:  policyWithSeriesAggregationOp(""),
		},

		// Label filtering.
		{
			name: "label_filtering_filter",
			obj: newValidScalingPolicy(func(p *ScalingPolicy) {
				p.Spec.Metrics = []MetricDefinition{
					{
						Name:     "api_latency",
						Provider: "prometheus",
						Label: &LabelFiltering{
							Filter: map[string]string{"path": "/api"},
						},
					},
				}
			}),
		},
		{
			name: "label_filtering_drop",
			obj: newValidScalingPolicy(func(p *ScalingPolicy) {
				p.Spec.Metrics = []MetricDefinition{
					{
						Name:     "active_requests",
						Provider: "prometheus",
						Label: &LabelFiltering{
							Filter: map[string]string{"env": "prod"},
							Drop:   []string{"path"},
						},
					},
				}
			}),
		},
	}

	cleanupCtx := t.Context()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			obj := tc.obj.DeepCopyObject().(client.Object)
			err := k8sClient.Create(t.Context(), obj)
			if err != nil {
				t.Fatalf("Expected valid object, got error: %v", err)
			}
			t.Cleanup(func() {
				if delErr := k8sClient.Delete(cleanupCtx, obj); delErr != nil && !apierrors.IsNotFound(delErr) {
					t.Errorf("Failed to delete test object %q: %v", obj.GetName(), delErr)
				}
			})
		})
	}
}

func TestScalingPolicyValidationInvalidCases(t *testing.T) {
	const namePatternErr = "spec.scaling[0].name in body should match"

	tests := []struct {
		name          string
		obj           client.Object
		errorContains string
	}{
		// Recommender names.
		{
			name:          "recommender_name_empty",
			obj:           policyWithRecommenderName(""),
			errorContains: namePatternErr,
		},
		{
			name:          "recommender_name_contains_uppercase",
			obj:           policyWithRecommenderName("my-Recommender"),
			errorContains: namePatternErr,
		},
		{
			name:          "recommender_name_contains_space",
			obj:           policyWithRecommenderName("my recommender"),
			errorContains: namePatternErr,
		},
		{
			name:          "recommender_name_too_long_64",
			obj:           policyWithRecommenderName(strings.Repeat("a", 64)),
			errorContains: "spec.scaling[0].name: Too long: may not be more than 63",
		},

		// Series aggregation op.
		{
			name:          "series_aggregation_op_unsupported",
			obj:           policyWithSeriesAggregationOp("Median"),
			errorContains: `spec.metrics[0].aggregation.series[0].op: Unsupported value: "Median": supported values: "Sum", "Avg", "Min", "Max", "Utilization"`,
		},
		{
			name:          "series_aggregation_op_wrong_case",
			obj:           policyWithSeriesAggregationOp("sum"),
			errorContains: `spec.metrics[0].aggregation.series[0].op: Unsupported value: "sum": supported values: "Sum", "Avg", "Min", "Max", "Utilization"`,
		},
		{
			name:          "series_aggregation_op_cpu_utilization_unsupported",
			obj:           policyWithSeriesAggregation("CPUUtilization", "xas.dev/container"),
			errorContains: `spec.metrics[0].aggregation.series[0].op: Unsupported value: "CPUUtilization": supported values: "Sum", "Avg", "Min", "Max", "Utilization"`,
		},
		{
			name:          "series_aggregation_op_memory_utilization_unsupported",
			obj:           policyWithSeriesAggregation("MemoryUtilization", "xas.dev/container"),
			errorContains: `spec.metrics[0].aggregation.series[0].op: Unsupported value: "MemoryUtilization": supported values: "Sum", "Avg", "Min", "Max", "Utilization"`,
		},
	}

	cleanupCtx := t.Context()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			obj := tc.obj.DeepCopyObject().(client.Object)
			err := k8sClient.Create(t.Context(), obj)
			if err == nil {
				t.Cleanup(func() {
					if delErr := k8sClient.Delete(cleanupCtx, obj); delErr != nil && !apierrors.IsNotFound(delErr) {
						t.Errorf("Failed to delete test object %q: %v", obj.GetName(), delErr)
					}
				})
				t.Fatalf("Expected validation error, but Create succeeded")
			}
			if !apierrors.IsInvalid(err) {
				t.Errorf("Expected Invalid API error, got %T: %v", err, err)
			}
			if tc.errorContains != "" && !strings.Contains(err.Error(), tc.errorContains) {
				t.Errorf("Expected error to contain %q, got: %v", tc.errorContains, err)
			}
		})
	}
}

func TestScalingPolicyValidationDefaulting(t *testing.T) {
	tests := []struct {
		name   string
		policy *ScalingPolicy
		want   ScalingPolicySpec
	}{
		{
			name:   "series_aggregation_op_defaults_to_sum",
			policy: policyWithSeriesAggregationOp(""),
			want:   policyWithSeriesAggregationOp("Sum").Spec,
		},
	}

	cleanupCtx := t.Context()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			policy := tc.policy.DeepCopy()
			if err := k8sClient.Create(t.Context(), policy); err != nil {
				t.Fatalf("Failed to create ScalingPolicy: %v", err)
			}
			t.Cleanup(func() {
				if delErr := k8sClient.Delete(cleanupCtx, policy); delErr != nil && !apierrors.IsNotFound(delErr) {
					t.Errorf("Failed to delete test object %q: %v", policy.GetName(), delErr)
				}
			})

			created := &ScalingPolicy{}
			if err := k8sClient.Get(t.Context(), client.ObjectKeyFromObject(policy), created); err != nil {
				t.Fatalf("Failed to get created ScalingPolicy: %v", err)
			}

			if diff := cmp.Diff(tc.want, created.Spec); diff != "" {
				t.Errorf("Spec mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
