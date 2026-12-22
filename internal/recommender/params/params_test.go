package params_test

import (
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/recommender/params"
)

type customText string

func (c *customText) UnmarshalText(b []byte) error {
	s := string(b)
	if !strings.HasPrefix(s, "ok:") {
		return fmt.Errorf("must start with \"ok:\", got %q", s)
	}
	*c = customText(strings.TrimPrefix(s, "ok:"))
	return nil
}

func quantityEqual(a, b resource.Quantity) bool {
	return a.Cmp(b) == 0
}

func TestParseBestPracticesExample(t *testing.T) {
	type myParams struct {
		Timeout time.Duration      `param:"timeout,max=60s"`
		MinCPU  *resource.Quantity `param:"minCpu,optional"`
		Margin  float64            `param:"margin,allowpercent"`
	}

	minCPU := resource.MustParse("200m")
	tests := []struct {
		name    string
		input   map[string]string
		want    myParams
		wantErr string
	}{
		{
			name: "all_fields_with_percentage",
			input: map[string]string{
				"timeout": "30s",
				"minCpu":  "200m",
				"margin":  "20%",
			},
			want: myParams{
				Timeout: 30 * time.Second,
				MinCPU:  &minCPU,
				Margin:  0.2,
			},
		},
		{
			name: "optional_omitted_and_decimal_margin",
			input: map[string]string{
				"timeout": "60s",
				"margin":  "0.15",
			},
			want: myParams{
				Timeout: 60 * time.Second,
				MinCPU:  nil,
				Margin:  0.15,
			},
		},
		{
			name: "timeout_exceeds_max",
			input: map[string]string{
				"timeout": "61s",
				"margin":  "0.2",
			},
			wantErr: `parameter "timeout": must be <= 60s, got "61s"`,
		},
		{
			name: "missing_required_timeout",
			input: map[string]string{
				"margin": "0.2",
			},
			wantErr: `missing required parameter "timeout"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got myParams
			err := params.Parse(&got, tc.input)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Parse() error = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.want, got, cmp.Comparer(quantityEqual)); diff != "" {
				t.Errorf("Parse() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestParseTypes(t *testing.T) {
	type allTypes struct {
		Str      string            `param:"str"`
		Bool     bool              `param:"bool"`
		Int      int               `param:"int"`
		Int8     int8              `param:"int8"`
		Int32    int32             `param:"int32"`
		Int64    int64             `param:"int64"`
		Uint     uint              `param:"uint"`
		Uint16   uint16            `param:"uint16"`
		Float32  float32           `param:"float32"`
		Float64  float64           `param:"float64"`
		Duration time.Duration     `param:"duration"`
		Quantity resource.Quantity `param:"quantity"`
		Custom   customText        `param:"custom"`
		Rat      *big.Rat          `param:"rat,optional"`
		PtrInt   *int32            `param:"ptrInt,optional"`
		PtrStr   *string           `param:"ptrStr,optional"`
		SliceStr []string          `param:"sliceStr,optional"`
		SliceInt []int32           `param:"sliceInt,optional"`
		PtrSlice *[]string         `param:"ptrSlice,optional"`
		Untagged string            // ignored
		unexp    string            // ignored
	}

	input := map[string]string{
		"str":      "  hello  ",
		"bool":     "true",
		"int":      "-42",
		"int8":     "127",
		"int32":    "100000",
		"int64":    "-9000000000",
		"uint":     "42",
		"uint16":   "65535",
		"float32":  "1.5",
		"float64":  "3.14159",
		"duration": "1m30s",
		"quantity": "512Mi",
		"custom":   "ok:parsed",
		"rat":      "3/2",
		"ptrInt":   "7",
		"ptrStr":   "world",
		"sliceStr": "cpu, memory",
		"sliceInt": "1, 2, 3",
		"ptrSlice": "a, b",
	}

	got := allTypes{Untagged: "keep", unexp: "keep-unexp"}
	if err := params.Parse(&got, input); err != nil {
		t.Fatalf("Parse() unexpected error: %v", err)
	}

	wantPtrInt := int32(7)
	wantPtrStr := "world"
	wantPtrSlice := []string{"a", "b"}
	want := allTypes{
		Str:      "hello",
		Bool:     true,
		Int:      -42,
		Int8:     127,
		Int32:    100000,
		Int64:    -9000000000,
		Uint:     42,
		Uint16:   65535,
		Float32:  1.5,
		Float64:  3.14159,
		Duration: 90 * time.Second,
		Quantity: resource.MustParse("512Mi"),
		Custom:   customText("parsed"),
		Rat:      big.NewRat(3, 2),
		PtrInt:   &wantPtrInt,
		PtrStr:   &wantPtrStr,
		SliceStr: []string{"cpu", "memory"},
		SliceInt: []int32{1, 2, 3},
		PtrSlice: &wantPtrSlice,
		Untagged: "keep",
		unexp:    "keep-unexp",
	}

	ratEqual := func(a, b *big.Rat) bool {
		if a == nil || b == nil {
			return a == b
		}
		return a.Cmp(b) == 0
	}
	if diff := cmp.Diff(want, got, cmp.AllowUnexported(allTypes{}), cmp.Comparer(quantityEqual), cmp.Comparer(ratEqual)); diff != "" {
		t.Errorf("Parse() mismatch (-want +got):\n%s", diff)
	}
}

func TestParseBounds(t *testing.T) {
	type bounded struct {
		IntInclusive int32              `param:"intInc,optional,min=0,max=10"`
		IntExclusive int32              `param:"intExc,optional,gt=0,lt=10"`
		UintBound    uint32             `param:"uintBound,optional,min=1,max=100"`
		FloatBound   float64            `param:"floatBound,optional,gt=0,max=1"`
		DurBound     time.Duration      `param:"durBound,optional,min=5s,lt=1m"`
		QtyBound     *resource.Quantity `param:"qtyBound,optional,min=100m,max=2"`
		SliceBound   []int32            `param:"sliceBound,optional,min=1,max=10"`
	}

	tests := []struct {
		name    string
		input   map[string]string
		wantErr string
	}{
		{
			name: "at_inclusive_min_and_max",
			input: map[string]string{
				"intInc":     "0",
				"uintBound":  "100",
				"floatBound": "1",
				"durBound":   "5s",
				"qtyBound":   "0.1",
				"sliceBound": "1, 10",
			},
		},
		{
			name: "within_exclusive_bounds",
			input: map[string]string{
				"intExc":     "1",
				"floatBound": "0.001",
				"durBound":   "59s",
				"qtyBound":   "2000m",
			},
		},
		{
			name:    "int_below_min",
			input:   map[string]string{"intInc": "-1"},
			wantErr: `parameter "intInc": must be >= 0, got "-1"`,
		},
		{
			name:    "int_above_max",
			input:   map[string]string{"intInc": "11"},
			wantErr: `parameter "intInc": must be <= 10, got "11"`,
		},
		{
			name:    "int_at_exclusive_gt",
			input:   map[string]string{"intExc": "0"},
			wantErr: `parameter "intExc": must be > 0, got "0"`,
		},
		{
			name:    "int_at_exclusive_lt",
			input:   map[string]string{"intExc": "10"},
			wantErr: `parameter "intExc": must be < 10, got "10"`,
		},
		{
			name:    "uint_below_min",
			input:   map[string]string{"uintBound": "0"},
			wantErr: `parameter "uintBound": must be >= 1, got "0"`,
		},
		{
			name:    "float_at_exclusive_gt",
			input:   map[string]string{"floatBound": "0"},
			wantErr: `parameter "floatBound": must be > 0, got "0"`,
		},
		{
			name:    "duration_below_min",
			input:   map[string]string{"durBound": "4s"},
			wantErr: `parameter "durBound": must be >= 5s, got "4s"`,
		},
		{
			name:    "duration_at_exclusive_lt",
			input:   map[string]string{"durBound": "60s"},
			wantErr: `parameter "durBound": must be < 1m, got "60s"`,
		},
		{
			name:    "quantity_below_min",
			input:   map[string]string{"qtyBound": "50m"},
			wantErr: `parameter "qtyBound": must be >= 100m, got "50m"`,
		},
		{
			name:    "quantity_above_max",
			input:   map[string]string{"qtyBound": "2500m"},
			wantErr: `parameter "qtyBound": must be <= 2, got "2500m"`,
		},
		{
			name:    "slice_element_out_of_bounds",
			input:   map[string]string{"sliceBound": "5, 11"},
			wantErr: `parameter "sliceBound": must be <= 10, got "11"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got bounded
			err := params.Parse(&got, tc.input)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Parse() error = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse() unexpected error: %v", err)
			}
		})
	}
}

func TestParseAllowPercent(t *testing.T) {
	type pctParams struct {
		Ratio   float64 `param:"ratio,optional,allowpercent,min=10%,max=200%"`
		Float32 float32 `param:"f32,optional,allowpercent,min=0.1"`
		Plain   float64 `param:"plain,optional"`
	}

	tests := []struct {
		name        string
		input       map[string]string
		wantRatio   float64
		wantFloat32 float32
		wantErr     string
	}{
		{
			name:        "percentage_and_decimal",
			input:       map[string]string{"ratio": "20%", "f32": "10%"},
			wantRatio:   0.2,
			wantFloat32: 0.1,
		},
		{
			name:      "decimal_within_percentage_bounds",
			input:     map[string]string{"ratio": "1.5"},
			wantRatio: 1.5,
		},
		{
			name:    "percentage_below_min",
			input:   map[string]string{"ratio": "5%"},
			wantErr: `parameter "ratio": must be >= 10%, got "5%"`,
		},
		{
			name:    "percentage_above_max",
			input:   map[string]string{"ratio": "250%"},
			wantErr: `parameter "ratio": must be <= 200%, got "250%"`,
		},
		{
			name:    "percentage_disallowed_without_option",
			input:   map[string]string{"plain": "20%"},
			wantErr: `invalid parameter "plain"`,
		},
		{
			name:    "empty_percentage",
			input:   map[string]string{"ratio": "%"},
			wantErr: `invalid parameter "ratio"`,
		},
		{
			name:    "space_before_percent",
			input:   map[string]string{"ratio": "20 %"},
			wantErr: `invalid parameter "ratio"`,
		},
		{
			name:    "double_percent",
			input:   map[string]string{"ratio": "20%%"},
			wantErr: `invalid parameter "ratio"`,
		},
		{
			name:    "nan_rejected",
			input:   map[string]string{"plain": "NaN"},
			wantErr: `must be a finite number`,
		},
		{
			name:    "inf_rejected",
			input:   map[string]string{"plain": "+Inf"},
			wantErr: `must be a finite number`,
		},
		{
			name:    "nan_percent_rejected",
			input:   map[string]string{"ratio": "NaN%"},
			wantErr: `must be a finite number`,
		},
		{
			name:    "inf_percent_rejected",
			input:   map[string]string{"ratio": "Inf%"},
			wantErr: `must be a finite number`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got pctParams
			err := params.Parse(&got, tc.input)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Parse() error = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse() unexpected error: %v", err)
			}
			if got.Ratio != tc.wantRatio {
				t.Errorf("Ratio = %v, want %v", got.Ratio, tc.wantRatio)
			}
			if got.Float32 != tc.wantFloat32 {
				t.Errorf("Float32 = %v, want %v", got.Float32, tc.wantFloat32)
			}
		})
	}
}

func TestParseDefaultsAndOptional(t *testing.T) {
	type cfg struct {
		TagDefault   time.Duration      `param:"tagDefault,default=30s,min=5s"`
		PtrDefault   *resource.Quantity `param:"ptrDefault,default=100m"`
		PrePopulated float64            `param:"prePopulated,optional,gt=0"`
		OptOmitted   *int32             `param:"optOmitted,optional"`
	}

	t.Run("applies_tag_defaults_and_preserves_prepopulated_optional", func(t *testing.T) {
		got := cfg{PrePopulated: 1.15}
		if err := params.Parse(&got, map[string]string{"tagDefault": "   "}); err != nil {
			t.Fatalf("Parse() unexpected error: %v", err)
		}
		wantQty := resource.MustParse("100m")
		want := cfg{
			TagDefault:   30 * time.Second,
			PtrDefault:   &wantQty,
			PrePopulated: 1.15,
			OptOmitted:   nil,
		}
		if diff := cmp.Diff(want, got, cmp.Comparer(quantityEqual)); diff != "" {
			t.Errorf("Parse() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("explicit_values_override_defaults", func(t *testing.T) {
		got := cfg{PrePopulated: 1.15}
		err := params.Parse(&got, map[string]string{
			"tagDefault":   "10s",
			"ptrDefault":   "500m",
			"prePopulated": "1.5",
		})
		if err != nil {
			t.Fatalf("Parse() unexpected error: %v", err)
		}
		wantQty := resource.MustParse("500m")
		want := cfg{
			TagDefault:   10 * time.Second,
			PtrDefault:   &wantQty,
			PrePopulated: 1.5,
		}
		if diff := cmp.Diff(want, got, cmp.Comparer(quantityEqual)); diff != "" {
			t.Errorf("Parse() mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestParseOneOf(t *testing.T) {
	type enumParams struct {
		Level     string            `param:"level,default=Container,oneof=Container|Pod"`
		Resources []string          `param:"resources,optional,oneof=cpu|memory"`
		Step      resource.Quantity `param:"step,optional,oneof=100m|500m"`
	}

	tests := []struct {
		name    string
		input   map[string]string
		want    enumParams
		wantErr string
	}{
		{
			name:  "default_and_valid_slice_and_equivalent_quantity",
			input: map[string]string{"resources": "cpu, memory", "step": "0.5"},
			want: enumParams{
				Level:     "Container",
				Resources: []string{"cpu", "memory"},
				Step:      resource.MustParse("0.5"),
			},
		},
		{
			name:    "invalid_level",
			input:   map[string]string{"level": "Node"},
			wantErr: `parameter "level": must be one of [Container, Pod], got "Node"`,
		},
		{
			name:    "invalid_slice_item",
			input:   map[string]string{"resources": "cpu, gpu"},
			wantErr: `parameter "resources": must be one of [cpu, memory], got "gpu"`,
		},
		{
			name:    "invalid_quantity_choice",
			input:   map[string]string{"step": "200m"},
			wantErr: `parameter "step": must be one of [100m, 500m], got "200m"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got enumParams
			err := params.Parse(&got, tc.input)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Parse() error = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.want, got, cmp.Comparer(quantityEqual)); diff != "" {
				t.Errorf("Parse() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestParseEmbeddedStruct(t *testing.T) {
	type common struct {
		Container string `param:"container"`
	}
	type full struct {
		common
		SafetyMargin float64 `param:"safetyMargin,default=1.15,gt=0"`
	}

	var got full
	if err := params.Parse(&got, map[string]string{"container": "app"}); err != nil {
		t.Fatalf("Parse() unexpected error: %v", err)
	}
	if got.Container != "app" || got.SafetyMargin != 1.15 {
		t.Errorf("Parse() = %+v, want Container=app SafetyMargin=1.15", got)
	}
}

func TestParseErrorsAndAtomicity(t *testing.T) {
	type simple struct {
		First  string   `param:"first"`
		Second int32    `param:"second,min=0"`
		List   []string `param:"list,optional"`
	}

	tests := []struct {
		name    string
		target  any
		input   map[string]string
		wantErr string
	}{
		{
			name:    "nil_target",
			target:  nil,
			wantErr: "non-nil pointer to a struct",
		},
		{
			name:    "non_pointer_target",
			target:  simple{},
			wantErr: "non-nil pointer to a struct",
		},
		{
			name:    "nil_struct_pointer",
			target:  (*simple)(nil),
			wantErr: "non-nil pointer to a struct",
		},
		{
			name:    "pointer_to_non_struct",
			target:  new(int),
			wantErr: "non-nil pointer to a struct",
		},
		{
			name:    "unknown_parameter",
			target:  &simple{},
			input:   map[string]string{"first": "a", "second": "1", "bogus": "x"},
			wantErr: `unknown parameter "bogus"`,
		},
		{
			name:    "whitespace_only_required_parameter",
			target:  &simple{},
			input:   map[string]string{"first": "   ", "second": "1"},
			wantErr: `missing required parameter "first"`,
		},
		{
			name:    "invalid_int32_overflow",
			target:  &simple{},
			input:   map[string]string{"first": "a", "second": "999999999999"},
			wantErr: `invalid parameter "second"`,
		},
		{
			name:    "empty_item_in_list",
			target:  &simple{},
			input:   map[string]string{"first": "a", "second": "1", "list": "x,,y"},
			wantErr: `empty item in list`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := params.Parse(tc.target, tc.input)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Parse() error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}

	t.Run("does_not_mutate_target_on_error", func(t *testing.T) {
		got := simple{First: "orig", Second: 42}
		err := params.Parse(&got, map[string]string{"first": "changed", "second": "not-a-number"})
		if err == nil {
			t.Fatal("Expected error, got nil")
		}
		if got.First != "orig" || got.Second != 42 {
			t.Errorf("Target was mutated on error: got %+v, want {First:orig Second:42}", got)
		}
	})
}

func TestParseInvalidStructTags(t *testing.T) {
	tests := []struct {
		name    string
		target  any
		wantErr string
	}{
		{
			name: "unexported_field_with_tag",
			target: &struct {
				hidden string `param:"hidden"`
			}{},
			wantErr: "field must be exported",
		},
		{
			name: "empty_param_name",
			target: &struct {
				A string `param:",optional"`
			}{},
			wantErr: "invalid parameter name",
		},
		{
			name: "whitespace_in_param_name",
			target: &struct {
				A string `param:"a b"`
			}{},
			wantErr: "invalid parameter name",
		},
		{
			name: "duplicate_param_name",
			target: &struct {
				A string `param:"dup"`
				B string `param:"dup"`
			}{},
			wantErr: `duplicate parameter name "dup"`,
		},
		{
			name: "empty_option",
			target: &struct {
				A string `param:"a,"`
			}{},
			wantErr: "empty tag option",
		},
		{
			name: "unknown_option",
			target: &struct {
				A string `param:"a,unknown=1"`
			}{},
			wantErr: `unknown option "unknown"`,
		},
		{
			name: "duplicate_option",
			target: &struct {
				A int `param:"a,min=1,min=2"`
			}{},
			wantErr: `duplicate option "min"`,
		},
		{
			name: "optional_with_value",
			target: &struct {
				A string `param:"a,optional=true"`
			}{},
			wantErr: `does not take a value`,
		},
		{
			name: "allowpercent_on_non_float",
			target: &struct {
				A int `param:"a,allowpercent"`
			}{},
			wantErr: "only supported on float fields",
		},
		{
			name: "min_and_gt_together",
			target: &struct {
				A int `param:"a,min=0,gt=0"`
			}{},
			wantErr: `cannot specify both "min" and "gt"`,
		},
		{
			name: "max_and_lt_together",
			target: &struct {
				A int `param:"a,max=10,lt=10"`
			}{},
			wantErr: `cannot specify both "max" and "lt"`,
		},
		{
			name: "bounds_on_string",
			target: &struct {
				A string `param:"a,min=1"`
			}{},
			wantErr: "bounds are not supported",
		},
		{
			name: "invalid_min_duration",
			target: &struct {
				A time.Duration `param:"a,min=5sec"`
			}{},
			wantErr: `invalid min "5sec"`,
		},
		{
			name: "min_greater_than_max",
			target: &struct {
				A time.Duration `param:"a,min=10s,max=5s"`
			}{},
			wantErr: "conflicts with upper bound",
		},
		{
			name: "min_equals_lt",
			target: &struct {
				A int `param:"a,min=5,lt=5"`
			}{},
			wantErr: "conflicts with upper bound",
		},
		{
			name: "default_violates_min",
			target: &struct {
				A time.Duration `param:"a,min=10s,default=5s"`
			}{},
			wantErr: `invalid default "5s"`,
		},
		{
			name: "default_not_in_oneof",
			target: &struct {
				A string `param:"a,oneof=cpu|memory,default=disk"`
			}{},
			wantErr: `invalid default "disk"`,
		},
		{
			name: "empty_oneof_choice",
			target: &struct {
				A string `param:"a,oneof=cpu||memory"`
			}{},
			wantErr: "empty choice in oneof",
		},
		{
			name: "oneof_on_non_comparable_type",
			target: &struct {
				A *big.Rat `param:"a,optional,oneof=1/2|3/2"`
			}{},
			wantErr: "oneof is not supported",
		},
		{
			name: "unsupported_field_type",
			target: &struct {
				A map[string]string `param:"a"`
			}{},
			wantErr: "unsupported parameter type",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := params.Parse(tc.target, nil)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Parse() error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}
