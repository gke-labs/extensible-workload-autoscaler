package aggregation

import (
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

func TestParseDecayingDistribution(t *testing.T) {
	tests := []struct {
		name    string
		op      string
		want    *DecayingDistribution
		wantErr bool
	}{
		{
			name: "integer_bucket_with_space",
			op:   "DecayingDistribution(10, p99)",
			want: &DecayingDistribution{BucketSize: 10, Percentile: 0.99},
		},
		{
			name: "integer_bucket_without_space",
			op:   "DecayingDistribution(10,p99)",
			want: &DecayingDistribution{BucketSize: 10, Percentile: 0.99},
		},
		{
			name: "decimal_bucket",
			op:   "DecayingDistribution(0.1, p50)",
			want: &DecayingDistribution{BucketSize: 0.1, Percentile: 0.5},
		},
		{
			name: "binary_si_quantity",
			op:   "DecayingDistribution(100Mi, p95)",
			want: &DecayingDistribution{BucketSize: 100 * 1024 * 1024, Percentile: 0.95},
		},
		{
			name: "milli_quantity_and_fractional_percentile",
			op:   "DecayingDistribution(100m, p99.9)",
			want: &DecayingDistribution{BucketSize: 0.1, Percentile: 0.999},
		},
		{
			name: "decimal_si_quantity",
			op:   "DecayingDistribution(2k, p90)",
			want: &DecayingDistribution{BucketSize: 2000, Percentile: 0.9},
		},
		{
			name: "p0_boundary",
			op:   "DecayingDistribution(1, p0)",
			want: &DecayingDistribution{BucketSize: 1, Percentile: 0},
		},
		{
			name: "p100_boundary",
			op:   "DecayingDistribution(1, p100)",
			want: &DecayingDistribution{BucketSize: 1, Percentile: 1},
		},
		{
			name:    "uppercase_p_prefix",
			op:      "DecayingDistribution(1, P95)",
			wantErr: true,
		},
		{
			name: "extra_whitespace_around_args",
			op:   "DecayingDistribution( 0.5 , p75 )",
			want: &DecayingDistribution{BucketSize: 0.5, Percentile: 0.75},
		},
		{
			name:    "empty_string",
			op:      "",
			wantErr: true,
		},
		{
			name:    "other_operator",
			op:      "Max",
			wantErr: true,
		},
		{
			name:    "wrong_case_operator",
			op:      "decayingDistribution(10, p99)",
			wantErr: true,
		},
		{
			name:    "missing_parentheses",
			op:      "DecayingDistribution",
			wantErr: true,
		},
		{
			name:    "empty_parentheses",
			op:      "DecayingDistribution()",
			wantErr: true,
		},
		{
			name:    "missing_closing_paren",
			op:      "DecayingDistribution(10, p99",
			wantErr: true,
		},
		{
			name:    "trailing_characters",
			op:      "DecayingDistribution(10, p99)extra",
			wantErr: true,
		},
		{
			name:    "single_argument",
			op:      "DecayingDistribution(10)",
			wantErr: true,
		},
		{
			name:    "too_many_arguments",
			op:      "DecayingDistribution(10, p99, 1m)",
			wantErr: true,
		},
		{
			name:    "empty_bucket_size",
			op:      "DecayingDistribution(, p99)",
			wantErr: true,
		},
		{
			name:    "invalid_bucket_size",
			op:      "DecayingDistribution(not-a-quantity, p99)",
			wantErr: true,
		},
		{
			name:    "zero_bucket_size",
			op:      "DecayingDistribution(0, p99)",
			wantErr: true,
		},
		{
			name:    "negative_bucket_size",
			op:      "DecayingDistribution(-10, p99)",
			wantErr: true,
		},
		{
			name:    "empty_percentile",
			op:      "DecayingDistribution(10, )",
			wantErr: true,
		},
		{
			name:    "percentile_missing_p_prefix",
			op:      "DecayingDistribution(10, 99)",
			wantErr: true,
		},
		{
			name:    "percentile_only_p",
			op:      "DecayingDistribution(10, p)",
			wantErr: true,
		},
		{
			name:    "percentile_above_100",
			op:      "DecayingDistribution(10, p101)",
			wantErr: true,
		},
		{
			name:    "percentile_negative",
			op:      "DecayingDistribution(10, p-5)",
			wantErr: true,
		},
		{
			name:    "percentile_nan",
			op:      "DecayingDistribution(10, pNaN)",
			wantErr: true,
		},
		{
			name:    "percentile_inf",
			op:      "DecayingDistribution(10, pInf)",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseDecayingDistribution(tc.op)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ParseDecayingDistribution(%q) error = %v, wantErr %v", tc.op, err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if diff := cmp.Diff(tc.want, got, cmpopts.EquateApprox(0, 1e-9)); diff != "" {
				t.Errorf("ParseDecayingDistribution(%q) mismatch (-want +got):\n%s", tc.op, diff)
			}
		})
	}
}

func TestDecayingDistributionTimeWindow(t *testing.T) {
	type sample struct {
		offset time.Duration
		value  float64
	}

	tests := []struct {
		name       string
		op         string
		halfLife   time.Duration
		sampleType model.SampleType
		samples    []sample
		wantErr    bool
		wantOK     bool
		want       float64
	}{
		{
			name:       "empty_window",
			op:         "DecayingDistribution(1, p90)",
			halfLife:   time.Hour,
			sampleType: model.SampleTypeGauge,
			wantOK:     false,
		},
		{
			name:       "single_gauge_sample",
			op:         "DecayingDistribution(1, p90)",
			halfLife:   time.Hour,
			sampleType: model.SampleTypeGauge,
			samples:    []sample{{0, 5.5}},
			wantOK:     true,
			want:       6.0,
		},
		{
			name:       "kubernetes_quantity_bucket_size",
			op:         "DecayingDistribution(100Mi, p100)",
			halfLife:   time.Hour,
			sampleType: model.SampleTypeGauge,
			samples:    []sample{{0, 150 * 1024 * 1024}},
			wantOK:     true,
			want:       200 * 1024 * 1024,
		},
		{
			// Spike of 100 at t=0 has weight 0.25 after 2 half-lives; two samples of 10
			// at t=2*halfLife have weight 2.0 (total 2.25). p50 target is 1.125 -> bucket [10, 11).
			name:       "decay_reduces_old_spike_weight",
			op:         "DecayingDistribution(1, p50)",
			halfLife:   10 * time.Second,
			sampleType: model.SampleTypeGauge,
			samples: []sample{
				{0, 100.5},
				{20 * time.Second, 10.5},
				{20 * time.Second, 10.5},
			},
			wantOK: true,
			want:   11.0,
		},
		{
			// Same samples, but at p95 target is 2.25 * 0.95 = 2.1375 > 2.0 -> bucket [100, 101).
			name:       "high_percentile_retains_decayed_spike",
			op:         "DecayingDistribution(1, p95)",
			halfLife:   10 * time.Second,
			sampleType: model.SampleTypeGauge,
			samples: []sample{
				{0, 100.5},
				{20 * time.Second, 10.5},
				{20 * time.Second, 10.5},
			},
			wantOK: true,
			want:   101.0,
		},
		{
			name:       "rejects_counter_sample_type",
			op:         "DecayingDistribution(1, p90)",
			halfLife:   time.Hour,
			sampleType: model.SampleTypeCounter,
			wantErr:    true,
		},
		{
			name:       "rejects_histogram_sample_type",
			op:         "DecayingDistribution(1, p90)",
			halfLife:   time.Hour,
			sampleType: model.SampleTypeHistogram,
			wantErr:    true,
		},
		{
			name:       "rejects_non_positive_half_life",
			op:         "DecayingDistribution(1, p90)",
			halfLife:   0,
			sampleType: model.SampleTypeGauge,
			wantErr:    true,
		},
		{
			name:       "rejects_invalid_op",
			op:         "DecayingDistribution(invalid, p90)",
			halfLife:   time.Hour,
			sampleType: model.SampleTypeGauge,
			wantErr:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			def := pb.MetricDefinition_builder{
				Name: new("cpu"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new(tc.op),
						Window: durationpb.New(tc.halfLife),
					}.Build(),
				}.Build(),
			}.Build()

			w, err := NewTimeWindow(def, tc.sampleType)
			if (err != nil) != tc.wantErr {
				t.Fatalf("NewTimeWindow() error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			for _, s := range tc.samples {
				add(w, at(s.offset), s.value)
			}

			got, ok := w.Apply()
			if ok != tc.wantOK {
				t.Fatalf("Apply() ok = %v, want %v", ok, tc.wantOK)
			}
			if tc.wantOK && !cmp.Equal(got.Value, tc.want, cmpopts.EquateApprox(0, 1e-9)) {
				t.Errorf("Apply() value = %v, want %v", got.Value, tc.want)
			}
		})
	}
}

func TestDecayingDistributionPipeline(t *testing.T) {
	workload := map[string]*pb.PodState{
		"p1": pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(),
		"p2": pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build(),
	}

	def := pb.MetricDefinition_builder{
		Name: new("mem"),
		Aggregation: pb.Aggregation_builder{
			Temporal: pb.TemporalAggregation_builder{
				Op:     new("DecayingDistribution(10, p100)"),
				Window: durationpb.New(time.Hour),
			}.Build(),
			Series: []*pb.SeriesAggregation{
				pb.SeriesAggregation_builder{Op: new("Max"), Label: new(label.Pod)}.Build(),
			},
		}.Build(),
	}.Build()

	agg := CreateSeriesAggregation(def, model.SampleTypeGauge, "", nil)
	makeSeries := func(pod string, values ...float64) *model.Series {
		w, err := agg.NewTimeWindow(def, model.SampleTypeGauge)
		if err != nil {
			t.Fatalf("NewTimeWindow() = %v", err)
		}
		s := model.NewSeries("", map[string]string{label.Pod: pod}, model.SampleTypeGauge, w)
		for i, v := range values {
			ts := at(time.Duration(i) * time.Second)
			s.AddSample(model.Sample{Timestamp: ts, Value: v}, ts)
		}
		return s
	}

	// p1 p100 -> bucket [20, 30) => 30; p2 p100 -> bucket [50, 60) => 60; Max across pods => 60.
	s1 := makeSeries("p1", 15, 25)
	s2 := makeSeries("p2", 55, 12)

	res := agg.Reduce(slices.Values([]*model.Series{s1, s2}), workload, at(2*time.Second))
	if len(res) != 1 || len(res[0].labels) != 0 || res[0].sample.Value != 60 {
		t.Fatalf("Got %+v, want single global aggregate with value 60", res)
	}
}
