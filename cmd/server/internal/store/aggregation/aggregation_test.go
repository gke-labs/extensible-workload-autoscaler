package aggregation

import (
	stdcmp "cmp"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// t0 is the reference time of the tests.
var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// at returns the time d after t0.
func at(d time.Duration) time.Time {
	return t0.Add(d)
}

// add feeds a scalar sample measured at ts to w.
func add(w model.TimeWindow, ts time.Time, value float64) {
	w.AddSample(model.Sample{Timestamp: ts, Value: value})
}

func TestRateAggregation(t *testing.T) {
	type sample struct {
		offset time.Duration
		value  float64
	}
	tests := []struct {
		name       string
		window     time.Duration
		sampleType model.SampleType
		samples    []sample
		wantOK     bool
		want       float64
		wantLen    int
	}{
		{
			name:       "empty_window",
			window:     0,
			sampleType: model.SampleTypeGauge,
			wantOK:     false,
			wantLen:    0,
		},
		{
			name:       "single_sample",
			window:     0,
			sampleType: model.SampleTypeGauge,
			samples:    []sample{{0, 0}},
			wantOK:     false,
			wantLen:    1,
		},
		{
			name:       "instantaneous_rate_two_samples",
			window:     0,
			sampleType: model.SampleTypeGauge,
			samples:    []sample{{0, 0}, {10 * time.Second, 100}},
			wantOK:     true,
			want:       10.0,
			wantLen:    2,
		},
		{
			// (500 - 100) / 20s, rather than (500 - 0) / 30s.
			name:       "instantaneous_rate_last_two_samples",
			window:     0,
			sampleType: model.SampleTypeGauge,
			samples:    []sample{{0, 0}, {10 * time.Second, 100}, {30 * time.Second, 500}},
			wantOK:     true,
			want:       20.0,
			wantLen:    2,
		},
		{
			// The counter resets: it grew by 20 from zero over the last 10s.
			name:       "instantaneous_rate_counter_reset",
			window:     0,
			sampleType: model.SampleTypeCounter,
			samples:    []sample{{0, 100}, {10 * time.Second, 150}, {20 * time.Second, 20}},
			wantOK:     true,
			want:       2.0,
			wantLen:    2,
		},
		{
			// A positive window computes the rate between its oldest and newest samples.
			name:       "window_spans_all_samples",
			window:     time.Minute,
			sampleType: model.SampleTypeGauge,
			samples:    []sample{{0, 0}, {10 * time.Second, 100}, {30 * time.Second, 500}},
			wantOK:     true,
			want:       500.0 / 30,
			wantLen:    3,
		},
		{
			// The first sample falls out of the 1m window.
			name:       "window_drops_expired_sample",
			window:     time.Minute,
			sampleType: model.SampleTypeGauge,
			samples:    []sample{{0, 0}, {10 * time.Second, 100}, {30 * time.Second, 500}, {70 * time.Second, 900}},
			wantOK:     true,
			want:       800.0 / 60,
			wantLen:    3,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRateAggregation(tc.window, tc.sampleType)
			for _, s := range tc.samples {
				add(r, at(s.offset), s.value)
			}

			got, ok := r.Apply()
			if ok != tc.wantOK {
				t.Fatalf("Apply() ok = %v, want %v", ok, tc.wantOK)
			}
			if tc.wantOK && !cmp.Equal(got.Value, tc.want, cmpopts.EquateApprox(0, 1e-9)) {
				t.Errorf("Apply() value = %v, want %v", got.Value, tc.want)
			}
			if gotLen := r.Len(); gotLen != tc.wantLen {
				t.Errorf("Len() = %d, want %d", gotLen, tc.wantLen)
			}
		})
	}
}

func TestAddControlMetric(t *testing.T) {
	cm := pb.ControlMetrics_builder{
		Values:              make(map[string]float64),
		PodMetrics:          make(map[string]*pb.MetricValues),
		PodContainerMetrics: make(map[string]*pb.ContainerMetrics),
		ContainerMetrics: pb.ContainerMetrics_builder{
			ContainerMetrics: make(map[string]*pb.MetricValues),
		}.Build(),
	}.Build()

	AddControlMetric(cm, "global_m", []*SeriesAggregate{
		{sample: model.Sample{Value: 1.0}},
	})
	AddControlMetric(cm, "pod_m", []*SeriesAggregate{
		{labels: map[string]string{label.Pod: "p2"}, sample: model.Sample{Value: 20.0}},
		{labels: map[string]string{label.Pod: "p1"}, sample: model.Sample{Value: 10.0}},
	})
	AddControlMetric(cm, "container_m", []*SeriesAggregate{
		{labels: map[string]string{label.Container: "app"}, sample: model.Sample{Value: 5.0}},
	})
	AddControlMetric(cm, "pod_container_m", []*SeriesAggregate{
		{labels: map[string]string{label.Pod: "p1", label.Container: "app"}, sample: model.Sample{Value: 3.0}},
	})
	AddControlMetric(cm, "node_m", []*SeriesAggregate{
		{labels: map[string]string{"kubernetes.io/hostname": "node1"}, sample: model.Sample{Value: 7.0}},
	})

	want := pb.ControlMetrics_builder{
		Values: map[string]float64{
			"global_m": 1.0,
		},
		PodMetrics: map[string]*pb.MetricValues{
			"p1": pb.MetricValues_builder{Values: map[string]float64{"pod_m": 10.0}}.Build(),
			"p2": pb.MetricValues_builder{Values: map[string]float64{"pod_m": 20.0}}.Build(),
		},
		ContainerMetrics: pb.ContainerMetrics_builder{
			ContainerMetrics: map[string]*pb.MetricValues{
				"app": pb.MetricValues_builder{Values: map[string]float64{"container_m": 5.0}}.Build(),
			},
		}.Build(),
		PodContainerMetrics: map[string]*pb.ContainerMetrics{
			"p1": pb.ContainerMetrics_builder{
				ContainerMetrics: map[string]*pb.MetricValues{
					"app": pb.MetricValues_builder{Values: map[string]float64{"pod_container_m": 3.0}}.Build(),
				},
			}.Build(),
		},
		LabelledMetrics: []*pb.LabelledControlMetrics{
			pb.LabelledControlMetrics_builder{
				Name:  new("container_m"),
				Value: new(5.0),
				Labels: []*pb.MetricLabel{
					pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
				},
			}.Build(),
			pb.LabelledControlMetrics_builder{
				Name:  new("node_m"),
				Value: new(7.0),
				Labels: []*pb.MetricLabel{
					pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node1")}.Build(),
				},
			}.Build(),
			pb.LabelledControlMetrics_builder{
				Name:  new("pod_container_m"),
				Value: new(3.0),
				Labels: []*pb.MetricLabel{
					pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
					pb.MetricLabel_builder{Key: new(label.Pod), Value: new("p1")}.Build(),
				},
			}.Build(),
			pb.LabelledControlMetrics_builder{
				Name:  new("pod_m"),
				Value: new(10.0),
				Labels: []*pb.MetricLabel{
					pb.MetricLabel_builder{Key: new(label.Pod), Value: new("p1")}.Build(),
				},
			}.Build(),
			pb.LabelledControlMetrics_builder{
				Name:  new("pod_m"),
				Value: new(20.0),
				Labels: []*pb.MetricLabel{
					pb.MetricLabel_builder{Key: new(label.Pod), Value: new("p2")}.Build(),
				},
			}.Build(),
		},
	}.Build()

	cmpMetricLabel := func(a, b *pb.MetricLabel) int {
		if c := stdcmp.Compare(a.GetKey(), b.GetKey()); c != 0 {
			return c
		}
		return stdcmp.Compare(a.GetValue(), b.GetValue())
	}
	sortLabelledMetrics := cmp.Options{
		protocmp.SortRepeated(func(a, b *pb.MetricLabel) bool {
			return cmpMetricLabel(a, b) < 0
		}),
		protocmp.SortRepeated(func(a, b *pb.LabelledControlMetrics) bool {
			if a.GetName() != b.GetName() {
				return a.GetName() < b.GetName()
			}
			al := slices.Clone(a.GetLabels())
			bl := slices.Clone(b.GetLabels())
			slices.SortFunc(al, cmpMetricLabel)
			slices.SortFunc(bl, cmpMetricLabel)
			return slices.CompareFunc(al, bl, cmpMetricLabel) < 0
		}),
	}

	if diff := cmp.Diff(want, cm, protocmp.Transform(), sortLabelledMetrics); diff != "" {
		t.Errorf("AddControlMetric mismatch (-want +got):\n%s", diff)
	}
}

func TestPipelineSeriesAggregation(t *testing.T) {
	workload := map[string]*pb.PodState{
		"p1": pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(),
		"p2": pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build(),
	}

	newSeries := func(def *pb.MetricDefinition, labels map[string]string, samples ...model.Sample) *model.Series {
		w, err := NewTimeWindow(def, model.SampleTypeGauge)
		if err != nil {
			t.Fatalf("NewTimeWindow() = %v", err)
		}
		s := model.NewSeries("", labels, model.SampleTypeGauge, w)
		for _, sample := range samples {
			s.AddSample(sample, sample.Timestamp)
		}
		return s
	}

	t.Run("temporal Max then Sum container then Avg pod into global", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("cpu"),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("Max"),
					Window: durationpb.New(time.Minute),
				}.Build(),
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Sum"), Label: new(label.Container)}.Build(),
					pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
				},
			}.Build(),
		}.Build()

		agg := CreateSeriesAggregation(def)
		s1 := newSeries(def, map[string]string{label.Pod: "p1", label.Container: "app"},
			model.Sample{Timestamp: t0, Value: 10}, model.Sample{Timestamp: at(10 * time.Second), Value: 20})
		s2 := newSeries(def, map[string]string{label.Pod: "p1", label.Container: "sidecar"},
			model.Sample{Timestamp: t0, Value: 6}, model.Sample{Timestamp: at(10 * time.Second), Value: 4})
		s3 := newSeries(def, map[string]string{label.Pod: "p2", label.Container: "app"},
			model.Sample{Timestamp: t0, Value: 14})

		res := agg.Reduce(slices.Values([]*model.Series{s1, s2, s3}), workload, at(10*time.Second))
		// p1: max(10,20) + max(6,4) = 26; p2: max(14) = 14; avg(26, 14) = 20.
		if len(res) != 1 || len(res[0].labels) != 0 || res[0].sample.Value != 20 {
			t.Fatalf("got %+v, want single global aggregate with value 20", res)
		}
		// Original series labels must remain untouched.
		if s1.Labels[label.Container] != "app" || s1.Labels[label.Pod] != "p1" {
			t.Errorf("Series.Labels mutated: %v", s1.Labels)
		}
	})

	t.Run("temporal Avg preserves remaining custom label", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("cpu"),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("Avg"),
					Window: durationpb.New(time.Minute),
				}.Build(),
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Sum"), Label: new(label.Container)}.Build(),
					pb.SeriesAggregation_builder{Op: new("Max"), Label: new(label.Pod)}.Build(),
				},
			}.Build(),
		}.Build()

		agg := CreateSeriesAggregation(def)
		s1 := newSeries(def, map[string]string{label.Pod: "p1", label.Container: "app", "kubernetes.io/hostname": "node1"},
			model.Sample{Timestamp: t0, Value: 10}, model.Sample{Timestamp: at(10 * time.Second), Value: 20}) // avg 15
		s2 := newSeries(def, map[string]string{label.Pod: "p1", label.Container: "sidecar", "kubernetes.io/hostname": "node1"},
			model.Sample{Timestamp: t0, Value: 5}) // avg 5 -> p1 sum = 20
		s3 := newSeries(def, map[string]string{label.Pod: "p2", label.Container: "app", "kubernetes.io/hostname": "node2"},
			model.Sample{Timestamp: t0, Value: 30}) // avg 30 -> p2 sum = 30

		res := agg.Reduce(slices.Values([]*model.Series{s1, s2, s3}), workload, at(10*time.Second))
		got := make(map[string]float64, len(res))
		for _, a := range res {
			if len(a.labels) != 1 {
				t.Fatalf("expected 1 remaining label, got %v", a.labels)
			}
			got[a.labels["kubernetes.io/hostname"]] = a.sample.Value
		}
		want := map[string]float64{"node1": 20, "node2": 30}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("remaining node aggregates mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("empty label drops all remaining labels", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("reqs"),
			Aggregation: pb.Aggregation_builder{
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Sum")}.Build(),
				},
			}.Build(),
		}.Build()

		agg := CreateSeriesAggregation(def)
		s1 := newSeries(def, map[string]string{label.Pod: "p1", "method": "GET"}, model.Sample{Timestamp: t0, Value: 10})
		s2 := newSeries(def, map[string]string{label.Pod: "p2", "method": "POST"}, model.Sample{Timestamp: t0, Value: 25})

		res := agg.Reduce(slices.Values([]*model.Series{s1, s2}), workload, t0)
		if len(res) != 1 || len(res[0].labels) != 0 || res[0].sample.Value != 35 {
			t.Errorf("got %+v, want global value 35", res)
		}
	})

	t.Run("omitted_aggregation_uses_latest_without_series_aggregation", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("external_metric"),
		}.Build()

		agg := CreateSeriesAggregation(def)
		s := newSeries(def, nil,
			model.Sample{Timestamp: t0, Value: 10},
			model.Sample{Timestamp: at(10 * time.Second), Value: 42},
		)

		res := agg.Reduce(slices.Values([]*model.Series{s}), workload, at(10*time.Second))
		if len(res) != 1 || len(res[0].labels) != 0 || res[0].sample.Value != 42 {
			t.Errorf("Got %+v, want single global aggregate with latest value 42", res)
		}
	})

	t.Run("temporal_rate_then_sum_path_then_avg_pod", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name: new("qps"),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("Rate"),
					Window: durationpb.New(time.Minute),
				}.Build(),
				Series: []*pb.SeriesAggregation{
					pb.SeriesAggregation_builder{Op: new("Sum"), Label: new("path")}.Build(),
					pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
				},
			}.Build(),
		}.Build()

		newCounterSeries := func(labels map[string]string, samples ...model.Sample) *model.Series {
			w, err := NewTimeWindow(def, model.SampleTypeCounter)
			if err != nil {
				t.Fatalf("NewTimeWindow() failed: %v", err)
			}
			s := model.NewSeries("", labels, model.SampleTypeCounter, w)
			for _, sample := range samples {
				s.AddSample(sample, sample.Timestamp)
			}
			return s
		}

		agg := CreateSeriesAggregation(def)
		// p1 "/": 100 -> 200 in 10s = 10/s; p1 "/burn": 50 -> 20 (reset) in 10s = 2/s => p1 sum = 12/s.
		s1 := newCounterSeries(map[string]string{label.Pod: "p1", "path": "/"},
			model.Sample{Timestamp: t0, Value: 100}, model.Sample{Timestamp: at(10 * time.Second), Value: 200})
		s2 := newCounterSeries(map[string]string{label.Pod: "p1", "path": "/burn"},
			model.Sample{Timestamp: t0, Value: 50}, model.Sample{Timestamp: at(10 * time.Second), Value: 20})
		// p2 "/": 0 -> 80 in 10s = 8/s => avg(12, 8) = 10/s.
		s3 := newCounterSeries(map[string]string{label.Pod: "p2", "path": "/"},
			model.Sample{Timestamp: t0, Value: 0}, model.Sample{Timestamp: at(10 * time.Second), Value: 80})

		res := agg.Reduce(slices.Values([]*model.Series{s1, s2, s3}), workload, at(10*time.Second))
		if len(res) != 1 || len(res[0].labels) != 0 || !cmp.Equal(res[0].sample.Value, 10.0, cmpopts.EquateApprox(0, 1e-9)) {
			t.Errorf("Got %+v, want single global aggregate with value 10", res)
		}
	})
}

func TestRateTemporalTimeWindow(t *testing.T) {
	type sample struct {
		offset time.Duration
		value  float64
	}
	tests := []struct {
		name       string
		window     time.Duration
		sampleType model.SampleType
		samples    []sample
		wantErr    bool
		wantOK     bool
		want       float64
	}{
		{
			name:       "counter_rate_over_window",
			window:     time.Minute,
			sampleType: model.SampleTypeCounter,
			samples:    []sample{{0, 100}, {10 * time.Second, 250}},
			wantOK:     true,
			want:       15.0,
		},
		{
			name:       "counter_reset_handled",
			window:     time.Minute,
			sampleType: model.SampleTypeCounter,
			samples:    []sample{{0, 100}, {10 * time.Second, 150}, {20 * time.Second, 20}, {30 * time.Second, 60}},
			wantOK:     true,
			want:       110.0 / 30.0,
		},
		{
			name:       "rejects_gauge_sample_type",
			window:     time.Minute,
			sampleType: model.SampleTypeGauge,
			wantErr:    true,
		},
		{
			name:       "rejects_histogram_sample_type",
			window:     time.Minute,
			sampleType: model.SampleTypeHistogram,
			wantErr:    true,
		},
		{
			name:       "rejects_zero_window",
			window:     0,
			sampleType: model.SampleTypeCounter,
			wantErr:    true,
		},
		{
			name:       "rejects_negative_window",
			window:     -time.Second,
			sampleType: model.SampleTypeCounter,
			wantErr:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			def := pb.MetricDefinition_builder{
				Name: new("qps"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("Rate"),
						Window: durationpb.New(tc.window),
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

func TestRestoreHistogramCompatibility(t *testing.T) {
	makeHist := func(halfLife time.Duration, bucketSize float64) *model.DecayingHistogram {
		h, err := model.NewDecayingHistogram(t0, halfLife, bucketSize)
		if err != nil {
			t.Fatal(err)
		}
		h.Add(5.0, t0)
		return h
	}

	for _, tc := range []struct {
		name    string
		hist    *model.DecayingHistogram
		wantErr bool
	}{
		{name: "matching", hist: makeHist(time.Hour, 1.0), wantErr: false},
		{name: "nil_histogram", hist: nil, wantErr: true},
		{name: "half_life_mismatch", hist: makeHist(2*time.Hour, 1.0), wantErr: true},
		{name: "bucket_size_mismatch", hist: makeHist(time.Hour, 2.0), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, err := NewDecayingDistributionTimeWindow(time.Hour, &DecayingDistribution{BucketSize: 1.0, Percentile: 0.9})
			if err != nil {
				t.Fatal(err)
			}
			err = w.RestoreHistogram(tc.hist)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("RestoreHistogram() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestAddControlMetricDeterministicOrder(t *testing.T) {
	makeCM := func() *pb.ControlMetrics {
		cm := pb.ControlMetrics_builder{
			Values:              make(map[string]float64),
			PodMetrics:          make(map[string]*pb.MetricValues),
			PodContainerMetrics: make(map[string]*pb.ContainerMetrics),
			ContainerMetrics: pb.ContainerMetrics_builder{
				ContainerMetrics: make(map[string]*pb.MetricValues),
			}.Build(),
		}.Build()
		AddControlMetric(cm, "memory", []*SeriesAggregate{
			{labels: map[string]string{label.Container: "app", label.Hostname: "node-b"}, sample: model.Sample{Value: 200}},
			{labels: map[string]string{label.Hostname: "node-a", label.Container: "app"}, sample: model.Sample{Value: 100}},
		})
		AddControlMetric(cm, "cpu", []*SeriesAggregate{
			{labels: map[string]string{label.Container: "sidecar", label.Hostname: "node-b"}, sample: model.Sample{Value: 0.2}},
			{labels: map[string]string{label.Hostname: "node-a", label.Container: "app"}, sample: model.Sample{Value: 0.1}},
		})
		return cm
	}

	first := makeCM()
	for range 25 {
		got := makeCM()
		if diff := cmp.Diff(first, got, protocmp.Transform()); diff != "" {
			t.Fatalf("AddControlMetric() produced non-deterministic proto ordering (-first +got):\n%s", diff)
		}
	}
	if len(first.GetLabelledMetrics()) != 4 {
		t.Fatalf("len(LabelledMetrics) = %d, want 4", len(first.GetLabelledMetrics()))
	}
	if first.GetLabelledMetrics()[0].GetName() != "cpu" || first.GetLabelledMetrics()[0].GetLabels()[0].GetKey() != label.Hostname {
		t.Errorf("Expected sorted (name, label key) order, got %+v", first.GetLabelledMetrics()[0])
	}
}
