package store

import (
	"testing"
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// t0 is the reference time of the tests.
var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// noTimestamp leaves a sample without a timestamp of its own, so that it
// defaults to the request (ingestion) timestamp.
var noTimestamp time.Time

// at returns the time d after t0.
func at(d time.Duration) time.Time {
	return t0.Add(d)
}

// readyPods returns a workload of ready pods with the given names.
func readyPods(names ...string) map[string]*pb.PodState {
	workload := make(map[string]*pb.PodState, len(names))
	for _, name := range names {
		workload[name] = pb.PodState_builder{Name: new(name), IsReady: new(true)}.Build()
	}
	return workload
}

// newSample returns a gauge sample measured at ts.
func newSample(name string, ts time.Time, val float64) *pb.MetricSample {
	b := pb.MetricSample_builder{Name: new(name), Gauge: new(val)}
	if !ts.IsZero() {
		b.Timestamp = timestamppb.New(ts)
	}
	return b.Build()
}

// newCounterSample returns a counter sample measured at ts.
func newCounterSample(name string, ts time.Time, val float64) *pb.MetricSample {
	b := pb.MetricSample_builder{Name: new(name), Counter: new(val)}
	if !ts.IsZero() {
		b.Timestamp = timestamppb.New(ts)
	}
	return b.Build()
}

// ingestSample ingests m, as reported by pod-a at ingestTime.
func ingestSample(t *testing.T, ms *MetricStore, policy *pb.Policy, m *pb.MetricSample, ingestTime time.Time) {
	t.Helper()
	batches := []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-a"), Samples: []*pb.MetricSample{m}}.Build()}
	if err := ms.IngestMetrics(policy, readyPods("pod-a"), batches, ingestTime); err != nil {
		t.Fatalf("IngestMetrics() = %v", err)
	}
}

// onlySeries returns the single series recorded for metric name.
func onlySeries(t *testing.T, ms *MetricStore, name string) *model.Series {
	t.Helper()
	metric := ms.Series[metricID{name: name}]
	if metric == nil || len(metric.Series) != 1 {
		t.Fatalf("got %v for %q, want a single series", metric, name)
	}
	for _, ser := range metric.Series {
		return ser
	}
	return nil
}

// apply returns the temporal aggregate of ser, failing if there is none.
func apply(t *testing.T, ser *model.Series) model.Sample {
	t.Helper()
	s, ok := ser.TimeWindow.Apply()
	if !ok {
		t.Fatalf("TimeWindow.Apply() reported no value")
	}
	return s
}

// newRatePolicy returns a policy with a single rate metric, computed over a
// one minute window.
func newRatePolicy(name string) *pb.Policy {
	return newRateWindowPolicy(name, time.Minute)
}

// newRateWindowPolicy returns a policy with a single rate metric, computed
// over the given window.
func newRateWindowPolicy(name string, window time.Duration) *pb.Policy {
	return pb.Policy_builder{Metrics: []*pb.MetricDefinition{
		pb.MetricDefinition_builder{Name: new(name), Rate: pb.Rate_builder{Window: durationpb.New(window)}.Build()}.Build(),
	}}.Build()
}

func newGaugePolicy(name string) *pb.Policy {
	return pb.Policy_builder{Metrics: []*pb.MetricDefinition{
		pb.MetricDefinition_builder{Name: new(name), Gauge: pb.Gauge_builder{}.Build()}.Build(),
	}}.Build()
}

func newDeprecatedDecayingDistributionPolicy(name string) *pb.Policy {
	return pb.Policy_builder{Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{
		Name: new(name),
		DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{
			HalfLife:   durationpb.New(time.Hour),
			BucketSize: new("0.1"),
		}.Build(),
	}.Build()}}.Build()
}

func TestSampleTimestamp(t *testing.T) {
	tests := []struct {
		name   string
		ts     time.Time
		want   time.Time
		wantOK bool
	}{
		{name: "unset defaults to ingest time", ts: noTimestamp, want: t0, wantOK: true},
		{name: "past is kept", ts: at(-30 * time.Second), want: at(-30 * time.Second), wantOK: true},
		{name: "equal is kept", ts: t0, want: t0, wantOK: true},
		{name: "slightly ahead is kept", ts: at(maxSampleLead), want: at(maxSampleLead), wantOK: true},
		{name: "far ahead is invalid", ts: at(maxSampleLead + time.Second), wantOK: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := sampleTimestamp(newSample("m", tc.ts, 0), t0)
			if ok != tc.wantOK {
				t.Fatalf("sampleTimestamp() ok = %v, want %v", ok, tc.wantOK)
			}
			if ok && !got.Equal(tc.want) {
				t.Errorf("sampleTimestamp() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIngest_RateDefaultsToIngestTime(t *testing.T) {
	policy := newRatePolicy("reqs")
	ms := NewMetricStore()

	ingestSample(t, ms, policy, newSample("reqs", noTimestamp, 0), t0)
	ingestSample(t, ms, policy, newSample("reqs", noTimestamp, 100), at(10*time.Second))

	ser := onlySeries(t, ms, "reqs")
	if got, want := apply(t, ser).Value, 10.0; got != want {
		t.Errorf("rate = %v, want %v", got, want)
	}
	if got, want := ser.LastRaw.Timestamp, at(10*time.Second); !got.Equal(want) {
		t.Errorf("LastRaw.Timestamp = %v, want %v", got, want)
	}
}

func TestIngest_CounterRate(t *testing.T) {
	policy := newRatePolicy("reqs")
	ms := NewMetricStore()

	ingestSample(t, ms, policy, newCounterSample("reqs", t0, 100), t0)
	ingestSample(t, ms, policy, newCounterSample("reqs", at(10*time.Second), 150), at(10*time.Second))

	ser := onlySeries(t, ms, "reqs")
	if got, want := ser.Type, model.SampleTypeCounter; got != want {
		t.Errorf("Type = %v, want %v", got, want)
	}
	if got, want := apply(t, ser).Value, 5.0; got != want {
		t.Errorf("rate = %v, want %v", got, want)
	}
}

func TestIngest_CounterReset(t *testing.T) {
	policy := newRatePolicy("reqs")
	ms := NewMetricStore()

	// The counter resets between the second and the third sample (e.g. its
	// source restarted): it grew by 50, then by 20 from zero, then by 40.
	ingestSample(t, ms, policy, newCounterSample("reqs", t0, 100), t0)
	ingestSample(t, ms, policy, newCounterSample("reqs", at(10*time.Second), 150), at(10*time.Second))
	ingestSample(t, ms, policy, newCounterSample("reqs", at(20*time.Second), 20), at(20*time.Second))
	ingestSample(t, ms, policy, newCounterSample("reqs", at(30*time.Second), 60), at(30*time.Second))

	ser := onlySeries(t, ms, "reqs")
	if got, want := apply(t, ser).Value, 110.0/30; !cmp.Equal(got, want, cmpopts.EquateApprox(0, 1e-9)) {
		t.Errorf("rate = %v, want %v", got, want)
	}
}

func TestIngest_InstantaneousRate(t *testing.T) {
	// A zero window computes the rate between the last two samples.
	policy := newRateWindowPolicy("reqs", 0)
	ms := NewMetricStore()

	ingestSample(t, ms, policy, newCounterSample("reqs", t0, 0), t0)
	ingestSample(t, ms, policy, newCounterSample("reqs", at(10*time.Second), 100), at(10*time.Second))
	ingestSample(t, ms, policy, newCounterSample("reqs", at(30*time.Second), 500), at(30*time.Second))

	ser := onlySeries(t, ms, "reqs")
	// (500 - 100) / 20s, rather than (500 - 0) / 30s.
	if got, want := apply(t, ser).Value, 20.0; got != want {
		t.Errorf("rate = %v, want %v", got, want)
	}
}

func TestIngest_GaugeDecreaseIsNotAReset(t *testing.T) {
	policy := newRatePolicy("temperature")
	ms := NewMetricStore()

	// A gauge may go down: its rate of change is simply negative.
	ingestSample(t, ms, policy, newSample("temperature", t0, 100), t0)
	ingestSample(t, ms, policy, newSample("temperature", at(10*time.Second), 20), at(10*time.Second))

	ser := onlySeries(t, ms, "temperature")
	if got, want := apply(t, ser).Value, -8.0; got != want {
		t.Errorf("rate = %v, want %v", got, want)
	}
}

func TestIngest_CounterAsGauge(t *testing.T) {
	// A gauge metric fed with a counter reports its latest value, i.e. the
	// total counted so far.
	policy := newGaugePolicy("total")
	ms := NewMetricStore()

	ingestSample(t, ms, policy, newCounterSample("total", t0, 100), t0)
	ingestSample(t, ms, policy, newCounterSample("total", at(10*time.Second), 150), at(10*time.Second))

	ser := onlySeries(t, ms, "total")
	if got, want := apply(t, ser).Value, 150.0; got != want {
		t.Errorf("value = %v, want %v", got, want)
	}
}

func TestIngest_CounterDeprecatedDecayingDistributionReset(t *testing.T) {
	// A decaying distribution of the rate of a counter accounts for its
	// resets too.
	policy := pb.Policy_builder{Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{
		Name: new("reqs"),
		DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{
			HalfLife:   durationpb.New(time.Hour),
			BucketSize: new("1"),
			Percentile: new("p50"),
			Rate:       durationpb.New(time.Minute),
		}.Build(),
	}.Build()}}.Build()
	ms := NewMetricStore()

	ingestSample(t, ms, policy, newCounterSample("reqs", t0, 0), t0)
	// +100 in 10s: a rate of 10/s is observed.
	ingestSample(t, ms, policy, newCounterSample("reqs", at(10*time.Second), 100), at(10*time.Second))
	// Reset, then +20: (100 + 20) in 20s, a rate of 6/s is observed, rather
	// than (20 - 0) / 20s = 1/s.
	ingestSample(t, ms, policy, newCounterSample("reqs", at(20*time.Second), 20), at(20*time.Second))

	hist := apply(t, onlySeries(t, ms, "reqs")).DecayingHistogram
	if got, want := hist.TotalWeight, 2.0; !cmp.Equal(got, want, cmpopts.EquateApprox(0, 0.01)) {
		t.Errorf("TotalWeight = %v, want ~%v", got, want)
	}
	// The p50 falls in the bucket of the lowest observation, [6, 7).
	if got, want := hist.Percentile(0.5, hist.ReferenceTime), 7.0; got != want {
		t.Errorf("p50 = %v, want %v", got, want)
	}
}

func TestIngest_SampleWithoutDataIsDropped(t *testing.T) {
	policy := newGaugePolicy("queue")
	ms := NewMetricStore()

	// A sample without data has no effect: it does not even create its series.
	ingestSample(t, ms, policy, pb.MetricSample_builder{Name: new("queue"), Timestamp: timestamppb.New(t0)}.Build(), t0)
	if metric := ms.Series[metricID{name: "queue"}]; !metric.isEmpty() {
		t.Errorf("got %v for a sample without data, want no series", metric)
	}

	// Valid samples are still recorded.
	ingestSample(t, ms, policy, newSample("queue", at(10*time.Second), 2), at(10*time.Second))
	if got, want := apply(t, onlySeries(t, ms, "queue")).Value, 2.0; got != want {
		t.Errorf("value = %v, want %v", got, want)
	}
}

func TestIngest_SampleOfAnotherTypeIsDropped(t *testing.T) {
	policy := newRatePolicy("reqs")
	ms := NewMetricStore()

	ingestSample(t, ms, policy, newSample("reqs", t0, 0), t0)
	ingestSample(t, ms, policy, newSample("reqs", at(10*time.Second), 100), at(10*time.Second))
	ser := onlySeries(t, ms, "reqs")
	if got, want := ser.Type, model.SampleTypeGauge; got != want {
		t.Fatalf("Type = %v, want %v", got, want)
	}

	// The source now reports the metric as a counter: the sample is of
	// another type than the series, and is dropped without keeping the series
	// alive.
	ingestSample(t, ms, policy, newCounterSample("reqs", at(20*time.Second), 1000), at(20*time.Second))
	if got, want := apply(t, ser).Value, 10.0; got != want {
		t.Errorf("rate = %v, want %v", got, want)
	}
	if got, want := ser.LastRaw.Timestamp, at(10*time.Second); !got.Equal(want) {
		t.Errorf("LastRaw.Timestamp = %v, want %v", got, want)
	}
	if got, want := ser.LastIngested, at(10*time.Second); !got.Equal(want) {
		t.Errorf("LastIngested = %v, want %v", got, want)
	}

	// Once the series is garbage collected, it is recreated for the new type.
	now := at(10*time.Second + seriesRetention + time.Second)
	ms.gcSeries(now)
	ingestSample(t, ms, policy, newCounterSample("reqs", now, 1000), now)
	if got, want := onlySeries(t, ms, "reqs").Type, model.SampleTypeCounter; got != want {
		t.Errorf("after GC: Type = %v, want %v", got, want)
	}
}

func TestIngest_HistogramDefaultsToIngestTime(t *testing.T) {
	policy := pb.Policy_builder{Metrics: []*pb.MetricDefinition{
		pb.MetricDefinition_builder{Name: new("latency"), Distribution: pb.Distribution_builder{Percentile: new("p90")}.Build()}.Build(),
	}}.Build()
	ms := NewMetricStore()

	hist := func(count uint64) *pb.MetricSample {
		return pb.MetricSample_builder{Name: new("latency"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1": count}}.Build()}.Build()
	}
	ingestSample(t, ms, policy, hist(0), t0)
	ingestSample(t, ms, policy, hist(100), at(10*time.Second))

	ser := onlySeries(t, ms, "latency")
	if diff := cmp.Diff(map[string]float64{"1": 10}, apply(t, ser).Distribution.Buckets); diff != "" {
		t.Errorf("bucket rates mismatch (-want +got):\n%s", diff)
	}
}

func TestIngest_LaggingSource(t *testing.T) {
	policy := newRatePolicy("reqs")
	ms := NewMetricStore()

	// The source lags 90s behind the collection, more than the rate window.
	const lag = 90 * time.Second
	ingestSample(t, ms, policy, newSample("reqs", at(-lag), 0), t0)
	ingestSample(t, ms, policy, newSample("reqs", at(30*time.Second-lag), 300), at(30*time.Second))

	ser := onlySeries(t, ms, "reqs")
	// The window follows the source's clock, so the rate is still computed,
	// over the measurement interval.
	if got, want := apply(t, ser).Value, 10.0; got != want {
		t.Errorf("rate = %v, want %v", got, want)
	}
	if got, want := ser.LastRaw.Timestamp, at(30*time.Second-lag); !got.Equal(want) {
		t.Errorf("LastRaw.Timestamp = %v, want %v", got, want)
	}
	if got, want := ser.LastIngested, at(30*time.Second); !got.Equal(want) {
		t.Errorf("LastIngested = %v, want %v", got, want)
	}
}

func TestIngest_LeadingSource(t *testing.T) {
	policy := newRatePolicy("reqs")
	ms := NewMetricStore()

	// The source's clock runs 15s ahead of the collector's, and the source
	// measures every 8s while the collector scrapes every 10s.
	const skew = 15 * time.Second
	ingestSample(t, ms, policy, newSample("reqs", at(skew), 1), t0)
	ingestSample(t, ms, policy, newSample("reqs", at(skew+8*time.Second), 2), at(10*time.Second))

	// The rate is computed over the source's measurement interval, not over
	// the collection interval.
	ser := onlySeries(t, ms, "reqs")
	if got, want := apply(t, ser).Value, 1.0/8; got != want {
		t.Errorf("rate = %v, want %v", got, want)
	}
}

func TestIngest_FarFutureSampleIsDropped(t *testing.T) {
	policy := newGaugePolicy("queue")
	ms := NewMetricStore()

	// An invalid timestamp must not cause the following samples to be dropped
	// as out of order.
	ingestSample(t, ms, policy, newSample("queue", at(time.Hour), 1), t0)
	ingestSample(t, ms, policy, newSample("queue", at(5*time.Second), 2), at(10*time.Second))

	ser := onlySeries(t, ms, "queue")
	if got, want := ser.LastRaw.Timestamp, at(5*time.Second); !got.Equal(want) {
		t.Errorf("LastRaw.Timestamp = %v, want %v", got, want)
	}
	if got, want := apply(t, ser).Value, 2.0; got != want {
		t.Errorf("value = %v, want %v", got, want)
	}
}

func TestIngest_OutOfOrderRequests(t *testing.T) {
	policy := newGaugePolicy("queue")
	ms := NewMetricStore()

	ingestSample(t, ms, policy, newSample("queue", at(10*time.Second), 1), at(10*time.Second))
	// An older request delivered late. Its sample is newer (the source's
	// clock runs ahead) and is recorded, but the request must not move the
	// liveness of the series back.
	ingestSample(t, ms, policy, newSample("queue", at(20*time.Second), 2), at(5*time.Second))

	ser := onlySeries(t, ms, "queue")
	if got, want := ser.LastIngested, at(10*time.Second); !got.Equal(want) {
		t.Errorf("LastIngested = %v, want %v", got, want)
	}
	if got, want := apply(t, ser).Value, 2.0; got != want {
		t.Errorf("value = %v, want %v", got, want)
	}
}

func TestGCSeries_KeepsLaggingSources(t *testing.T) {
	policy := newGaugePolicy("queue")
	ms := NewMetricStore()

	// The source lags more than the retention period behind the collection.
	ingested := at(2 * seriesRetention)
	ingestSample(t, ms, policy, newSample("queue", t0, 1), ingested)

	ms.gcSeries(ingested.Add(seriesRetention))
	onlySeries(t, ms, "queue") // Still reported: kept.

	ms.gcSeries(ingested.Add(seriesRetention + time.Second))
	if _, ok := ms.Series[metricID{name: "queue"}]; ok {
		t.Errorf("series not garbage collected after %v without being reported", seriesRetention)
	}
}

func TestIngestSameTimestampRecorded(t *testing.T) {
	policy := newRatePolicy("reqs")
	ms := NewMetricStore()

	ingestSample(t, ms, policy, newSample("reqs", t0, 0), t0)
	ingestSample(t, ms, policy, newSample("reqs", at(10*time.Second), 100), at(10*time.Second))
	// A sample carrying the same timestamp is recorded without resetting LastRawWindow.
	ingestSample(t, ms, policy, newSample("reqs", at(10*time.Second), 200), at(20*time.Second))

	ser := onlySeries(t, ms, "reqs")
	if got, want := apply(t, ser).Value, 20.0; got != want {
		t.Errorf("rate = %v, want %v", got, want)
	}
	if got, want := ser.LastRaw.Value, 200.0; got != want {
		t.Errorf("LastRaw.Value = %v, want %v", got, want)
	}
	if got, want := ser.LastRawWindow, 10*time.Second; got != want {
		t.Errorf("LastRawWindow = %v, want %v", got, want)
	}
	if got, want := ser.LastIngested, at(20*time.Second); !got.Equal(want) {
		t.Errorf("LastIngested = %v, want %v", got, want)
	}

	// An older timestamp is dropped.
	ingestSample(t, ms, policy, newSample("reqs", at(5*time.Second), 300), at(30*time.Second))
	if got, want := apply(t, ser).Value, 20.0; got != want {
		t.Errorf("after out of order: rate = %v, want %v", got, want)
	}
	if got, want := ser.LastRaw.Value, 200.0; got != want {
		t.Errorf("after out of order: LastRaw.Value = %v, want %v", got, want)
	}
	if got, want := ser.LastIngested, at(20*time.Second); !got.Equal(want) {
		t.Errorf("after out of order: LastIngested = %v, want %v", got, want)
	}
}

func TestIngestDeprecatedDecayingDistributionSameTimestampAndOutOfOrder(t *testing.T) {
	policy := newDeprecatedDecayingDistributionPolicy("cpu")
	ms := NewMetricStore()
	totalWeight := func(ser *model.Series) float64 {
		return apply(t, ser).DecayingHistogram.TotalWeight
	}

	ingestSample(t, ms, policy, newSample("cpu", at(-10*time.Second), 1), t0)
	ser := onlySeries(t, ms, "cpu")
	if got, want := totalWeight(ser), 1.0; got != want {
		t.Errorf("TotalWeight = %v, want %v", got, want)
	}

	// Same timestamp: recorded in the histogram and updates LastRaw.
	ingestSample(t, ms, policy, newSample("cpu", at(-10*time.Second), 3), at(10*time.Second))
	if got, want := totalWeight(ser), 2.0; got != want {
		t.Errorf("after same timestamp: TotalWeight = %v, want %v", got, want)
	}
	if got, want := ser.LastRaw.Value, 3.0; got != want {
		t.Errorf("after same timestamp: LastRaw.Value = %v, want %v", got, want)
	}
	if got, want := ser.LastIngested, at(10*time.Second); !got.Equal(want) {
		t.Errorf("after same timestamp: LastIngested = %v, want %v", got, want)
	}

	// Out of order: dropped entirely.
	ingestSample(t, ms, policy, newSample("cpu", at(-15*time.Second), 5), at(20*time.Second))
	if got, want := totalWeight(ser), 2.0; got != want {
		t.Errorf("after out of order: TotalWeight = %v, want %v", got, want)
	}
	if got, want := ser.LastIngested, at(10*time.Second); !got.Equal(want) {
		t.Errorf("after out of order: LastIngested = %v, want %v", got, want)
	}

	// New sample: added at its measurement time.
	ingestSample(t, ms, policy, newSample("cpu", t0, 2), at(30*time.Second))
	if got, want := totalWeight(ser), 3.0; !cmp.Equal(got, want, cmpopts.EquateApprox(0, 0.01)) {
		t.Errorf("after new sample: TotalWeight = %v, want ~%v", got, want)
	}
	if got, want := apply(t, ser).DecayingHistogram.ReferenceTime, t0; !got.Equal(want) {
		t.Errorf("after new sample: ReferenceTime = %v, want %v", got, want)
	}
}

func TestIngestSharedDeprecatedDecayingDistributionSameTimestamp(t *testing.T) {
	// Global decaying distributions share a single workload-wide histogram
	// between all the series.
	policy := newDeprecatedDecayingDistributionPolicy("cpu")
	ms := NewMetricStore()
	ingestPods := func(ingestTime time.Time) {
		t.Helper()
		batches := []*pb.MetricBatch{
			pb.MetricBatch_builder{PodName: new("pod-a"), Samples: []*pb.MetricSample{newSample("cpu", t0, 1)}}.Build(),
			pb.MetricBatch_builder{PodName: new("pod-b"), Samples: []*pb.MetricSample{newSample("cpu", t0, 2)}}.Build(),
		}
		if err := ms.IngestMetrics(policy, readyPods("pod-a", "pod-b"), batches, ingestTime); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}
	}
	totalWeight := func() float64 {
		t.Helper()
		tw, err := ms.Series[metricID{name: "cpu"}].Aggregation.NewTimeWindow(policy.GetMetrics()[0], model.SampleTypeGauge)
		if err != nil {
			t.Fatalf("NewTimeWindow() = %v", err)
		}
		s, ok := tw.Apply()
		if !ok {
			t.Fatalf("TimeWindow.Apply() reported no value")
		}
		return s.DecayingHistogram.TotalWeight
	}

	// Samples from different pods measured at the same time all count.
	ingestPods(t0)
	if got, want := totalWeight(), 2.0; got != want {
		t.Errorf("TotalWeight = %v, want %v", got, want)
	}
	// Subsequent samples at the same timestamp are also recorded.
	ingestPods(at(10 * time.Second))
	if got, want := totalWeight(), 4.0; got != want {
		t.Errorf("after second ingest: TotalWeight = %v, want %v", got, want)
	}
}

func TestIngestLabelDrop(t *testing.T) {
	newAggPolicy := func(labelCfg *pb.LabelFiltering, temporalOp string, seriesSteps ...*pb.SeriesAggregation) *pb.Policy {
		return pb.Policy_builder{Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:  new("active"),
				Label: labelCfg,
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new(temporalOp),
						Window: durationpb.New(time.Minute),
					}.Build(),
					Series: seriesSteps,
				}.Build(),
			}.Build(),
		}}.Build()
	}

	t.Run("merges_gauge_series_with_same_timestamp", func(t *testing.T) {
		policy := newAggPolicy(
			pb.LabelFiltering_builder{Drop: []string{"path"}}.Build(),
			"Avg",
			pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
		)
		ms := NewMetricStore()
		workload := readyPods("pod-a")
		batches := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("pod-a"),
				Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/"}, Gauge: new(10.0)}.Build(),
					pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/latency"}, Gauge: new(20.0)}.Build(),
					pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/burn"}, Gauge: new(30.0)}.Build(),
				},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches, t0); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}

		// All three paths merged into a single series without the path label.
		ser := onlySeries(t, ms, "active")
		if diff := cmp.Diff(map[string]string{"xas.dev/pod": "pod-a"}, ser.Labels); diff != "" {
			t.Errorf("series Labels mismatch (-want +got):\n%s", diff)
		}
		// Avg of 10, 20, 30 recorded at the same timestamp is 20.
		cm := ms.calculate(policy.GetMetrics(), workload, t0)
		if got, want := cm.GetValues()["active"], 20.0; got != want {
			t.Errorf("control metric = %v, want %v", got, want)
		}

		// A subsequent scrape adds more samples to the same merged series.
		batches2 := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("pod-a"),
				Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/"}, Gauge: new(40.0)}.Build(),
					pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/latency"}, Gauge: new(50.0)}.Build(),
				},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches2, at(10*time.Second)); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}
		// Avg of 10, 20, 30, 40, 50 is 30.
		cm = ms.calculate(policy.GetMetrics(), workload, at(10*time.Second))
		if got, want := cm.GetValues()["active"], 30.0; got != want {
			t.Errorf("control metric after second scrape = %v, want %v", got, want)
		}
	})

	t.Run("rejects_counter_samples", func(t *testing.T) {
		policy := newAggPolicy(pb.LabelFiltering_builder{Drop: []string{"path"}}.Build(), "Max")
		ms := NewMetricStore()
		sample := pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/"}, Counter: new(10.0)}.Build()
		ingestSample(t, ms, policy, sample, t0)
		if metric := ms.Series[metricID{name: "active"}]; !metric.isEmpty() {
			t.Errorf("got series %v for counter sample with label.drop, want none", metric)
		}
	})

	t.Run("drops_before_filtering", func(t *testing.T) {
		policy := newAggPolicy(
			pb.LabelFiltering_builder{
				Filter: map[string]string{"env": "prod"},
				Drop:   []string{"path"},
			}.Build(),
			"Max",
			pb.SeriesAggregation_builder{Op: new("Avg")}.Build(),
		)
		ms := NewMetricStore()
		workload := readyPods("pod-a")
		batches := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("pod-a"),
				Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/api", "env": "prod"}, Gauge: new(12.0)}.Build(),
					pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/other", "env": "prod"}, Gauge: new(20.0)}.Build(),
					pb.MetricSample_builder{Name: new("active"), Labels: map[string]string{"path": "/api", "env": "staging"}, Gauge: new(88.0)}.Build(),
				},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches, t0); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}

		ser := onlySeries(t, ms, "active")
		if diff := cmp.Diff(map[string]string{"xas.dev/pod": "pod-a", "env": "prod"}, ser.Labels); diff != "" {
			t.Errorf("series Labels mismatch (-want +got):\n%s", diff)
		}
		cm := ms.calculate(policy.GetMetrics(), workload, t0)
		if got, want := cm.GetValues()["active"], 20.0; got != want {
			t.Errorf("control metric = %v, want %v", got, want)
		}

		// Filtering on a dropped label never matches because drop runs before filter.
		droppedFilterPolicy := newAggPolicy(
			pb.LabelFiltering_builder{
				Filter: map[string]string{"path": "/api"},
				Drop:   []string{"path"},
			}.Build(),
			"Max",
		)
		ms2 := NewMetricStore()
		if err := ms2.IngestMetrics(droppedFilterPolicy, workload, batches, t0); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}
		if metric := ms2.Series[metricID{name: "active"}]; !metric.isEmpty() {
			t.Errorf("got series %v when filtering on dropped label, want none", metric)
		}
	})

	t.Run("checks_pod_eligibility_before_dropping_pod_label", func(t *testing.T) {
		policy := newAggPolicy(
			pb.LabelFiltering_builder{Drop: []string{"xas.dev/pod"}}.Build(),
			"Max",
		)
		ms := NewMetricStore()
		workload := map[string]*pb.PodState{
			"pod-ready":     pb.PodState_builder{Name: new("pod-ready"), IsReady: new(true)}.Build(),
			"pod-not-ready": pb.PodState_builder{Name: new("pod-not-ready"), IsReady: new(false)}.Build(),
		}
		batches := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("pod-ready"),
				Samples: []*pb.MetricSample{newSample("active", t0, 15.0)},
			}.Build(),
			pb.MetricBatch_builder{
				PodName: new("pod-not-ready"),
				Samples: []*pb.MetricSample{newSample("active", t0, 100.0)},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches, t0); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}

		ser := onlySeries(t, ms, "active")
		if len(ser.Labels) != 0 {
			t.Errorf("expected empty labels after dropping xas.dev/pod, got %v", ser.Labels)
		}
		cm := ms.calculate(policy.GetMetrics(), workload, t0)
		if got, want := cm.GetValues()["active"], 15.0; got != want {
			t.Errorf("control metric = %v, want %v", got, want)
		}
	})
}

func TestIngestDecayingDistributionTemporal(t *testing.T) {
	newPolicy := func(op string, halfLife time.Duration, drop []string, seriesSteps ...*pb.SeriesAggregation) *pb.Policy {
		var labelCfg *pb.LabelFiltering
		if len(drop) > 0 {
			labelCfg = pb.LabelFiltering_builder{Drop: drop}.Build()
		}
		return pb.Policy_builder{Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:  new("mem"),
				Label: labelCfg,
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new(op),
						Window: durationpb.New(halfLife),
					}.Build(),
					Series: seriesSteps,
				}.Build(),
			}.Build(),
		}}.Build()
	}

	t.Run("rejects_counter_samples", func(t *testing.T) {
		policy := newPolicy("DecayingDistribution(1, p90)", time.Hour, nil)
		ms := NewMetricStore()
		batch := []*pb.MetricBatch{pb.MetricBatch_builder{
			Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("mem"), Counter: new(10.0)}.Build()},
		}.Build()}
		if err := ms.IngestMetrics(policy, nil, batch, t0); err == nil {
			t.Fatalf("IngestMetrics() = nil, want error for counter sample")
		}
		if metric := ms.Series[metricID{name: "mem"}]; !metric.isEmpty() {
			t.Errorf("Got series %v for counter sample with DecayingDistribution, want none", metric)
		}
	})

	t.Run("rejects_histogram_samples", func(t *testing.T) {
		policy := newPolicy("DecayingDistribution(1, p90)", time.Hour, nil)
		ms := NewMetricStore()
		batch := []*pb.MetricBatch{pb.MetricBatch_builder{
			Samples: []*pb.MetricSample{pb.MetricSample_builder{
				Name:      new("mem"),
				Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1": 1}, Count: new(uint64(1)), Sum: new(1.0)}.Build(),
			}.Build()},
		}.Build()}
		if err := ms.IngestMetrics(policy, nil, batch, t0); err == nil {
			t.Fatalf("IngestMetrics() = nil, want error for histogram sample")
		}
		if metric := ms.Series[metricID{name: "mem"}]; !metric.isEmpty() {
			t.Errorf("Got series %v for histogram sample with DecayingDistribution, want none", metric)
		}
	})

	t.Run("merges_pods_via_label_drop", func(t *testing.T) {
		policy := newPolicy("DecayingDistribution(10Mi, p50)", 10*time.Second, []string{"xas.dev/pod"})
		ms := NewMetricStore()
		workload := readyPods("pod-a", "pod-b")

		mib := float64(1024 * 1024)
		// Two pods report at t0: 15Mi (bucket [10Mi, 20Mi)) and 95Mi (bucket [90Mi, 100Mi)).
		batches1 := []*pb.MetricBatch{
			pb.MetricBatch_builder{PodName: new("pod-a"), Samples: []*pb.MetricSample{newSample("mem", t0, 15*mib)}}.Build(),
			pb.MetricBatch_builder{PodName: new("pod-b"), Samples: []*pb.MetricSample{newSample("mem", t0, 95*mib)}}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches1, t0); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}

		// After 2 half-lives, old weights decay to 0.25 each; two new 25Mi samples add weight 2.0.
		// Sorted buckets: 10Mi (0.25), 20Mi (2.0), 90Mi (0.25); total 2.5 -> p50 target 1.25 -> bucket [20Mi, 30Mi) => 30Mi.
		t1 := at(20 * time.Second)
		batches2 := []*pb.MetricBatch{
			pb.MetricBatch_builder{PodName: new("pod-a"), Samples: []*pb.MetricSample{newSample("mem", t1, 25*mib)}}.Build(),
			pb.MetricBatch_builder{PodName: new("pod-b"), Samples: []*pb.MetricSample{newSample("mem", t1, 25*mib)}}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches2, t1); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}

		cm := ms.calculate(policy.GetMetrics(), workload, t1)
		if got, want := cm.GetValues()["mem"], 30*mib; got != want {
			t.Errorf("Control metric = %v, want %v", got, want)
		}
	})
}

func TestIngestResourceUtilization(t *testing.T) {
	mib := float64(1024 * 1024)
	podStart := timestamppb.New(t0.Add(-10 * time.Minute))

	t.Run("cpu_and_memory_container_and_pod_level_requests", func(t *testing.T) {
		policy := pb.Policy_builder{Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new("xas.dev/container")}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
					},
				}.Build(),
			}.Build(),
			pb.MetricDefinition_builder{
				Name: new("mem_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new("xas.dev/container")}.Build(),
					},
				}.Build(),
			}.Build(),
		}}.Build()

		workload := map[string]*pb.PodState{
			"pod-container-req": pb.PodState_builder{
				Name:      new("pod-container-req"),
				IsReady:   new(true),
				StartTime: podStart,
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m", "memory": "100Mi"}}.Build(),
					pb.ContainerState_builder{Name: new("sidecar"), Requests: map[string]string{"cpu": "100m", "memory": "300Mi"}}.Build(),
				},
			}.Build(),
			"pod-level-req": pb.PodState_builder{
				Name:      new("pod-level-req"),
				IsReady:   new(true),
				StartTime: podStart,
				Requests:  map[string]string{"cpu": "500m", "memory": "400Mi"},
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("app")}.Build(),
					pb.ContainerState_builder{Name: new("sidecar")}.Build(),
				},
			}.Build(),
		}

		ms := NewMetricStore()
		batches := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("pod-container-req"), ContainerName: new("app"),
				Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(0.12), Timestamp: timestamppb.New(t0)}.Build(),
					pb.MetricSample_builder{Name: new("mem_util"), ResourceName: new("memory"), Gauge: new(50 * mib), Timestamp: timestamppb.New(t0)}.Build(),
				},
			}.Build(),
			pb.MetricBatch_builder{
				PodName: new("pod-container-req"), ContainerName: new("sidecar"),
				Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(0.04), Timestamp: timestamppb.New(t0)}.Build(),
					pb.MetricSample_builder{Name: new("mem_util"), ResourceName: new("memory"), Gauge: new(150 * mib), Timestamp: timestamppb.New(t0)}.Build(),
				},
			}.Build(),
			pb.MetricBatch_builder{
				PodName: new("pod-level-req"), ContainerName: new("app"),
				Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(0.15), Timestamp: timestamppb.New(t0)}.Build(),
					pb.MetricSample_builder{Name: new("mem_util"), ResourceName: new("memory"), Gauge: new(100 * mib), Timestamp: timestamppb.New(t0)}.Build(),
				},
			}.Build(),
			pb.MetricBatch_builder{
				PodName: new("pod-level-req"), ContainerName: new("sidecar"),
				Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(0.05), Timestamp: timestamppb.New(t0)}.Build(),
					pb.MetricSample_builder{Name: new("mem_util"), ResourceName: new("memory"), Gauge: new(200 * mib), Timestamp: timestamppb.New(t0)}.Build(),
				},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches, t0); err != nil {
			t.Fatalf("IngestMetrics failed: %v", err)
		}

		cm := ms.calculate(policy.GetMetrics(), workload, t0)
		// pod-container-req CPU: (0.12 + 0.04) / (0.1 + 0.1) = 0.8
		// pod-level-req CPU: (0.15 + 0.05) / 0.5 = 0.4
		// Avg across pods: 0.6
		if got, want := cm.GetValues()["cpu_util"], 0.6; !cmp.Equal(got, want, cmpopts.EquateApprox(0, 1e-9)) {
			t.Errorf("Global cpu_util = %v, want %v", got, want)
		}
		// pod-container-req mem: (50Mi + 150Mi) / (100Mi + 300Mi) = 0.5
		if got, want := cm.GetPodMetrics()["pod-container-req"].GetValues()["mem_util"], 0.5; !cmp.Equal(got, want, cmpopts.EquateApprox(0, 1e-9)) {
			t.Errorf("Pod pod-container-req mem_util = %v, want %v", got, want)
		}
		// pod-level-req mem: (100Mi + 200Mi) / 400Mi = 0.75
		if got, want := cm.GetPodMetrics()["pod-level-req"].GetValues()["mem_util"], 0.75; !cmp.Equal(got, want, cmpopts.EquateApprox(0, 1e-9)) {
			t.Errorf("Pod pod-level-req mem_util = %v, want %v", got, want)
		}
	})

	t.Run("label_filter_on_container", func(t *testing.T) {
		policy := pb.Policy_builder{Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:  new("app_cpu_util"),
				Label: pb.LabelFiltering_builder{Filter: map[string]string{"xas.dev/container": "app"}}.Build(),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new("xas.dev/container")}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
					},
				}.Build(),
			}.Build(),
		}}.Build()

		workload := map[string]*pb.PodState{
			"p1": pb.PodState_builder{
				Name:      new("p1"),
				IsReady:   new(true),
				StartTime: podStart,
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m"}}.Build(),
					pb.ContainerState_builder{Name: new("sidecar"), Requests: map[string]string{"cpu": "300m"}}.Build(),
				},
			}.Build(),
		}

		ms := NewMetricStore()
		batches := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("p1"), ContainerName: new("app"),
				Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("app_cpu_util"), ResourceName: new("cpu"), Gauge: new(0.08), Timestamp: timestamppb.New(t0)}.Build()},
			}.Build(),
			pb.MetricBatch_builder{
				PodName: new("p1"), ContainerName: new("sidecar"),
				Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("app_cpu_util"), ResourceName: new("cpu"), Gauge: new(0.01), Timestamp: timestamppb.New(t0)}.Build()},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches, t0); err != nil {
			t.Fatalf("IngestMetrics failed: %v", err)
		}

		cm := ms.calculate(policy.GetMetrics(), workload, t0)
		// Only app passes the filter: 0.08 / 0.1 = 0.8.
		if got, want := cm.GetValues()["app_cpu_util"], 0.8; !cmp.Equal(got, want, cmpopts.EquateApprox(0, 1e-9)) {
			t.Errorf("Filtered app_cpu_util = %v, want %v", got, want)
		}
	})

	t.Run("skips_initializing_cpu_pod", func(t *testing.T) {
		policy := pb.Policy_builder{Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new("xas.dev/container")}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
					},
				}.Build(),
			}.Build(),
		}}.Build()

		workload := map[string]*pb.PodState{
			"steady": pb.PodState_builder{
				Name:                    new("steady"),
				Phase:                   new("Running"),
				IsReady:                 new(true),
				StartTime:               podStart,
				ReadyLastTransitionTime: podStart,
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m"}}.Build(),
				},
			}.Build(),
			"starting": pb.PodState_builder{
				Name:                    new("starting"),
				Phase:                   new("Running"),
				IsReady:                 new(true),
				StartTime:               timestamppb.New(t0.Add(-time.Minute)),
				ReadyLastTransitionTime: timestamppb.New(t0.Add(time.Second)), // Ready after sample timestamp.
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m"}}.Build(),
				},
			}.Build(),
		}

		ms := NewMetricStore()
		batches := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("steady"), ContainerName: new("app"),
				Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(0.05), Timestamp: timestamppb.New(t0)}.Build()},
			}.Build(),
			pb.MetricBatch_builder{
				PodName: new("starting"), ContainerName: new("app"),
				Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(0.95), Timestamp: timestamppb.New(t0)}.Build()},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, batches, t0); err != nil {
			t.Fatalf("IngestMetrics failed: %v", err)
		}

		cm := ms.calculate(policy.GetMetrics(), workload, t0)
		// Only steady pod is eligible for CPU: 0.05 / 0.1 = 0.5.
		if got, want := cm.GetValues()["cpu_util"], 0.5; !cmp.Equal(got, want, cmpopts.EquateApprox(0, 1e-9)) {
			t.Errorf("Global cpu_util = %v, want %v", got, want)
		}
	})

	t.Run("rejects_non_cpu_or_memory_resource_name", func(t *testing.T) {
		policy := pb.Policy_builder{Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name: new("util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new("xas.dev/container")}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
					},
				}.Build(),
			}.Build(),
		}}.Build()

		workload := map[string]*pb.PodState{
			"p1": pb.PodState_builder{
				Name:      new("p1"),
				IsReady:   new(true),
				StartTime: podStart,
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m"}}.Build(),
				},
			}.Build(),
		}

		for _, tc := range []struct {
			name         string
			resourceName string
		}{
			{name: "empty", resourceName: ""},
			{name: "unsupported", resourceName: "ephemeral-storage"},
			{name: "wrong_case", resourceName: "CPU"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ms := NewMetricStore()
				sample := pb.MetricSample_builder{Name: new("util"), Gauge: new(0.05), Timestamp: timestamppb.New(t0)}.Build()
				if tc.resourceName != "" {
					sample.SetResourceName(tc.resourceName)
				}
				batches := []*pb.MetricBatch{
					pb.MetricBatch_builder{
						PodName: new("p1"), ContainerName: new("app"),
						Samples: []*pb.MetricSample{sample},
					}.Build(),
				}
				if err := ms.IngestMetrics(policy, workload, batches, t0); err == nil {
					t.Fatalf("Expected error for resource_name %q, got nil", tc.resourceName)
				}
				if len(ms.Series) != 0 {
					t.Errorf("Expected no series stored on error, got %d", len(ms.Series))
				}
			})
		}
	})

	t.Run("rejects_untagged_sample_after_valid_sample", func(t *testing.T) {
		policy := pb.Policy_builder{Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new("xas.dev/container")}.Build(),
					},
				}.Build(),
			}.Build(),
		}}.Build()

		workload := map[string]*pb.PodState{
			"p1": pb.PodState_builder{
				Name:      new("p1"),
				IsReady:   new(true),
				StartTime: podStart,
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m"}}.Build(),
				},
			}.Build(),
		}

		ms := NewMetricStore()
		validBatch := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("p1"), ContainerName: new("app"),
				Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(0.05), Timestamp: timestamppb.New(t0)}.Build()},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, validBatch, t0); err != nil {
			t.Fatalf("IngestMetrics valid sample failed: %v", err)
		}

		invalidBatch := []*pb.MetricBatch{
			pb.MetricBatch_builder{
				PodName: new("p1"), ContainerName: new("app"),
				Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_util"), Gauge: new(0.08), Timestamp: timestamppb.New(t0.Add(time.Second))}.Build()},
			}.Build(),
		}
		if err := ms.IngestMetrics(policy, workload, invalidBatch, t0.Add(time.Second)); err == nil {
			t.Fatalf("Expected error for subsequent untagged sample, got nil")
		}
	})
}
