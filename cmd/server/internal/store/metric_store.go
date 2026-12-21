package store

import (
	"cmp"
	"fmt"
	"iter"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/aggregation"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podutil"
)

// MetricSeries holds the state of a single metric: every series reported for
// it, keyed by series ID.
type MetricSeries struct {
	Series      map[model.SeriesID]*model.Series
	Aggregation aggregation.SeriesAggregation `json:"-"`
	// Definition is the metric definition the state was built from. The state
	// is dropped when the definition changes.
	Definition *pb.MetricDefinition `json:"-"`
	// ResourceName is the name of the resource the metric describes (e.g.
	// "cpu"), as reported by its samples. Empty for non-resource metrics.
	ResourceName string
}

// newMetricSeries creates an initialized MetricSeries for a metric whose first
// sample is sample.
func newMetricSeries(def *pb.MetricDefinition, sample *pb.MetricSample) *MetricSeries {
	return &MetricSeries{
		Series:       make(map[model.SeriesID]*model.Series),
		Aggregation:  aggregation.CreateSeriesAggregation(def),
		Definition:   def,
		ResourceName: sample.GetResourceName(),
	}
}

func (ms *MetricSeries) isEmpty() bool {
	return ms == nil || len(ms.Series) == 0
}

func (ms *MetricSeries) getSeries(sid model.SeriesID) (*model.Series, bool) {
	ser, ok := ms.Series[sid]
	return ser, ok
}

func (ms *MetricSeries) setSeries(sid model.SeriesID, ser *model.Series) {
	ms.Series[sid] = ser
}

// MetricStore holds the time-series and histogram state of a policy's metrics.
type MetricStore struct {
	// Series holds the state of every tracked metric, keyed by metric ID.
	Series map[metricID]*MetricSeries
}

// hasData reports whether ms holds at least one non-empty metric series or
// workload-wide durable time window.
func (ms *MetricStore) hasData() bool {
	if ms == nil {
		return false
	}
	for _, s := range ms.Series {
		if !s.isEmpty() {
			return true
		}
	}
	return false
}

// NewMetricStore creates an initialized MetricStore.
func NewMetricStore() *MetricStore {
	return &MetricStore{
		Series: make(map[metricID]*MetricSeries),
	}
}

// IngestMetrics ingests the given metric batches of a policy. workload is
// the current state of the policy's pods, keyed by name.
func (ms *MetricStore) IngestMetrics(policy *pb.Policy, workload map[string]*pb.PodState, batches []*pb.MetricBatch, ingestTime time.Time) error {
	_, err := ms.ingestMetricsTrackDurable(policy, workload, batches, ingestTime)
	return err
}

// ingestMetricsTrackDurable ingests batches and reports whether any durable
// histogram state was mutated.
func (ms *MetricStore) ingestMetricsTrackDurable(policy *pb.Policy, workload map[string]*pb.PodState, batches []*pb.MetricBatch, ingestTime time.Time) (bool, error) {
	durableDirty := false
	for _, batch := range batches {
		for _, m := range batch.GetSamples() {
			dirty, err := ms.ingestSample(policy, workload, batch.GetPodName(), batch.GetContainerName(), m, ingestTime)
			if err != nil {
				return durableDirty, err
			}
			if dirty {
				durableDirty = true
			}
		}
	}
	return durableDirty, nil
}

// findMetricDefinition returns the definition of the metric identified by the
// <name, owner> pair. An empty owner looks the metric up among the policy-wide
// metrics, otherwise among the metrics that recommender owns.
func findMetricDefinition(policy *pb.Policy, owner, name string) *pb.MetricDefinition {
	if policy == nil {
		return nil
	}
	defs := policy.GetMetrics()
	if owner != "" {
		defs = policy.GetRecommenderMetrics()[owner].GetDefinitions()
	}
	for _, d := range defs {
		if d.GetName() == name {
			return d
		}
	}
	return nil
}

func (ms *MetricStore) ingestSample(policy *pb.Policy, workload map[string]*pb.PodState, podName, containerName string, sample *pb.MetricSample, ingestTime time.Time) (bool, error) {
	owner := sample.GetOwner()
	def := findMetricDefinition(policy, owner, sample.GetName())
	if def == nil {
		if owner != "" {
			return false, fmt.Errorf("metric %s not defined in policy for recommender %s", sample.GetName(), owner)
		}
		return false, fmt.Errorf("metric %s not defined in policy", sample.GetName())
	}
	if aggregation.UsesUtilization(def) && !aggregation.IsUtilizationResource(sample.GetResourceName()) {
		return false, fmt.Errorf("metric %s: %s operator requires sample resource_name to be \"cpu\" or \"memory\", got %q", def.GetName(), aggregation.OpUtilization, sample.GetResourceName())
	}
	typ, ok := sampleType(sample)
	if !ok {
		return false, nil // Drop samples without data: they are invalid.
	}

	labels := maps.Clone(sample.GetLabels())
	if podName != "" || containerName != "" {
		if labels == nil {
			labels = make(map[string]string)
		}
		if podName != "" {
			labels[label.Pod] = podName
		}
		if containerName != "" {
			labels[label.Container] = containerName
		}
	}

	// Drop ineligible pods (e.g. still starting up, within the metric's startup
	// grace period, or unknown to the workload).
	if pod := labels[label.Pod]; pod != "" &&
		!podutil.IsPodEligible(workload, pod, def.GetEligibility(), ingestTime) {
		return false, nil
	}

	// Drop labels, i.e. merge timeseries. Not valid for counters.
	// Labels are dropped before label filtering (i.e. it's an error to filter
	// on the value of a label that's been dropped).
	droppedLabels := def.GetLabel().GetDrop()
	if len(droppedLabels) > 0 && typ == model.SampleTypeCounter {
		return false, nil
	}
	for _, k := range droppedLabels {
		delete(labels, k)
	}

	// Remove timeseries that do not match the label filters.
	if !model.MatchFilter(labels, def.GetLabel().GetFilter()) {
		return false, nil
	}

	id := newMetricID(def)
	metricSeries, exists := ms.Series[id]
	if !exists {
		metricSeries = newMetricSeries(def, sample)
	}
	sid := model.NewSeriesID(labels)
	series, ok := metricSeries.getSeries(sid)
	if !ok {
		tw, err := aggregation.NewTimeWindow(def, typ)
		if err != nil {
			return false, fmt.Errorf("metric %s: %w", def.GetName(), err)
		}
		series = model.NewSeries(sample.GetResourceName(), labels, typ, tw)
		metricSeries.setSeries(sid, series)
	}
	if !exists {
		ms.Series[id] = metricSeries
	}
	added := ms.seriesIngestSample(series, sample, typ, ingestTime)
	if !added {
		return false, nil
	}
	if dw, ok := series.TimeWindow.(model.DurableTimeWindow); ok && dw.HasData() {
		return true, nil
	}
	return false, nil
}

// sampleType returns the type of the data m carries, reporting false when m
// carries none.
func sampleType(m *pb.MetricSample) (model.SampleType, bool) {
	switch m.WhichData() {
	case pb.MetricSample_Gauge_case:
		return model.SampleTypeGauge, true
	case pb.MetricSample_Counter_case:
		return model.SampleTypeCounter, true
	case pb.MetricSample_Histogram_case:
		return model.SampleTypeHistogram, true
	default:
		return "", false
	}
}

// seriesIngestSample records sample m, of type typ and reported at ingestTime,
// into ser.
//
// Two timestamps are involved:
//   - the sample timestamp (see sampleTimestamp), the time at which the sample
//     was measured, is used for everything that relates to the data itself:
//     rate computation, time windows and decaying histograms.
//   - ingestTime, the time at which the sample was collected, tracks whether
//     the series is still being reported (see gcSeries).
func (ms *MetricStore) seriesIngestSample(ser *model.Series, m *pb.MetricSample, typ model.SampleType, ingestTime time.Time) bool {
	// The samples of a series are all of the type and resource of its first
	// sample: a sample of another type or resource (e.g. the source redefined
	// the metric) is dropped. It does not keep the series alive either, so
	// that the series is garbage collected and recreated if the source does
	// not report the old one anymore.
	if typ != ser.Type || m.GetResourceName() != ser.ResourceName {
		return false
	}
	ts, ok := sampleTimestamp(m, ingestTime)
	if !ok || ts.Before(ser.LastRaw.Timestamp) {
		return false // Drop invalid and out of order samples.
	}
	sample := model.Sample{Timestamp: ts}
	switch typ {
	case model.SampleTypeGauge:
		sample.Value = m.GetGauge()
	case model.SampleTypeCounter:
		sample.Value = m.GetCounter()
	case model.SampleTypeHistogram:
		sample.Distribution = model.NewDistributionFromHistogram(m.GetHistogram())
	}
	ser.AddSample(sample, ingestTime)
	return true
}

// maxSampleLead is how far ahead of its collection a sample may be timestamped.
//
// The clock of a source may legitimately run slightly ahead of the collector's
// (clock skew), and this is harmless: the samples of a series are processed
// on the clock of their source. A sample timestamped further ahead than this
// is invalid, and it is dropped rather than recorded, as it would cause the
// following samples of its series to be dropped as out of order until the
// source's clock catches up.
const maxSampleLead = 5 * time.Minute

// sampleTimestamp returns the time at which the sample was measured, reporting
// false when the sample is invalid. Samples without their own timestamp default
// to ingestTime, the time at which they were collected.
func sampleTimestamp(m *pb.MetricSample, ingestTime time.Time) (time.Time, bool) {
	if !m.HasTimestamp() {
		if ingestTime.IsZero() {
			return time.Time{}, false
		}
		return ingestTime, true
	}
	ts := m.GetTimestamp().AsTime()
	if ts.IsZero() || ts.After(ingestTime.Add(maxSampleLead)) {
		return time.Time{}, false
	}
	return ts, true
}

// CleanupOrphaned removes the state of the metrics that are no longer defined
// in policy, or whose definition changed. It reports whether any removed
// metric held durable decaying histogram data.
func (ms *MetricStore) CleanupOrphaned(policy *pb.Policy) bool {
	defs := definedMetrics(policy)
	durableRemoved := false
	for id, metric := range ms.Series {
		if def, ok := defs[id]; !ok || !proto.Equal(def, metric.Definition) {
			if metricSeriesHasDurable(metric) {
				durableRemoved = true
			}
			delete(ms.Series, id)
		}
	}
	return durableRemoved
}

// HasDurable reports whether ms holds any non-empty durable decaying
// histogram.
func (ms *MetricStore) HasDurable() bool {
	if ms == nil {
		return false
	}
	for _, metric := range ms.Series {
		if metricSeriesHasDurable(metric) {
			return true
		}
	}
	return false
}

func metricSeriesHasDurable(metric *MetricSeries) bool {
	if metric == nil {
		return false
	}
	for _, ser := range metric.Series {
		if dw, ok := ser.TimeWindow.(model.DurableTimeWindow); ok && dw.HasData() {
			return true
		}
	}
	return false
}

func isPodSeriesExpiredByWorkload(ser *model.Series, now time.Time, workload map[string]*pb.PodState, workloadSynced bool, hydratedAt time.Time) bool {
	podName := ser.Labels[label.Pod]
	if podName == "" {
		return false
	}
	cutoff := now.Add(-seriesRetention)
	if !ser.LastIngested.Before(cutoff) {
		return false
	}
	if !workloadSynced && !hydratedAt.IsZero() && now.Sub(hydratedAt) <= seriesRetention {
		return false
	}
	if !workloadSynced {
		return true
	}
	_, exists := workload[podName]
	return !exists
}

// seriesRetention is how long a series is kept without being reported.
const seriesRetention = 10 * time.Minute

// gcSeries drops expired series and empty metrics. Kept as a convenience
// wrapper for unit tests without workload/hydration context.
func (ms *MetricStore) gcSeries(now time.Time) {
	ms.gcSeriesWithContext(now, nil, false /* workloadSynced */, time.Time{}, DefaultHistogramIdleRetention)
}

// gcSeriesWithContext applies cardinality- and decay-aware retention and
// reports whether any durable histogram with data was removed:
//   - Non-decaying series expire after seriesRetention without ingestion.
//   - Pod-scoped decaying series (xas.dev/pod label present) are kept while
//     the pod is in a synced workload, within seriesRetention of LastIngested,
//     or within seriesRetention of hydration before workload sync; they also
//     expire once decayed away or idle past maxHistogramIdle.
//   - Non-pod decaying series expire once decayed away or idle past
//     maxHistogramIdle.
func (ms *MetricStore) gcSeriesWithContext(now time.Time, workload map[string]*pb.PodState, workloadSynced bool, hydratedAt time.Time, maxHistogramIdle time.Duration) bool {
	_, durableDeleted := ms.gcSeriesDetailed(now, workload, workloadSynced, hydratedAt, maxHistogramIdle)
	return durableDeleted
}

// gcSeriesDetailed runs GC like gcSeriesWithContext and reports both whether
// any series was removed and whether any durable histogram with data was
// removed.
func (ms *MetricStore) gcSeriesDetailed(now time.Time, workload map[string]*pb.PodState, workloadSynced bool, hydratedAt time.Time, maxHistogramIdle time.Duration) (anyDeleted, durableDeleted bool) {
	cutoff := now.Add(-seriesRetention)

	for id, metric := range ms.Series {
		for sid, ser := range metric.Series {
			dw, isDurable := ser.TimeWindow.(model.DurableTimeWindow)
			if !isDurable {
				if ser.LastIngested.Before(cutoff) {
					delete(metric.Series, sid)
					anyDeleted = true
				}
				continue
			}

			// Durable per-series decaying histogram.
			if dw.IsExpired(now, maxHistogramIdle) {
				if dw.HasData() {
					delete(metric.Series, sid)
					anyDeleted = true
					durableDeleted = true
				} else if ser.LastIngested.Before(cutoff) {
					delete(metric.Series, sid)
					anyDeleted = true
				}
				continue
			}
			if isPodSeriesExpiredByWorkload(ser, now, workload, workloadSynced, hydratedAt) {
				if dw.HasData() {
					durableDeleted = true
				}
				delete(metric.Series, sid)
				anyDeleted = true
			}
		}

		if metric.isEmpty() {
			delete(ms.Series, id)
		}
	}
	return anyDeleted, durableDeleted
}

// SnapshotDurable returns a deep copy of all non-expired decaying histograms
// in ms, skipping pod-scoped series already eligible for workload-absence GC.
// It does not mutate ms and is safe to call under a read lock.
func (ms *MetricStore) SnapshotDurable(now time.Time, workload map[string]*pb.PodState, workloadSynced bool, hydratedAt time.Time, maxHistogramIdle time.Duration) []DurableMetricSnapshot {
	if ms == nil || len(ms.Series) == 0 {
		return nil
	}
	ids := slices.Collect(maps.Keys(ms.Series))
	slices.SortFunc(ids, func(a, b metricID) int {
		if c := cmp.Compare(a.owner, b.owner); c != 0 {
			return c
		}
		return cmp.Compare(a.name, b.name)
	})

	var out []DurableMetricSnapshot
	for _, id := range ids {
		metric := ms.Series[id]
		if metric == nil || metric.Definition == nil {
			continue
		}

		var seriesSnaps []DurableSeriesSnapshot
		var sampleTyp model.SampleType
		sids := slices.Collect(maps.Keys(metric.Series))
		slices.Sort(sids)
		for _, sid := range sids {
			ser := metric.Series[sid]
			dw, ok := ser.TimeWindow.(model.DurableTimeWindow)
			if !ok || dw.IsExpired(now, maxHistogramIdle) || isPodSeriesExpiredByWorkload(ser, now, workload, workloadSynced, hydratedAt) {
				continue
			}
			h := dw.DurableHistogram()
			if h == nil {
				continue
			}
			sampleTyp = ser.Type
			seriesSnaps = append(seriesSnaps, DurableSeriesSnapshot{
				Labels:           maps.Clone(ser.Labels),
				LastRawTimestamp: ser.LastRaw.Timestamp,
				LastRawWindow:    ser.LastRawWindow,
				LastIngested:     ser.LastIngested,
				Histogram:        h,
			})
		}
		if len(seriesSnaps) > 0 {
			out = append(out, DurableMetricSnapshot{
				Name:         id.name,
				Owner:        id.owner,
				Definition:   proto.CloneOf(metric.Definition),
				ResourceName: metric.ResourceName,
				SampleType:   sampleTyp,
				Series:       seriesSnaps,
			})
		}
	}
	return out
}

// RestoreMetric restores a durable metric snapshot for def into ms, returning
// the number of restored histograms.
func (ms *MetricStore) RestoreMetric(snap DurableMetricSnapshot, def *pb.MetricDefinition, now time.Time, maxHistogramIdle time.Duration) (int, error) {
	if def == nil {
		return 0, nil
	}
	typ := snap.SampleType
	if typ == "" {
		typ = model.SampleTypeGauge
	}
	metricSeries := &MetricSeries{
		Series:       make(map[model.SeriesID]*model.Series),
		Aggregation:  aggregation.CreateSeriesAggregation(def),
		Definition:   proto.CloneOf(def),
		ResourceName: snap.ResourceName,
	}

	restored := 0
	for _, ss := range snap.Series {
		if ss.Histogram == nil || ss.Histogram.IsExpired(now, maxHistogramIdle) {
			continue
		}
		tw, err := aggregation.NewTimeWindow(def, typ)
		if err != nil {
			return 0, fmt.Errorf("metric %s: %w", def.GetName(), err)
		}
		dw, ok := tw.(model.DurableTimeWindow)
		if !ok {
			continue
		}
		if err := dw.RestoreHistogram(ss.Histogram); err != nil {
			return 0, fmt.Errorf("metric %s: %w", def.GetName(), err)
		}
		labels := maps.Clone(ss.Labels)
		ser := model.NewSeries(snap.ResourceName, labels, typ, tw)
		ser.LastRaw = model.Sample{Timestamp: ss.LastRawTimestamp}
		ser.LastRawWindow = ss.LastRawWindow
		ser.LastIngested = ss.LastIngested
		metricSeries.setSeries(model.NewSeriesID(labels), ser)
		restored++
	}

	if restored > 0 {
		ms.Series[newMetricID(def)] = metricSeries
	}
	return restored, nil
}

// definedMetrics returns all the metrics a policy defines, including the ones
// owned by its recommenders, keyed by metric ID.
func definedMetrics(policy *pb.Policy) map[metricID]*pb.MetricDefinition {
	defs := make(map[metricID]*pb.MetricDefinition)
	if policy == nil {
		return defs
	}
	for _, m := range policy.GetMetrics() {
		defs[newMetricID(m)] = m
	}
	for _, owned := range policy.GetRecommenderMetrics() {
		for _, m := range owned.GetDefinitions() {
			defs[newMetricID(m)] = m
		}
	}
	return defs
}

// calculate aggregates the given metric definitions into a single ControlMetrics
// snapshot as of now. All the definitions are expected to share the same
// owner. The caller must hold the owning shard lock.
func (ms *MetricStore) calculate(defs []*pb.MetricDefinition, workload map[string]*pb.PodState, now time.Time) *pb.ControlMetrics {
	ms.gcSeries(now)
	return ms.calculateMetrics(defs, workload, now)
}

func (ms *MetricStore) calculateMetrics(defs []*pb.MetricDefinition, workload map[string]*pb.PodState, now time.Time) *pb.ControlMetrics {
	cm := pb.ControlMetrics_builder{
		Values:              make(map[string]float64),
		PodMetrics:          make(map[string]*pb.MetricValues),
		PodContainerMetrics: make(map[string]*pb.ContainerMetrics),
		ContainerMetrics: pb.ContainerMetrics_builder{
			ContainerMetrics: make(map[string]*pb.MetricValues),
		}.Build(),
	}.Build()

	for _, def := range defs {
		metricSeries := ms.Series[newMetricID(def)]
		if metricSeries.isEmpty() {
			continue
		}
		series := maps.Values(metricSeries.Series)
		if !def.GetEligibility().GetStartupSamples() {
			series = filterInitializingCPU(series, workload, now)
		}
		aggregation.AddControlMetric(cm, def.GetName(), metricSeries.Aggregation.Reduce(series, workload, now))
	}

	// Skip empty ContainerMetrics as, unlike empty maps, an empty proto message
	// is serialized.
	if len(cm.GetContainerMetrics().GetContainerMetrics()) == 0 {
		cm.ClearContainerMetrics()
	}

	return cm
}

// filterInitializingCPU drops the CPU usage series of the pods still in their
// CPU initialization period whose last sample was not entirely measured after
// the pod became ready. See podutil.IsCPUSampleEligible. Series of other
// resources, and of pods not in the workload, are passed through: the
// aggregation filters them on its own.
func filterInitializingCPU(series iter.Seq[*model.Series], workload map[string]*pb.PodState, now time.Time) iter.Seq[*model.Series] {
	return func(yield func(*model.Series) bool) {
		for ser := range series {
			if ser.ResourceName == "cpu" {
				if pod, ok := workload[ser.Labels[label.Pod]]; ok && !podutil.IsCPUSampleEligible(podutil.FromPodState(pod), ser.LastRaw.Timestamp, ser.LastRawWindow, now) {
					continue
				}
			}
			if !yield(ser) {
				return
			}
		}
	}
}

// readyReplicasCount returns the number of pods of the workload whose metrics are
// considered (see podutil.IsEligible), as reported to the recommenders. At
// least 1 is reported, so that a recommender scaling the current replicas
// proportionally (e.g. Linear) does not get stuck at 0.
func readyReplicasCount(workload map[string]*pb.PodState) int32 {
	n := 0
	for _, p := range workload {
		if podutil.IsEligible(podutil.FromPodState(p)) {
			n++
		}
	}
	return int32(max(1, n))
}
