package aggregation

import (
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

// SeriesAggregation aggregates a set of series.
type SeriesAggregation interface {
	// NewTimeWindow creates a new temporal aggregation for a series of samples
	// of type typ of the given metric.
	NewTimeWindow(def *pb.MetricDefinition, typ model.SampleType) (model.TimeWindow, error)
	// Reduce aggregates the series of a metric as of time now, returning one
	// aggregate for the global scope, one aggregate per pod for the pod
	// scope, etc.
	Reduce(series iter.Seq[*model.Series], workload map[string]*pb.PodState, now time.Time) []*SeriesAggregate
}

// DimensionalSeriesAggregation aggregates series one dimension at a time:
// labels first, then containers, then pods. A nil reducer keeps the
// corresponding dimension.
type DimensionalSeriesAggregation struct {
	// Filters drop the series that must not take part in the aggregation (e.g.
	// because they describe a non-ready pod).
	Filters []SeriesFilter
	// LabelsReducer merges the series that only differ by their labels.
	LabelsReducer SeriesReducer
	// ContainerTransform is applied to every aggregate right before the
	// containers are rolled up into their pod, e.g. to weight them.
	ContainerTransform SeriesTransform
	// ContainerReducer merges the containers of a pod into a pod-level value.
	ContainerReducer SeriesReducer
	// PodReducer merges the pods into a workload-wide value.
	PodReducer SeriesReducer
	// FinalTransform is applied once every dimension has been aggregated, to
	// turn the aggregates into the reported values.
	FinalTransform SeriesTransform
	// ResourceName is the resource described by the series, if any.
	ResourceName string
	// A workload-wide temporal aggregation. Used for decaying distributions
	// over long time windows: those are not an aggregation of per-series
	// distributions.
	WorkloadTimeWindow model.TimeWindow
}

var _ SeriesAggregation = (*DimensionalSeriesAggregation)(nil)

// NewTimeWindow implements SeriesAggregation.
func (a *DimensionalSeriesAggregation) NewTimeWindow(def *pb.MetricDefinition, typ model.SampleType) (model.TimeWindow, error) {
	if a.WorkloadTimeWindow != nil {
		return a.WorkloadTimeWindow, nil
	}
	return NewTimeWindow(def, typ)
}

// Reduce implements SeriesAggregation.
func (a *DimensionalSeriesAggregation) Reduce(series iter.Seq[*model.Series], workload map[string]*pb.PodState, now time.Time) []*SeriesAggregate {
	if a.WorkloadTimeWindow != nil {
		sample, ok := a.WorkloadTimeWindow.Apply()
		if !ok {
			return nil
		}
		aggregate := &SeriesAggregate{sample: sample}
		if a.FinalTransform != nil {
			a.FinalTransform(workload, aggregate, a.ResourceName)
		}
		return []*SeriesAggregate{aggregate}
	}

	var aggregates []*SeriesAggregate
	for s := range series {
		if agg, ok := NewSeriesAggregate(s); ok && !filter(agg, workload, now, a.Filters) {
			aggregates = append(aggregates, agg)
		}
	}

	// Labels are always aggregated
	removeLabelsDimension(aggregates)
	aggregates = groupBy(aggregates, a.LabelsReducer)

	if a.ContainerTransform != nil {
		aggregates = slices.DeleteFunc(aggregates, func(agg *SeriesAggregate) bool {
			return !weightable(workload, agg, a.ResourceName)
		})
		for _, agg := range aggregates {
			a.ContainerTransform(workload, agg, a.ResourceName)
		}
	}
	if a.ContainerReducer != nil {
		removeContainerDimension(aggregates)
		aggregates = groupBy(aggregates, a.ContainerReducer)
	}
	if a.PodReducer != nil {
		removePodDimension(aggregates)
		aggregates = groupBy(aggregates, a.PodReducer)
	}
	if a.FinalTransform != nil {
		for _, agg := range aggregates {
			a.FinalTransform(workload, agg, a.ResourceName)
		}
	}
	return aggregates
}

// SeriesAggregationStep transforms a set of series aggregates into a reduced
// set (e.g. dropping a label and merging series that share the remaining
// labels).
type SeriesAggregationStep func(aggregates []*SeriesAggregate, workload map[string]*pb.PodState) []*SeriesAggregate

// NewSeriesAggregationStep builds a pipeline step for a SeriesAggregation
// definition.
func NewSeriesAggregationStep(s *pb.SeriesAggregation) SeriesAggregationStep {
	if s.GetOp() == OpUtilization {
		return NewResourceUtilizationStep()
	}
	return newReducerStep(s.GetLabel(), NewSeriesReducer(s.GetOp()))
}

func newReducerStep(dropLabel string, reducer SeriesReducer) SeriesAggregationStep {
	return func(aggregates []*SeriesAggregate, _ map[string]*pb.PodState) []*SeriesAggregate {
		if dropLabel == "" {
			for _, agg := range aggregates {
				agg.labels = nil
			}
		} else {
			for _, agg := range aggregates {
				delete(agg.labels, dropLabel)
			}
		}
		return groupBy(aggregates, reducer)
	}
}

// PipelineSeriesAggregation aggregates series by applying filters followed by
// an ordered pipeline of cross-series aggregation steps.
type PipelineSeriesAggregation struct {
	Filters []SeriesFilter
	Steps   []SeriesAggregationStep
}

var _ SeriesAggregation = (*PipelineSeriesAggregation)(nil)

// NewTimeWindow implements SeriesAggregation.
func (a *PipelineSeriesAggregation) NewTimeWindow(def *pb.MetricDefinition, typ model.SampleType) (model.TimeWindow, error) {
	return NewTimeWindow(def, typ)
}

// Reduce implements SeriesAggregation.
func (a *PipelineSeriesAggregation) Reduce(series iter.Seq[*model.Series], workload map[string]*pb.PodState, now time.Time) []*SeriesAggregate {
	var aggregates []*SeriesAggregate
	for s := range series {
		if agg, ok := NewSeriesAggregate(s); ok && !filter(agg, workload, now, a.Filters) {
			aggregates = append(aggregates, agg)
		}
	}

	for _, step := range a.Steps {
		aggregates = step(aggregates, workload)
	}
	return aggregates
}

// CreateSeriesAggregation returns the aggregation for a metric series. typ is
// the type of the samples of the metric. The resourceName argument is not
// empty if the series describes a resource (e.g. CPU or memory usage).
func CreateSeriesAggregation(def *pb.MetricDefinition, typ model.SampleType, resourceName string, labels map[string]string) SeriesAggregation {
	seriesFilters := []SeriesFilter{
		CreateLabelSeriesFilter(def.GetLabel().GetFilter()), // Apply label filters
	}
	// The metrics whose startup samples are eligible consider the series of
	// every pod, even once the workload no longer reports it, until the
	// series are garbage collected: the VPA doesn't forget the usage of the
	// pods that terminated either.
	if !def.GetEligibility().GetStartupSamples() {
		seriesFilters = append(seriesFilters, CreateNonEligiblePodSeriesFilter(def.GetEligibility())) // Drops series associated with non-eligible pods
	}

	if def.HasAggregation() {
		steps := make([]SeriesAggregationStep, 0, len(def.GetAggregation().GetSeries()))
		for _, s := range def.GetAggregation().GetSeries() {
			steps = append(steps, NewSeriesAggregationStep(s))
		}
		return &PipelineSeriesAggregation{
			Filters: seriesFilters,
			Steps:   steps,
		}
	}

	labelsReducer := SumSeriesReducer
	containerReducer := SumSeriesReducer
	podReducer := AverageSeriesReducer

	// Applied once every dimension has been aggregated, to turn the aggregate
	// into the reported value.
	finalTransform := SeriesTransform(nil)

	// If the metric is not pod specific (e.g. a queue depth), compute the
	// per-replica average. This transform may be overridden if the final value
	// is a percentile, in which case dividing by the number of replicas would
	// not make sense.
	if labels[label.Pod] == "" {
		finalTransform = ReplicaAverageTransform
	}

	// A workload-wide temporal aggregation. Used by decaying distributions over
	// long time windows.
	workloadDeprecatedDecayingDistribution := model.TimeWindow(nil)

	switch {
	case def.HasGauge() && def.GetGauge().GetAggregation() != "":
		podReducer = NewSeriesReducer(def.GetGauge().GetAggregation())
	case def.HasRate() && def.GetRate().GetAggregation() != "":
		podReducer = NewSeriesReducer(def.GetRate().GetAggregation())
	case def.HasDistribution():
		// The bucket rates are merged across every aggregated dimension and
		// the percentile is extracted from the result, so that e.g. a Global
		// p95 is the p95 of all the observations of the workload rather than
		// an average of per-pod p95s.
		merge := MergeDistributionSeriesReducer
		labelsReducer, containerReducer, podReducer = merge, merge, merge
		finalTransform = CreatePercentileTransform(parseDeprecatedPercentile(def.GetDistribution().GetPercentile()))
	// For global metrics with decaying distributions, we only build one
	// distribution for the whole workload (i.e. not one-per-series).
	case def.HasDeprecatedDecayingDistribution() && (def.GetScope() == "" || def.GetScope() == model.ScopeGlobal):
		workloadDeprecatedDecayingDistribution = NewDeprecatedDecayingDistributionAggregation(def.GetDeprecatedDecayingDistribution(), typ)
		// Don't aggregate series, only use the workload-wide time window.
		podReducer, containerReducer, labelsReducer = nil, nil, nil
		finalTransform = CreatePercentileTransform(parseDeprecatedPercentile(def.GetDeprecatedDecayingDistribution().GetPercentile()))
	case def.HasDeprecatedDecayingDistribution():
		// Idem, with the decaying histograms.
		merge := CreateMergeDeprecatedDecayingDistributionSeriesReducer(def.GetDeprecatedDecayingDistribution())
		labelsReducer, containerReducer, podReducer = merge, merge, merge
		finalTransform = CreatePercentileTransform(parseDeprecatedPercentile(def.GetDeprecatedDecayingDistribution().GetPercentile()))
	}

	// The scope decides which dimensions are kept.
	switch def.GetScope() {
	case model.ScopePod:
		podReducer = nil
	case model.ScopeContainer:
		containerReducer = nil
	case model.ScopePodContainer:
		podReducer = nil
		containerReducer = nil
	}

	// When the containers are rolled up into their pod, the samples related to
	// a resource are weighted by their container's share of the pod requests
	// for that resource, so that their sum is the pod-level value. Containers
	// without a request for the resource have no meaningful weight and are
	// left out of the rollup.
	containerTransform := SeriesTransform(nil)
	if resourceName != "" && containerReducer != nil {
		containerTransform = ContainerResourceWeightedTransform
	}

	return &DimensionalSeriesAggregation{
		Filters:            seriesFilters,
		LabelsReducer:      labelsReducer,
		ContainerTransform: containerTransform,
		ContainerReducer:   containerReducer,
		PodReducer:         podReducer,
		FinalTransform:     finalTransform,
		ResourceName:       resourceName,
		WorkloadTimeWindow: workloadDeprecatedDecayingDistribution,
	}
}

// SeriesAggregate is the result of aggregating a set of series.
//
// It contains the remaining dimensions after aggregation (in labels), the
// resource name described by the series if any, and the aggregated value. An
// empty/nil labels map represents a global aggregate.
type SeriesAggregate struct {
	labels       map[string]string
	resourceName string
	sample       model.Sample
}

func NewSeriesAggregate(s *model.Series) (*SeriesAggregate, bool) {
	sample, ok := s.TimeWindow.Apply()
	if !ok {
		return nil, false
	}
	return &SeriesAggregate{
		labels:       maps.Clone(s.Labels),
		resourceName: s.ResourceName,
		sample:       sample,
	}, true
}

// AddControlMetric adds the series associated with the metricName metric to a
// ControlMetrics message.
//
// Series are reported according to the dimensions they have left: a series with
// no labels is reported in Values; a series with labels is reported in
// LabelledMetrics as well as the corresponding legacy field (PodMetrics,
// ContainerMetrics, or PodContainerMetrics).
//
// TODO: Remove once pod and container names are always represented with labels.
func AddControlMetric(cm *pb.ControlMetrics, metricName string, aggregates []*SeriesAggregate) *pb.ControlMetrics {
	labelled := cm.GetLabelledMetrics()
	for _, s := range aggregates {
		if len(s.labels) == 0 {
			cm.GetValues()[metricName] = s.sample.Value
			continue
		}

		podName := s.labels[label.Pod]
		containerName := s.labels[label.Container]
		switch {
		case len(s.labels) == 1 && podName != "":
			mv := metricValues(cm.GetPodMetrics(), podName)
			mv.GetValues()[metricName] = s.sample.Value
		case len(s.labels) == 1 && containerName != "":
			mv := metricValues(cm.GetContainerMetrics().GetContainerMetrics(), containerName)
			mv.GetValues()[metricName] = s.sample.Value
		case len(s.labels) == 2 && podName != "" && containerName != "":
			podMetricValues(cm.GetPodContainerMetrics(), podName, containerName).GetValues()[metricName] = s.sample.Value
		}

		labelled = append(labelled, pb.LabelledControlMetrics_builder{
			Name:   new(metricName),
			Value:  new(s.sample.Value),
			Labels: toProtoLabels(s.labels),
		}.Build())
	}
	if len(labelled) > 0 {
		cm.SetLabelledMetrics(labelled)
	}
	return cm
}

func toProtoLabels(labels map[string]string) []*pb.MetricLabel {
	res := make([]*pb.MetricLabel, 0, len(labels))
	for k, v := range labels {
		res = append(res, pb.MetricLabel_builder{
			Key:   new(k),
			Value: new(v),
		}.Build())
	}
	return res
}

// podMetricValues returns the MetricValues entry for containerName within
// podName, creating the intermediate entries if they do not exist yet.
func podMetricValues(pcm map[string]*pb.ContainerMetrics, podName, containerName string) *pb.MetricValues {
	cm, ok := pcm[podName]
	if !ok {
		cm = pb.ContainerMetrics_builder{ContainerMetrics: make(map[string]*pb.MetricValues)}.Build()
		pcm[podName] = cm
	}
	mv, ok := cm.GetContainerMetrics()[containerName]
	if !ok {
		mv = pb.MetricValues_builder{Values: make(map[string]float64)}.Build()
		cm.GetContainerMetrics()[containerName] = mv
	}
	return mv
}

// metricValues returns the MetricValues entry stored under key, creating it
// (and its nested map) if it does not exist yet.
func metricValues(all map[string]*pb.MetricValues, key string) *pb.MetricValues {
	mv, ok := all[key]
	if !ok {
		mv = pb.MetricValues_builder{Values: make(map[string]float64)}.Build()
		all[key] = mv
	}
	return mv
}

func removeLabelsDimension(aggregates []*SeriesAggregate) {
	for _, s := range aggregates {
		maps.DeleteFunc(s.labels, func(k, _ string) bool {
			return k != label.Pod && k != label.Container
		})
	}
}

func removeContainerDimension(aggregates []*SeriesAggregate) {
	for _, s := range aggregates {
		delete(s.labels, label.Container)
	}
}

func removePodDimension(aggregates []*SeriesAggregate) {
	for _, s := range aggregates {
		delete(s.labels, label.Pod)
	}
}

// filter returns true if any of the provided filters matches the aggregate, in
// which case it should be dropped.
func filter(agg *SeriesAggregate, workload map[string]*pb.PodState, now time.Time, filters []SeriesFilter) bool {
	for _, f := range filters {
		if f(workload, agg, now) {
			return true
		}
	}
	return false
}

// groupBy merges aggregates that have identical dimensions using the reducer
// reduce. Input aggregates are modified and the output is not ordered.
func groupBy(aggregates []*SeriesAggregate, reduce SeriesReducer) []*SeriesAggregate {
	groups := make(map[model.SeriesID]*SeriesAggregate)
	samples := make(map[model.SeriesID][]model.Sample)
	for _, s := range aggregates {
		id := model.NewSeriesID(s.labels)
		if g, ok := groups[id]; ok {
			if g.resourceName != s.resourceName {
				g.resourceName = ""
			}
		} else {
			groups[id] = s
		}
		samples[id] = append(samples[id], s.sample)
	}
	result := make([]*SeriesAggregate, 0, len(groups))
	for id, g := range groups {
		g.sample = reduce(slices.Values(samples[id]))
		result = append(result, g)
	}
	return result
}

// NewTimeWindow returns the time window for a series of samples of type typ of
// the given metric definition.
func NewTimeWindow(def *pb.MetricDefinition, typ model.SampleType) (model.TimeWindow, error) {
	switch {
	case def.HasGauge():
		return NewLatestAggregation(time.Minute), nil
	case def.HasRate():
		return NewRateAggregation(def.GetRate().GetWindow().AsDuration(), typ), nil
	case def.HasDistribution():
		// Bucket rates over the same freshness window as gauges.
		return NewDistributionAggregation(time.Minute), nil
	case def.HasDeprecatedDecayingDistribution():
		return NewDeprecatedDecayingDistributionAggregation(def.GetDeprecatedDecayingDistribution(), typ), nil
	case def.HasAggregation():
		return newTemporalTimeWindow(def.GetAggregation().GetTemporal(), typ)
	default:
		return nil, fmt.Errorf("metric %q has no supported intent", def.GetName())
	}
}

func newTemporalTimeWindow(t *pb.TemporalAggregation, typ model.SampleType) (model.TimeWindow, error) {
	if t == nil {
		return NewLatestAggregation(time.Minute), nil
	}
	window := t.GetWindow().AsDuration()
	switch {
	case t.GetOp() == "Avg":
		return NewAverageTimeWindow(window), nil
	case t.GetOp() == "Max":
		return NewMaxAggregation(window), nil
	case t.GetOp() == "Last":
		if window == 0 {
			window = time.Minute
		}
		return NewLatestAggregation(window), nil
	case strings.HasPrefix(t.GetOp(), "DecayingDistribution"):
		dd, err := ParseDecayingDistribution(t.GetOp())
		if err != nil {
			return nil, fmt.Errorf("parsing decaying distribution %q: %w", t.GetOp(), err)
		}
		if typ != model.SampleTypeGauge {
			return nil, fmt.Errorf("decaying distribution: unsupported %s metric type", typ)
		}
		return NewDecayingDistributionTimeWindow(window, dd)
	default:
		return nil, fmt.Errorf("unsupported temporal aggregation %q", t.GetOp())
	}
}

// RateAggregation computes the per-second rate of change of a scalar series
// over a sliding window: its increase between the oldest and the newest
// samples of the window, divided by the time elapsed between them. A window
// of zero duration computes the instantaneous rate, between the last two
// samples of the series.
type RateAggregation struct {
	sampleWindow
	// typ is the type of the samples of the series: the increase of a counter
	// accounts for its resets.
	typ model.SampleType
}

var _ model.TimeWindow = (*RateAggregation)(nil)

// NewRateAggregation returns a rate window of the given duration for a series
// of samples of type typ. A zero duration computes the instantaneous rate,
// between the last two samples of the series.
func NewRateAggregation(duration time.Duration, typ model.SampleType) *RateAggregation {
	return &RateAggregation{
		sampleWindow: newSamplesWindow(duration),
		typ:          typ,
	}
}

func (r *RateAggregation) Apply() (model.Sample, bool) {
	if r.Len() < 2 {
		return model.Sample{}, false
	}
	oldest, newest := r.oldest(), r.newest()
	deltaTime := newest.Timestamp.Sub(oldest.Timestamp).Seconds()
	if deltaTime == 0 {
		return model.Sample{}, false
	}
	return model.Sample{Value: r.increase() / deltaTime}, true
}

// increase returns how much the series grew over the window, which must hold
// at least one sample. A gauge may go up or down, so its increase is simply
// the difference between the newest and the oldest samples. A counter only
// increases, except when its source resets it (e.g. on restart): a counter
// sample lower than the previous one marks a reset, and the value the counter
// had reached before it is added back, as the counter counted from zero
// since.
func (r *RateAggregation) increase() float64 {
	total := r.newest().Value - r.oldest().Value
	if r.typ != model.SampleTypeCounter {
		return total
	}

	// Handle counter resets.
	prev := r.oldest()
	for s := range r.All() {
		if s.Value < prev.Value {
			total += prev.Value
		}
		prev = s
	}
	return total
}

// DistributionAggregation computes the per-second rate of each bucket of a
// cumulative distribution, from the oldest and the newest distributions of a
// sliding window. Only distribution samples are supported: scalar samples are
// ignored.
//
// Apply returns the bucket rates rather than a percentile, so that the
// distributions of several series can be merged by the series reducers
// before the percentile is extracted.
type DistributionAggregation struct {
	sampleWindow
}

var _ model.TimeWindow = (*DistributionAggregation)(nil)

func NewDistributionAggregation(duration time.Duration) *DistributionAggregation {
	return &DistributionAggregation{
		sampleWindow: newSamplesWindow(duration),
	}
}

func (d *DistributionAggregation) AddSample(sample model.Sample) {
	if sample.Distribution == nil {
		return
	}
	d.sampleWindow.AddSample(sample)
}

func (d *DistributionAggregation) Apply() (model.Sample, bool) {
	if d.Len() < 2 {
		return model.Sample{}, false
	}
	oldest, newest := d.oldest(), d.newest()
	deltaTime := newest.Timestamp.Sub(oldest.Timestamp).Seconds()
	if deltaTime == 0 {
		return model.Sample{}, false
	}
	return model.Sample{Distribution: model.RateDistribution(oldest.Distribution, newest.Distribution, deltaTime)}, true
}

type MaxTimeWindow struct {
	sampleWindow
}

var _ model.TimeWindow = (*MaxTimeWindow)(nil)

func NewMaxAggregation(duration time.Duration) *MaxTimeWindow {
	return &MaxTimeWindow{
		sampleWindow: newSamplesWindow(duration),
	}
}

func (m *MaxTimeWindow) Apply() (model.Sample, bool) {
	if m.Len() == 0 {
		return model.Sample{}, false
	}
	maxValue := -math.MaxFloat64
	for s := range m.All() {
		if s.Value > maxValue {
			maxValue = s.Value
		}
	}
	return model.Sample{Value: maxValue}, true
}

type AvgTimeWindow struct {
	sampleWindow
}

var _ model.TimeWindow = (*AvgTimeWindow)(nil)

func NewAverageTimeWindow(duration time.Duration) *AvgTimeWindow {
	return &AvgTimeWindow{
		sampleWindow: newSamplesWindow(duration),
	}
}

func (m *AvgTimeWindow) Apply() (model.Sample, bool) {
	n := m.Len()
	if n == 0 {
		return model.Sample{}, false
	}
	var sum float64
	for s := range m.All() {
		sum += s.Value
	}
	return model.Sample{Value: sum / float64(n)}, true
}

type LatestTimeWindow struct {
	sampleWindow
}

var _ model.TimeWindow = (*LatestTimeWindow)(nil)

func NewLatestAggregation(duration time.Duration) *LatestTimeWindow {
	return &LatestTimeWindow{
		sampleWindow: newSamplesWindow(duration),
	}
}

func (m *LatestTimeWindow) Apply() (model.Sample, bool) {
	if m.Len() == 0 {
		return model.Sample{}, false
	}
	return m.newest(), true
}

// DeprecatedDecayingDistributionAggregation accumulates the samples of a series into a
// time-decaying histogram. When a rate window is configured, the histogram
// accumulates the rate of the samples computed over that window instead.
//
// Apply returns the histogram itself rather than a percentile, so that the
// distributions of several series can be merged by the series reducers
// before the percentile is extracted.
type DeprecatedDecayingDistributionAggregation struct {
	// histogram is nil when the definition could not be parsed, in which case
	// the aggregation never reports a value.
	histogram *model.DecayingHistogram
	// rate converts the samples into rates. Nil when no rate window is
	// configured.
	rate *RateAggregation
}

var _ model.TimeWindow = (*DeprecatedDecayingDistributionAggregation)(nil)

// NewDeprecatedDecayingDistributionAggregation returns the decaying distribution def
// describes, for a series of samples of type typ.
func NewDeprecatedDecayingDistributionAggregation(def *pb.DeprecatedDecayingDistribution, typ model.SampleType) *DeprecatedDecayingDistributionAggregation {
	halfLife := def.GetHalfLife().AsDuration()
	// The reference time is set by the first sample.
	histogram, _ := model.NewDeprecatedDecayingHistogram(time.Time{}, halfLife, def.GetBucketSize())
	a := &DeprecatedDecayingDistributionAggregation{histogram: histogram}
	if def.HasRate() {
		a.rate = NewRateAggregation(def.GetRate().AsDuration(), typ)
	}
	return a
}

func (d *DeprecatedDecayingDistributionAggregation) AddSample(sample model.Sample) {
	if d.rate != nil {
		d.rate.AddSample(sample)
		rate, ok := d.rate.Apply()
		if !ok {
			return
		}
		sample.Value = rate.Value
	}
	t := sample.Timestamp
	if d.histogram.ReferenceTime.IsZero() {
		d.histogram.ReferenceTime = t
	}
	d.histogram.Add(sample.Value, t)
}

func (d *DeprecatedDecayingDistributionAggregation) Apply() (model.Sample, bool) {
	if d.histogram == nil || d.histogram.TotalWeight == 0 {
		return model.Sample{}, false
	}
	return model.Sample{DecayingHistogram: d.histogram}, true
}

// sampleWindow holds the samples that fall within a sliding time window.
//
// A window of zero duration is not empty: it holds the last two samples, the
// newest one and the one before it. It is the window of the instantaneous
// rates, computed between the last two samples of a series.
//
// The samples are stored oldest first in a ring buffer, in the half-open
// index range [start, end). At least one slot is always kept free, so that
// start == end unambiguously means the window is empty.
type sampleWindow struct {
	duration   time.Duration
	samples    []model.Sample
	start, end int
}

func newSamplesWindow(duration time.Duration) sampleWindow {
	return sampleWindow{duration: duration}
}

// AddSample appends sample to the window, after dropping the samples that
// have fallen out of the window relative to the sample timestamp.
func (m *sampleWindow) AddSample(sample model.Sample) {
	m.prune(sample.Timestamp)
	// Never let the buffer fill up completely, so that start == end can
	// only mean that the window is empty.
	if m.Len()+1 >= len(m.samples) {
		m.grow()
	}
	m.samples[m.end] = sample
	m.end = (m.end + 1) % len(m.samples)
}

// prune drops the samples that have fallen out of the window relative to now,
// ahead of the addition of a new sample. A window of zero duration keeps its
// newest sample, however old, for the new sample to pair with.
func (m *sampleWindow) prune(now time.Time) {
	keep := 0
	if m.duration == 0 {
		keep = 1
	}
	cutoff := now.Add(-m.duration)
	for m.Len() > keep && m.samples[m.start].Timestamp.Before(cutoff) {
		m.start = (m.start + 1) % len(m.samples)
	}
}

// grow doubles the capacity of the ring buffer, moving the samples to the
// beginning of the new buffer.
func (m *sampleWindow) grow() {
	n := m.Len()
	grown := make([]model.Sample, max(2, 2*len(m.samples)))
	for i := range n {
		grown[i] = m.samples[(m.start+i)%len(m.samples)]
	}
	m.samples = grown
	m.start, m.end = 0, n
}

// Len returns the number of samples currently in the window.
func (m *sampleWindow) Len() int {
	if m.end >= m.start {
		return m.end - m.start
	}
	return m.end - m.start + len(m.samples)
}

// oldest returns the oldest sample in the window, which must not be empty.
func (m *sampleWindow) oldest() model.Sample {
	return m.samples[m.start]
}

// newest returns the newest sample in the window, which must not be empty.
func (m *sampleWindow) newest() model.Sample {
	return m.samples[(m.end+len(m.samples)-1)%len(m.samples)]
}

// All returns an iterator over the samples currently in the window, ordered
// from oldest to newest.
func (m *sampleWindow) All() iter.Seq[model.Sample] {
	return func(yield func(model.Sample) bool) {
		for i := m.start; i != m.end; i = (i + 1) % len(m.samples) {
			if !yield(m.samples[i]) {
				return
			}
		}
	}
}
