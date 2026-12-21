package aggregation

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
)

// DecayingDistribution holds the parsed parameters of a
// "DecayingDistribution(<bucketSize>,<percentile>)" temporal aggregation
// operator.
type DecayingDistribution struct {
	// BucketSize is the histogram bucket size, parsed from a Kubernetes quantity.
	BucketSize float64
	// Percentile is the percentile to extract, in the [0, 1] range.
	Percentile float64
}

// ParseDecayingDistribution parses a temporal aggregation operator of the form
// "DecayingDistribution(<bucketSize>,<percentile>)", where <bucketSize> is a
// positive Kubernetes quantity (e.g. "100Mi", "0.1") and <percentile> is a
// percentile between p0 and p100 (e.g. "p99", "p99.9").
func ParseDecayingDistribution(op string) (*DecayingDistribution, error) {
	inner, ok := strings.CutPrefix(op, "DecayingDistribution(")
	if !ok || !strings.HasSuffix(inner, ")") {
		return nil, errors.New("wrong prefix")
	}
	inner = strings.TrimSuffix(inner, ")")

	parts := strings.Split(inner, ",")
	if len(parts) != 2 {
		return nil, fmt.Errorf("unexpected number of arguments: %d (expected 2)", len(parts))
	}

	bucketSizeStr := strings.TrimSpace(parts[0])
	if bucketSizeStr == "" {
		return nil, errors.New("missing bucket size")
	}
	q, err := resource.ParseQuantity(bucketSizeStr)
	if err != nil {
		return nil, fmt.Errorf("invalid bucket size %q: %w", bucketSizeStr, err)
	}
	bucketSize := q.AsApproximateFloat64()
	if bucketSize <= 0 || math.IsNaN(bucketSize) || math.IsInf(bucketSize, 0) {
		return nil, fmt.Errorf("invalid bucket size %q (must be positive)", bucketSizeStr)
	}

	percentileStr := strings.TrimSpace(parts[1])
	percentile, err := parsePercentile(percentileStr)
	if err != nil {
		return nil, fmt.Errorf("invalid percentile %q: %s", percentileStr, err)
	}

	return &DecayingDistribution{
		BucketSize: bucketSize,
		Percentile: percentile,
	}, nil
}

// parsePercentile parses a percentile string (e.g. 'p95'). Returns a number
// between 0 and 1.
func parsePercentile(s string) (float64, error) {
	if len(s) < 2 || (s[0] != 'p') {
		return 0, errors.New("percentile must start with 'p'")
	}
	numStr := s[1:]
	val, err := strconv.ParseFloat(numStr, 64)
	if err != nil || math.IsNaN(val) || val < 0 || val > 100 {
		return 0, errors.New("percentile must be between 0 and 100")
	}
	return val / 100.0, nil
}

// DecayingDistributionTimeWindow accumulates gauge samples of a series into a
// time-decaying histogram and reports a configured percentile.
type DecayingDistributionTimeWindow struct {
	histogram  *model.DecayingHistogram
	percentile float64
}

var _ model.DurableTimeWindow = (*DecayingDistributionTimeWindow)(nil)

// NewDecayingDistributionTimeWindow returns a decaying distribution time window
// with the given half-life and parsed parameters.
func NewDecayingDistributionTimeWindow(halfLife time.Duration, cfg *DecayingDistribution) (*DecayingDistributionTimeWindow, error) {
	if cfg == nil {
		return nil, fmt.Errorf("decaying distribution config is required")
	}
	histogram, err := model.NewDecayingHistogram(time.Time{}, halfLife, cfg.BucketSize)
	if err != nil {
		return nil, err
	}
	return &DecayingDistributionTimeWindow{
		histogram:  histogram,
		percentile: cfg.Percentile,
	}, nil
}

func (d *DecayingDistributionTimeWindow) AddSample(sample model.Sample) {
	if d.histogram.ReferenceTime.IsZero() {
		d.histogram.ReferenceTime = sample.Timestamp
	}
	d.histogram.Add(sample.Value, sample.Timestamp)
}

func (d *DecayingDistributionTimeWindow) Apply() (model.Sample, bool) {
	if !d.HasData() {
		return model.Sample{}, false
	}
	// A percentile is not affected by the decay, so the histogram does not need
	// to be decayed to the current time first.
	return model.Sample{Value: d.histogram.Percentile(d.percentile, d.histogram.ReferenceTime)}, true
}

func (d *DecayingDistributionTimeWindow) HasData() bool {
	return d.histogram != nil && d.histogram.TotalWeight > 0 && len(d.histogram.Buckets) > 0
}

func (d *DecayingDistributionTimeWindow) DurableHistogram() *model.DecayingHistogram {
	if !d.HasData() {
		return nil
	}
	return d.histogram.Clone()
}

func (d *DecayingDistributionTimeWindow) RestoreHistogram(h *model.DecayingHistogram) error {
	if err := validateCompatibleHistogram(d.histogram, h); err != nil {
		return err
	}
	d.histogram = h.Clone()
	return nil
}

func validateCompatibleHistogram(dst, src *model.DecayingHistogram) error {
	if src == nil {
		return fmt.Errorf("cannot restore nil histogram")
	}
	if dst == nil {
		return fmt.Errorf("metric definition has no valid decaying histogram")
	}
	if dst.HalfLife != src.HalfLife {
		return fmt.Errorf("histogram half-life mismatch: got %v, want %v", src.HalfLife, dst.HalfLife)
	}
	if dst.BucketSize != src.BucketSize {
		return fmt.Errorf("histogram bucket size mismatch: got %v, want %v", src.BucketSize, dst.BucketSize)
	}
	return nil
}

func (d *DecayingDistributionTimeWindow) IsExpired(now time.Time, maxIdle time.Duration) bool {
	return d.histogram.IsExpired(now, maxIdle)
}
