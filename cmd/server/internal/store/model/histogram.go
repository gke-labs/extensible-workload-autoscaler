package model

import (
	"fmt"
	"maps"
	"math"
	"sort"
	"time"
)

const decayMinFactor = 1e-6

// DecayingHistogram implements a time-decaying histogram.
// Samples are weighted based on their age relative to a half-life.
type DecayingHistogram struct {
	HalfLife   time.Duration
	BucketSize float64

	// buckets maps bucket_index -> weighted_count
	Buckets map[int]float64
	// Reference timestamp for decay calculation
	ReferenceTime time.Time
	// Total weighted count
	TotalWeight float64
}

// NewDecayingHistogram creates a new decaying histogram with the
// given positive bucket size and half-life.
func NewDecayingHistogram(now time.Time, halfLife time.Duration, bucketSize float64) (*DecayingHistogram, error) {
	if bucketSize <= 0 || math.IsNaN(bucketSize) || math.IsInf(bucketSize, 0) {
		return nil, fmt.Errorf("bucket size must be positive, got %v", bucketSize)
	}
	if halfLife <= 0 {
		return nil, fmt.Errorf("half-life must be positive, got %v", halfLife)
	}
	return &DecayingHistogram{
		HalfLife:      halfLife,
		BucketSize:    bucketSize,
		Buckets:       make(map[int]float64),
		ReferenceTime: now,
		TotalWeight:   0,
	}, nil
}

// Add sample to the histogram.
func (h *DecayingHistogram) Add(value float64, timestamp time.Time) {
	if timestamp.Before(h.ReferenceTime) {
		// Sample is from the past. Add it with a reduced weight
		// equivalent to what it would be if it had been added at its own time
		// and then decayed to the current ReferenceTime.
		elapsed := h.ReferenceTime.Sub(timestamp)
		weight := math.Pow(0.5, float64(elapsed)/float64(h.HalfLife))
		if weight < decayMinFactor {
			return
		}

		bucketIdx := int(math.Floor(value / h.BucketSize))
		h.Buckets[bucketIdx] += weight
		h.TotalWeight += weight
		return
	}

	// Decay existing data to the new timestamp
	h.decay(timestamp)

	// Add new sample with weight 1.0 (since it's "now")
	bucketIdx := int(math.Floor(value / h.BucketSize))
	h.Buckets[bucketIdx] += 1.0
	h.TotalWeight += 1.0
}

// decay updates the weights of all buckets based on the elapsed time.
func (h *DecayingHistogram) decay(now time.Time) {
	if now.Before(h.ReferenceTime) || now.Equal(h.ReferenceTime) {
		return
	}

	elapsed := now.Sub(h.ReferenceTime)
	decayFactor := math.Pow(0.5, float64(elapsed)/float64(h.HalfLife))

	// If decay is too small, just reset (optimization)
	if decayFactor < decayMinFactor {
		h.Buckets = make(map[int]float64)
		h.TotalWeight = 0
		h.ReferenceTime = now
		return
	}

	// Apply decay and recompute TotalWeight from surviving buckets so pruned
	// buckets do not leave ghost weight in TotalWeight.
	var total float64
	for k, w := range h.Buckets {
		w *= decayFactor
		if w < decayMinFactor {
			delete(h.Buckets, k)
			continue
		}
		h.Buckets[k] = w
		total += w
	}
	h.TotalWeight = total

	h.ReferenceTime = now
}

// Percentile calculates the approximate percentile value.
func (h *DecayingHistogram) Percentile(p float64, now time.Time) float64 {
	h.decay(now)

	if h.TotalWeight == 0 {
		return 0
	}

	targetWeight := h.TotalWeight * p
	currentWeight := 0.0

	// Find the bucket containing the percentile
	// Optimization: Iterate only over existing buckets in sorted order
	indices := make([]int, 0, len(h.Buckets))
	for k := range h.Buckets {
		indices = append(indices, k)
	}
	sort.Ints(indices)

	for _, i := range indices {
		w := h.Buckets[i]
		currentWeight += w
		if currentWeight >= targetWeight {
			return float64(i+1) * h.BucketSize
		}
	}

	if len(indices) > 0 {
		return float64(indices[len(indices)-1]+1) * h.BucketSize
	}
	return 0
}

// Clone returns a deep copy of h, or nil if h is nil.
func (h *DecayingHistogram) Clone() *DecayingHistogram {
	if h == nil {
		return nil
	}
	return &DecayingHistogram{
		HalfLife:      h.HalfLife,
		BucketSize:    h.BucketSize,
		Buckets:       maps.Clone(h.Buckets),
		ReferenceTime: h.ReferenceTime,
		TotalWeight:   h.TotalWeight,
	}
}

// IsExpired reports whether h is empty or would decay below decayMinFactor (or
// exceed maxIdle without updates) as of now. It does not mutate h and is safe
// to call under a read lock.
func (h *DecayingHistogram) IsExpired(now time.Time, maxIdle time.Duration) bool {
	if h == nil || h.TotalWeight == 0 || len(h.Buckets) == 0 || h.HalfLife <= 0 || h.ReferenceTime.IsZero() {
		return true
	}
	if !now.After(h.ReferenceTime) {
		return false
	}
	elapsed := now.Sub(h.ReferenceTime)
	if maxIdle > 0 && elapsed > maxIdle {
		return true
	}
	decayFactor := math.Pow(0.5, float64(elapsed)/float64(h.HalfLife))
	return decayFactor < decayMinFactor
}

// RestoreDecayingHistogram constructs a DecayingHistogram from persisted fields.
func RestoreDecayingHistogram(halfLife time.Duration, bucketSize float64, referenceTime time.Time, totalWeight float64, buckets map[int]float64) (*DecayingHistogram, error) {
	h, err := NewDecayingHistogram(referenceTime, halfLife, bucketSize)
	if err != nil {
		return nil, err
	}
	if totalWeight < 0 || math.IsNaN(totalWeight) || math.IsInf(totalWeight, 0) {
		return nil, fmt.Errorf("invalid total weight: %v", totalWeight)
	}
	if (len(buckets) == 0) != (totalWeight == 0) {
		return nil, fmt.Errorf("inconsistent total weight %v for %d buckets", totalWeight, len(buckets))
	}
	if totalWeight > 0 && referenceTime.IsZero() {
		return nil, fmt.Errorf("reference time is required when total weight is positive")
	}
	var sum float64
	for k, w := range buckets {
		if w <= 0 || math.IsNaN(w) || math.IsInf(w, 0) {
			return nil, fmt.Errorf("invalid bucket %d weight: %v", k, w)
		}
		h.Buckets[k] = w
		sum += w
	}
	if math.IsInf(sum, 0) {
		return nil, fmt.Errorf("bucket weights sum overflow")
	}
	if len(buckets) > 0 && math.Abs(totalWeight-sum) > 1e-3*max(1.0, sum) {
		return nil, fmt.Errorf("total weight %v does not match bucket sum %v", totalWeight, sum)
	}
	h.TotalWeight = sum
	return h, nil
}
