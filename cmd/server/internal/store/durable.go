package store

import (
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

const (
	// DefaultHistogramIdleRetention is the upper-bound idle retention for
	// durable decaying histograms when persistence is disabled.
	DefaultHistogramIdleRetention = 7 * 24 * time.Hour
	// DefaultOrphanRetention is how long unattached hydrated state is kept
	// when not overridden by configuration.
	DefaultOrphanRetention = time.Hour
)

// RetentionConfig provides reloadable retention bounds to MemoryStore.
type RetentionConfig interface {
	OrphanRetention() time.Duration
	HistogramIdleRetention() time.Duration
	EventRetention() time.Duration
}

type defaultRetentionConfig struct{}

func (defaultRetentionConfig) OrphanRetention() time.Duration { return DefaultOrphanRetention }
func (defaultRetentionConfig) HistogramIdleRetention() time.Duration {
	return DefaultHistogramIdleRetention
}
func (defaultRetentionConfig) EventRetention() time.Duration { return DefaultEventRetention }

// DurableVShardSnapshot is a deep-copied, off-lock snapshot of all durable
// state owned by a single virtual shard.
type DurableVShardSnapshot struct {
	VShardID     uint32
	DirtyVersion uint64
	CreatedAt    time.Time
	Policies     []DurablePolicySnapshot
}

// DurablePolicySnapshot holds the durable histograms and pod lifecycle events
// of a single policy (live, unattached hydrated, or live with staged
// recommender metrics).
type DurablePolicySnapshot struct {
	ID            policy.ID
	Metrics       []DurableMetricSnapshot
	Events        []*pb.PodEvent
	OrphanedSince time.Time
}

// DurableMetricSnapshot holds the durable decaying histogram state of a single
// metric definition.
type DurableMetricSnapshot struct {
	Name          string
	Owner         string
	Definition    *pb.MetricDefinition
	ResourceName  string
	SampleType    model.SampleType
	Series        []DurableSeriesSnapshot
	OrphanedSince time.Time
}

// DurableSeriesSnapshot holds one series' decaying histogram and liveness
// timestamps.
type DurableSeriesSnapshot struct {
	Labels           map[string]string
	LastRawTimestamp time.Time
	LastRawWindow    time.Duration
	LastIngested     time.Time
	Histogram        *model.DecayingHistogram
}

// RestoreStats summarizes what was hydrated into a virtual shard.
type RestoreStats struct {
	Policies   int
	Histograms int
	Events     int
}
