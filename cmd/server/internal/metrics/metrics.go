package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	ControlMetricValue = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "xas_control_metric_value",
			Help: "The aggregated value of a control metric defined in a ScalingPolicy",
		},
		[]string{
			"policy_cluster", "policy_namespace", "policy_name",
			"workload_group", "workload_version", "workload_kind", "workload_name",
			"control_metric_name",
		},
	)

	ReplicasRecommended = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "xas_replicas_recommended",
			Help: "The number of replicas recommended by the xAS Server",
		},
		[]string{
			"policy_cluster", "policy_namespace", "policy_name",
			"workload_group", "workload_version", "workload_kind", "workload_name",
		},
	)

	PersistenceCheckpointsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "xas_persistence_checkpoints_total",
			Help: "Total number of virtual shard checkpoints attempted by result",
		},
		[]string{"result"},
	)

	PersistenceCheckpointDurationSeconds = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "xas_persistence_checkpoint_duration_seconds",
			Help:    "Duration of virtual shard checkpoint operations in seconds",
			Buckets: prometheus.DefBuckets,
		},
	)

	PersistenceCheckpointBytes = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "xas_persistence_checkpoint_bytes",
			Help:    "Compressed byte size of written virtual shard checkpoints",
			Buckets: prometheus.ExponentialBuckets(1024, 2, 16),
		},
	)

	PersistenceRecoveredHistogramsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "xas_persistence_recovered_histograms_total",
			Help: "Total number of decaying histograms restored from durable storage",
		},
	)

	PersistenceRecoveredEventsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "xas_persistence_recovered_events_total",
			Help: "Total number of pod lifecycle events restored from durable storage",
		},
	)
)

func RecordControlMetric(cluster, ns, pol, group, version, kind, wlName, controlMetric string, val float64) {
	ControlMetricValue.WithLabelValues(cluster, ns, pol, group, version, kind, wlName, controlMetric).Set(val)
}

func RecordRecommendation(cluster, ns, pol, group, version, kind, wlName string, replicas int32) {
	ReplicasRecommended.WithLabelValues(cluster, ns, pol, group, version, kind, wlName).Set(float64(replicas))
}

func RecordCheckpoint(success bool, d time.Duration, sizeBytes int) {
	PersistenceCheckpointDurationSeconds.Observe(d.Seconds())
	if success {
		PersistenceCheckpointsTotal.WithLabelValues("success").Inc()
		if sizeBytes > 0 {
			PersistenceCheckpointBytes.Observe(float64(sizeBytes))
		}
		return
	}
	PersistenceCheckpointsTotal.WithLabelValues("error").Inc()
}

func RecordRecovered(histograms, events int) {
	if histograms > 0 {
		PersistenceRecoveredHistogramsTotal.Add(float64(histograms))
	}
	if events > 0 {
		PersistenceRecoveredEventsTotal.Add(float64(events))
	}
}
