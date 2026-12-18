package internal

import (
	"fmt"
	"log/slog"
	"sort"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

type KubeletPodMetrics struct {
	Containers map[string]*KubeletContainerMetrics
}

type KubeletContainerMetrics struct {
	CPUUsageSeconds *float64
	MemoryBytes     *float64
	Timestamp       *int64 // Milliseconds
}

type sampleState struct {
	timestamp time.Time
	value     float64
}

// kubeletExporter exports the CPU and memory usage of containers scraped
// from the kubelet's /metrics/resource endpoint. Samples are labeled with the
// node name when the nodeLabel param is set to kubernetes.io/hostname. It
// keeps the previous CPU samples of the containers, from which CPU usage is
// computed.
type kubeletExporter struct {
	// nodeName is the node of the kubelet, used when the nodeLabel param
	// requests kubernetes.io/hostname.
	nodeName    string
	lastSamples map[string]sampleState
	// seen holds the keys of the samples used since the last forgetUnseen.
	seen map[string]bool
}

func newKubeletExporter(nodeName string) *kubeletExporter {
	return &kubeletExporter{
		nodeName:    nodeName,
		lastSamples: make(map[string]sampleState),
		seen:        make(map[string]bool),
	}
}

func (e *kubeletExporter) Export(families map[string]*dto.MetricFamily, pod corev1.Pod, m *pb.MetricDefinition, class *xasv1.MetricProviderClass) []*pb.MetricBatch {
	return e.processKubeletMetric(pod, m, kubeletPodMetrics(families), class)
}

func (e *kubeletExporter) WantedFamilies(m *pb.MetricDefinition, class *xasv1.MetricProviderClass) []string {
	switch param(m, class, "type") {
	case "cpu":
		return []string{"container_cpu_usage_seconds_total"}
	case "memory":
		return []string{"container_memory_working_set_bytes"}
	default:
		return nil
	}
}

// forgetUnseen forgets the previous samples of the containers that weren't
// exported since the last call, e.g. because they are gone.
func (e *kubeletExporter) forgetUnseen() {
	for k := range e.lastSamples {
		if !e.seen[k] {
			delete(e.lastSamples, k)
		}
	}
	e.seen = make(map[string]bool)
}

// kubeletPodMetrics returns the CPU and memory usage of the containers in the
// metric families scraped from the kubelet, keyed by "namespace/pod".
func kubeletPodMetrics(families map[string]*dto.MetricFamily) map[string]*KubeletPodMetrics {
	result := make(map[string]*KubeletPodMetrics)

	if fam, ok := families["container_cpu_usage_seconds_total"]; ok {
		for _, m := range fam.Metric {
			ns := getLabel(m, "namespace")
			pod := getLabel(m, "pod")
			container := getLabel(m, "container")
			if ns == "" || pod == "" || container == "" {
				continue
			}

			key := ns + "/" + pod
			if result[key] == nil {
				result[key] = &KubeletPodMetrics{Containers: make(map[string]*KubeletContainerMetrics)}
			}
			if result[key].Containers[container] == nil {
				result[key].Containers[container] = &KubeletContainerMetrics{}
			}

			val := m.Counter.GetValue()
			result[key].Containers[container].CPUUsageSeconds = &val
			if m.TimestampMs != nil {
				ts := *m.TimestampMs
				result[key].Containers[container].Timestamp = &ts
			}
		}
	}

	if fam, ok := families["container_memory_working_set_bytes"]; ok {
		for _, m := range fam.Metric {
			ns := getLabel(m, "namespace")
			pod := getLabel(m, "pod")
			container := getLabel(m, "container")
			if ns == "" || pod == "" || container == "" {
				continue
			}

			key := ns + "/" + pod
			if result[key] == nil {
				result[key] = &KubeletPodMetrics{Containers: make(map[string]*KubeletContainerMetrics)}
			}
			if result[key].Containers[container] == nil {
				result[key].Containers[container] = &KubeletContainerMetrics{}
			}

			val := m.Gauge.GetValue()
			result[key].Containers[container].MemoryBytes = &val
			if m.TimestampMs != nil {
				ts := *m.TimestampMs
				result[key].Containers[container].Timestamp = &ts
			}
		}
	}

	return result
}

func getLabel(m *dto.Metric, name string) string {
	for _, pair := range m.Label {
		if pair.GetName() == name {
			return pair.GetValue()
		}
	}
	return ""
}

func (e *kubeletExporter) processKubeletMetric(pod corev1.Pod, m *pb.MetricDefinition, podStatsMap map[string]*KubeletPodMetrics, class *xasv1.MetricProviderClass) []*pb.MetricBatch {
	getParam := func(key string) string { return param(m, class, key) }

	key := pod.Namespace + "/" + pod.Name
	podStats, ok := podStatsMap[key]
	if !ok {
		return nil
	}

	metricType := getParam("type")
	metricMode := getParam("mode")
	nodeLabel := getParam("nodeLabel")
	attachHostname := false
	switch nodeLabel {
	case "":
	case label.Hostname:
		attachHostname = e.nodeName != ""
	default:
		slog.Warn("Unsupported nodeLabel param; only kubernetes.io/hostname is supported", "nodeLabel", nodeLabel, "metric", m.GetName())
	}

	// Everything is computed and emitted per container: one batch per
	// container, each carrying that container's own sample. The Server
	// keeps the per-container breakdown in
	// ControlMetrics.pod_container_metrics[pod].container_metrics and derives
	// the pod-level value from the container samples.
	batches := make([]*pb.MetricBatch, 0, len(podStats.Containers))

	for cName, cStats := range podStats.Containers {
		val, ts, ok := e.containerUsage(pod, cName, cStats, metricType, m.GetOwner(), m.GetName())
		if !ok {
			continue
		}

		if metricMode == "utilization" {
			// Utilization is a per-container ratio: the container usage over
			// the request of that very same container. A container without a
			// request for this resource has no meaningful ratio, so it is
			// skipped.
			req, ok := getContainerRequest(&pod, cName, metricType)
			if !ok || req <= 0 {
				continue
			}
			val /= req
		}

		sample := pb.MetricSample_builder{
			Name:         new(m.GetName()),
			Owner:        new(m.GetOwner()),
			ResourceName: new(metricType),
			Gauge:        new(val),
			Timestamp:    timestamppb.New(ts),
		}.Build()
		if attachHostname {
			sample.SetLabels(map[string]string{label.Hostname: e.nodeName})
		}

		batches = append(batches, pb.MetricBatch_builder{
			PodName:       new(pod.Name),
			ContainerName: new(cName),
			Samples:       []*pb.MetricSample{sample},
		}.Build())
	}

	if len(batches) == 0 {
		return nil
	}

	// Map iteration order is random; sort for deterministic output.
	sort.Slice(batches, func(i, j int) bool { return batches[i].GetContainerName() < batches[j].GetContainerName() })
	return batches
}

// containerUsage returns the current usage of a single container for the given
// metric type as a gauge, along with the timestamp of the sample.
//
// For "cpu" the raw kubelet counter is converted into a rate (cores) using the
// previously scraped sample, so no value is reported on the very first scrape.
// For "memory" the working set gauge is reported as is (bytes).
func (e *kubeletExporter) containerUsage(pod corev1.Pod, containerName string, cStats *KubeletContainerMetrics, metricType, metricOwner, metricName string) (float64, time.Time, bool) {
	timestamp := func() time.Time {
		if cStats.Timestamp != nil {
			return time.UnixMilli(*cStats.Timestamp)
		}
		return time.Now()
	}

	switch {
	case metricType == "cpu" && cStats.CPUUsageSeconds != nil:
		rawVal := *cStats.CPUUsageSeconds
		ts := timestamp()

		stateKey := fmt.Sprintf("%s/%s/%s/cpu/%s/%s", pod.Namespace, pod.Name, containerName, metricOwner, metricName)
		e.seen[stateKey] = true

		last, ok := e.lastSamples[stateKey]
		e.lastSamples[stateKey] = sampleState{timestamp: ts, value: rawVal}

		if !ok || !ts.After(last.timestamp) {
			return 0, time.Time{}, false
		}

		diff := rawVal - last.value
		if diff < 0 {
			// Counter reset (container restart): treat the current value as
			// the delta.
			diff = rawVal
		}
		return diff / ts.Sub(last.timestamp).Seconds(), ts, true

	case metricType == "memory" && cStats.MemoryBytes != nil:
		return *cStats.MemoryBytes, timestamp(), true
	}

	return 0, time.Time{}, false
}

func getContainerRequest(pod *corev1.Pod, containerName, metricType string) (float64, bool) {
	for _, c := range pod.Spec.Containers {
		if c.Name == containerName {
			if metricType == "cpu" {
				if q, ok := c.Resources.Requests[corev1.ResourceCPU]; ok {
					return float64(q.MilliValue()) / 1000.0, true
				}
			} else if metricType == "memory" {
				if q, ok := c.Resources.Requests[corev1.ResourceMemory]; ok {
					return float64(q.Value()), true
				}
			}
			return 0, false
		}
	}
	return 0, false
}
