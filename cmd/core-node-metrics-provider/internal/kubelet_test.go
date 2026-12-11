package internal

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
)

func TestProcessKubeletMetric(t *testing.T) {
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "main",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("100m"), // 0.1 cores
							corev1.ResourceMemory: resource.MustParse("100Mi"),
						},
					},
				},
				{
					Name: "sidecar",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("50m"), // 0.05 cores
						},
					},
				},
			},
		},
	}

	tests := []struct {
		name     string
		def      *pb.MetricDefinition
		class    *xasv1.MetricProviderClass
		metrics1 *KubeletPodMetrics
		metrics2 *KubeletPodMetrics // T+10s
		want     []*pb.MetricBatch
	}{
		{
			name: "cpu_rate_cores_per_container",
			def: pb.MetricDefinition_builder{
				Name:     new("cpu_cores"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "cpu", "mode": "usage"},
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main":    {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000000))},
				"sidecar": {CPUUsageSeconds: new(5.0), Timestamp: new(int64(1000000000))},
			}},
			metrics2: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				// Main: +1.0s in 10s -> 0.1 cores.
				// Sidecar: +0.5s in 10s -> 0.05 cores.
				// The Server sums them back to 0.15 cores for the pod.
				"main":    {CPUUsageSeconds: new(11.0), Timestamp: new(int64(1000010000))},
				"sidecar": {CPUUsageSeconds: new(5.5), Timestamp: new(int64(1000010000))},
			}},
			want: []*pb.MetricBatch{
				pb.MetricBatch_builder{
					PodName:       new("test-pod"),
					ContainerName: new("main"),
					Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_cores"), ResourceName: new("cpu"), Gauge: new(0.1), Timestamp: timestamppb.New(time.Unix(1000010, 0))}.Build()},
				}.Build(),
				pb.MetricBatch_builder{
					PodName:       new("test-pod"),
					ContainerName: new("sidecar"),
					Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_cores"), ResourceName: new("cpu"), Gauge: new(0.05), Timestamp: timestamppb.New(time.Unix(1000010, 0))}.Build()},
				}.Build(),
			},
		},
		{
			name: "cpu_usage_first_scrape",
			def: pb.MetricDefinition_builder{
				Name:     new("cpu_usage"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "cpu"}, // Usage is the default mode.
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main": {CPUUsageSeconds: new(10.25), Timestamp: new(int64(1000000250))},
			}},
			want: nil, // A rate needs a previous sample.
		},
		{
			// A counter reset (container restart) treats the current value as
			// the delta over the elapsed interval.
			name: "cpu_usage_counter_reset",
			def: pb.MetricDefinition_builder{
				Name:     new("cpu_usage"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "cpu", "mode": "usage"},
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main": {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000000))},
			}},
			metrics2: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main": {CPUUsageSeconds: new(0.5), Timestamp: new(int64(1000010000))},
			}},
			want: []*pb.MetricBatch{pb.MetricBatch_builder{
				PodName:       new("test-pod"),
				ContainerName: new("main"),
				Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_usage"), ResourceName: new("cpu"), Gauge: new(0.05), Timestamp: timestamppb.New(time.Unix(1000010, 0))}.Build()},
			}.Build()},
		},
		{
			// Sub-second kubelet timestamps are preserved for accurate deltaTime.
			name: "cpu_usage_subsecond_timestamps",
			def: pb.MetricDefinition_builder{
				Name:     new("cpu_usage"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "cpu", "mode": "usage"},
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main": {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000250))},
			}},
			metrics2: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				// +1.1s in 5.5s -> 0.2 cores.
				"main": {CPUUsageSeconds: new(11.1), Timestamp: new(int64(1000005750))},
			}},
			want: []*pb.MetricBatch{pb.MetricBatch_builder{
				PodName:       new("test-pod"),
				ContainerName: new("main"),
				Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_usage"), ResourceName: new("cpu"), Gauge: new(0.2), Timestamp: timestamppb.New(time.UnixMilli(1000005750))}.Build()},
			}.Build()},
		},
		{
			name: "cpu_usage_same_timestamp",
			def: pb.MetricDefinition_builder{
				Name:     new("cpu_usage"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "cpu", "mode": "usage"},
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main": {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000000))},
			}},
			metrics2: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main": {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000000))},
			}},
			want: nil,
		},
		{
			name: "cpu_utilization_first_scrape",
			def: pb.MetricDefinition_builder{
				Name:     new("cpu_util"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "cpu", "mode": "utilization"},
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main": {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000000))},
			}},
			want: nil, // A rate needs a previous sample.
		},
		{
			name: "cpu_utilization_from_class",
			def: pb.MetricDefinition_builder{
				Name:     new("cpu_util"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "cpu"},
			}.Build(),
			class: &xasv1.MetricProviderClass{
				Spec: xasv1.MetricProviderClassSpec{
					Config: map[string]string{"mode": "utilization"},
				},
			},
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main":    {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000000))},
				"sidecar": {CPUUsageSeconds: new(5.0), Timestamp: new(int64(1000000000))},
			}},
			metrics2: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				// Each container is rated against its own request:
				// main    0.1 cores / 0.1 request  -> 100%.
				// sidecar 0.05 cores / 0.05 request -> 100%.
				"main":    {CPUUsageSeconds: new(11.0), Timestamp: new(int64(1000010000))},
				"sidecar": {CPUUsageSeconds: new(5.5), Timestamp: new(int64(1000010000))},
			}},
			want: []*pb.MetricBatch{
				pb.MetricBatch_builder{
					PodName:       new("test-pod"),
					ContainerName: new("main"),
					Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(1.0), Timestamp: timestamppb.New(time.Unix(1000010, 0))}.Build()},
				}.Build(),
				pb.MetricBatch_builder{
					PodName:       new("test-pod"),
					ContainerName: new("sidecar"),
					Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_util"), ResourceName: new("cpu"), Gauge: new(1.0), Timestamp: timestamppb.New(time.Unix(1000010, 0))}.Build()},
				}.Build(),
			},
		},
		{
			name: "memory_bytes",
			def: pb.MetricDefinition_builder{
				Name:     new("mem_bytes"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "memory"},
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main": {MemoryBytes: new(float64(1024 * 1024)), Timestamp: new(int64(1000000000))}, // 1Mi
			}},
			want: []*pb.MetricBatch{pb.MetricBatch_builder{
				PodName:       new("test-pod"),
				ContainerName: new("main"),
				Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("mem_bytes"), ResourceName: new("memory"), Gauge: new(float64(1048576)), Timestamp: timestamppb.New(time.Unix(1000000, 0))}.Build()},
			}.Build()},
		},
		{
			name: "memory_utilization",
			def: pb.MetricDefinition_builder{
				Name:     new("mem_util"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "memory", "mode": "utilization"},
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				// Request 100Mi. Usage 50Mi. Util = 50%.
				"main": {MemoryBytes: new(float64(50 * 1024 * 1024)), Timestamp: new(int64(1000000000))},
			}},
			want: []*pb.MetricBatch{pb.MetricBatch_builder{
				PodName:       new("test-pod"),
				ContainerName: new("main"),
				Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("mem_util"), ResourceName: new("memory"), Gauge: new(0.5), Timestamp: timestamppb.New(time.Unix(1000000, 0))}.Build()},
			}.Build()},
		},
		{
			// The utilization rate is computed per container, each against its
			// own request.
			name: "uneven_per_container_utilization",
			def: pb.MetricDefinition_builder{
				Name:     new("cpu_util_per_container"),
				Provider: new("kubelet"),
				Params:   map[string]string{"type": "cpu", "mode": "utilization"},
			}.Build(),
			metrics1: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				"main":    {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000000))},
				"sidecar": {CPUUsageSeconds: new(5.0), Timestamp: new(int64(1000000000))},
			}},
			metrics2: &KubeletPodMetrics{Containers: map[string]*KubeletContainerMetrics{
				// Main: +10s in 10s -> 1 core / 0.1 request -> 1000%.
				// Sidecar: +0.1s in 10s -> 0.01 cores / 0.05 request -> 20%.
				"main":    {CPUUsageSeconds: new(20.0), Timestamp: new(int64(1000010000))},
				"sidecar": {CPUUsageSeconds: new(5.1), Timestamp: new(int64(1000010000))},
			}},
			want: []*pb.MetricBatch{
				pb.MetricBatch_builder{
					PodName:       new("test-pod"),
					ContainerName: new("main"),
					Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_util_per_container"), ResourceName: new("cpu"), Gauge: new(10.0), Timestamp: timestamppb.New(time.Unix(1000010, 0))}.Build()},
				}.Build(),
				pb.MetricBatch_builder{
					PodName:       new("test-pod"),
					ContainerName: new("sidecar"),
					Samples:       []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu_util_per_container"), ResourceName: new("cpu"), Gauge: new(0.2), Timestamp: timestamppb.New(time.Unix(1000010, 0))}.Build()},
				}.Build(),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newKubeletExporter("")

			// T0 (Initialization for Rate)
			if tc.metrics2 != nil {
				e.processKubeletMetric(pod, tc.def, map[string]*KubeletPodMetrics{"default/test-pod": tc.metrics1}, tc.class)
			}

			// T1 (Actual Check)
			finalMetrics := tc.metrics2
			if finalMetrics == nil {
				finalMetrics = tc.metrics1
			}

			got := e.processKubeletMetric(pod, tc.def, map[string]*KubeletPodMetrics{"default/test-pod": finalMetrics}, tc.class)

			if diff := cmp.Diff(tc.want, got, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.0001)); diff != "" {
				t.Errorf("Mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestKubeletNodeLabel checks that kubelet samples are only labeled with the
// node name when the nodeLabel param is set to kubernetes.io/hostname, and
// that unsupported nodeLabel values log a warning without labeling samples.
func TestKubeletNodeLabel(t *testing.T) {
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"}}
	metrics := map[string]*KubeletPodMetrics{"default/test-pod": {Containers: map[string]*KubeletContainerMetrics{
		"main": {MemoryBytes: new(1024.0)},
	}}}

	tests := []struct {
		name     string
		nodeName string
		params   map[string]string
		class    *xasv1.MetricProviderClass
		want     map[string]string
		wantWarn bool
	}{
		{
			name:     "unset",
			nodeName: "node-1",
			params:   map[string]string{"type": "memory"},
		},
		{
			name:     "hostname",
			nodeName: "node-1",
			params:   map[string]string{"type": "memory", "nodeLabel": "kubernetes.io/hostname"},
			want:     map[string]string{"kubernetes.io/hostname": "node-1"},
		},
		{
			name:     "hostname_from_class",
			nodeName: "node-1",
			params:   map[string]string{"type": "memory"},
			class: &xasv1.MetricProviderClass{
				Spec: xasv1.MetricProviderClassSpec{
					Config: map[string]string{"nodeLabel": "kubernetes.io/hostname"},
				},
			},
			want: map[string]string{"kubernetes.io/hostname": "node-1"},
		},
		{
			name:     "no_node_name",
			nodeName: "",
			params:   map[string]string{"type": "memory", "nodeLabel": "kubernetes.io/hostname"},
		},
		{
			name:     "unsupported_label",
			nodeName: "node-1",
			params:   map[string]string{"type": "memory", "nodeLabel": "topology.kubernetes.io/zone"},
			wantWarn: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(prev) })

			def := pb.MetricDefinition_builder{
				Name:     new("mem_bytes"),
				Provider: new("kubelet"),
				Params:   tc.params,
			}.Build()
			batches := newKubeletExporter(tc.nodeName).processKubeletMetric(pod, def, metrics, tc.class)
			if len(batches) != 1 || len(batches[0].GetSamples()) != 1 {
				t.Fatalf("processKubeletMetric() = %v, want 1 batch of 1 sample", batches)
			}
			if diff := cmp.Diff(tc.want, batches[0].GetSamples()[0].GetLabels(), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("sample labels mismatch (-want +got):\n%s", diff)
			}
			if gotWarn := strings.Contains(logs.String(), "level=WARN"); gotWarn != tc.wantWarn {
				t.Errorf("warn logged = %v, want %v; logs:\n%s", gotWarn, tc.wantWarn, logs.String())
			}
		})
	}
}

// TestKubeletCPUUsageDistinctOwners checks that metrics with the same name but
// different owners keep independent previous CPU samples.
func TestKubeletCPUUsageDistinctOwners(t *testing.T) {
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"}}
	defA := pb.MetricDefinition_builder{
		Name:     new("cpu-target"),
		Owner:    new("vpa-main"),
		Provider: new("kubelet"),
		Params:   map[string]string{"type": "cpu"},
	}.Build()
	defB := pb.MetricDefinition_builder{
		Name:     new("cpu-target"),
		Owner:    new("vpa-sidecar"),
		Provider: new("kubelet"),
		Params:   map[string]string{"type": "cpu"},
	}.Build()

	scrape1 := map[string]*KubeletPodMetrics{"default/test-pod": {Containers: map[string]*KubeletContainerMetrics{
		"main": {CPUUsageSeconds: new(10.0), Timestamp: new(int64(1000000000))},
	}}}
	scrape2 := map[string]*KubeletPodMetrics{"default/test-pod": {Containers: map[string]*KubeletContainerMetrics{
		"main": {CPUUsageSeconds: new(11.0), Timestamp: new(int64(1000010000))},
	}}}

	e := newKubeletExporter("")
	e.processKubeletMetric(pod, defA, scrape1, nil)
	e.processKubeletMetric(pod, defB, scrape1, nil)

	gotA := e.processKubeletMetric(pod, defA, scrape2, nil)
	gotB := e.processKubeletMetric(pod, defB, scrape2, nil)

	wantFor := func(owner string) []*pb.MetricBatch {
		return []*pb.MetricBatch{pb.MetricBatch_builder{
			PodName:       new("test-pod"),
			ContainerName: new("main"),
			Samples: []*pb.MetricSample{pb.MetricSample_builder{
				Name:         new("cpu-target"),
				Owner:        new(owner),
				ResourceName: new("cpu"),
				Gauge:        new(0.1),
				Timestamp:    timestamppb.New(time.Unix(1000010, 0)),
			}.Build()},
		}.Build()}
	}

	if diff := cmp.Diff(wantFor("vpa-main"), gotA, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.0001)); diff != "" {
		t.Errorf("vpa-main mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(wantFor("vpa-sidecar"), gotB, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.0001)); diff != "" {
		t.Errorf("vpa-sidecar mismatch (-want +got):\n%s", diff)
	}
}
