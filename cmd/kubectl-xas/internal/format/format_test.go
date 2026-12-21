package format

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

func TestBytes(t *testing.T) {
	tests := []struct {
		in   int64
		want string
	}{
		{in: -1, want: "-"},
		{in: 0, want: "-"},
		{in: 512, want: "512B"},
		{in: 64 * 1024, want: "64Ki"},
		{in: 1500, want: "1.5Ki"},
		{in: 256 * 1024 * 1024, want: "256Mi"},
		{in: 250*1024*1024 + 4096, want: "250.0Mi"}, // Page-aligned cgroup working set.
		{in: 195_312_500, want: "186.3Mi"},
		{in: 2 * 1024 * 1024 * 1024, want: "2Gi"},
		{in: 2*1024*1024*1024 + 300*1024*1024, want: "2.3Gi"},
		{in: 1_500_000_000, want: "1.4Gi"},
	}
	for _, tc := range tests {
		if got := Bytes(tc.in); got != tc.want {
			t.Errorf("Bytes(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestAgeAndDuration(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if got := Age(now, time.Time{}); got != "-" {
		t.Errorf("Age(zero) = %q, want -", got)
	}
	if got := Age(now, now.Add(time.Minute)); got != "0s" {
		t.Errorf("Age(future) = %q, want 0s", got)
	}
	if got := Age(now, now.Add(-5*time.Minute)); got != "5m" {
		t.Errorf("Age(-5m) = %q, want 5m", got)
	}
	if got := Duration(0); got != "-" {
		t.Errorf("Duration(0) = %q, want -", got)
	}
	if got := Duration(24 * time.Hour); got != "24h" {
		t.Errorf("Duration(24h) = %q, want 24h", got)
	}
}

func TestValidateOutput(t *testing.T) {
	for _, okFmt := range []string{Table, Wide, JSON, YAML} {
		if err := ValidateOutput(okFmt); err != nil {
			t.Errorf("ValidateOutput(%q) error = %v", okFmt, err)
		}
	}
	if err := ValidateOutput("xml"); err == nil {
		t.Errorf("ValidateOutput(xml) = nil, want error")
	}
}

func TestWriteProtoAndRawJSON(t *testing.T) {
	ev := pb.PodEvent_builder{
		Id:      new("ev-1"),
		PodName: new("web-0"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new("app"),
			ContainerMemoryLimitBytes: new(int64(256 * 1024 * 1024)),
		}.Build(),
	}.Build()

	var jsonBuf bytes.Buffer
	if err := WriteProto(&jsonBuf, JSON, ev); err != nil {
		t.Fatalf("WriteProto(json) error = %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	if decoded["pod_name"] != "web-0" {
		t.Errorf("JSON pod_name = %v, want web-0 (snake_case)", decoded["pod_name"])
	}

	var yamlBuf bytes.Buffer
	if err := WriteProto(&yamlBuf, YAML, ev); err != nil {
		t.Fatalf("WriteProto(yaml) error = %v", err)
	}
	if !strings.Contains(yamlBuf.String(), "pod_name: web-0") || !strings.Contains(yamlBuf.String(), "oom_killed:") {
		t.Errorf("YAML output missing snake_case fields:\n%s", yamlBuf.String())
	}

	var lineBuf bytes.Buffer
	if err := WriteProtoLine(&lineBuf, ev); err != nil {
		t.Fatalf("WriteProtoLine() error = %v", err)
	}
	if lines := strings.Split(strings.TrimSuffix(lineBuf.String(), "\n"), "\n"); len(lines) != 1 {
		t.Errorf("WriteProtoLine() produced %d lines, want 1", len(lines))
	}

	// WriteRawJSON preserves 64-bit integers verbatim without float64 precision loss.
	var bigBuf bytes.Buffer
	if err := WriteRawJSON(&bigBuf, JSON, []byte(`{"id":9007199254740993}`)); err != nil {
		t.Fatalf("WriteRawJSON(int64) error = %v", err)
	}
	if !strings.Contains(bigBuf.String(), "9007199254740993") {
		t.Errorf("WriteRawJSON(int64) lost precision: %s", bigBuf.String())
	}

	// Malformed JSON returns an error for both JSON and YAML outputs.
	var badBuf bytes.Buffer
	if err := WriteRawJSON(&badBuf, JSON, []byte(`{"broken":`)); err == nil {
		t.Errorf("WriteRawJSON(invalid, json) = nil, want error")
	}
	if err := WriteRawJSON(&badBuf, YAML, []byte(`{"broken":`)); err == nil {
		t.Errorf("WriteRawJSON(invalid, yaml) = nil, want error")
	}
}

func TestRecommendationAndStatusSummaries(t *testing.T) {
	rec := pb.Recommendation_builder{
		Replicas: new(int32(3)),
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new("app"),
				Requests:      map[string]string{"memory": "300Mi"},
			}.Build(),
		},
		LabelledContainerResources: []*pb.LabelledContainerResource{
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("web-0")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("app"),
					Requests:      map[string]string{"memory": "300Mi"},
				}.Build(),
			}.Build(),
		},
		PodContainerResources: []*pb.PodContainerResource{
			pb.PodContainerResource_builder{
				PodName: new("web-1"),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("app"),
					Requests:      map[string]string{"memory": "256Mi"},
				}.Build(),
			}.Build(),
		},
	}.Build()

	got := RecommendationSummary(rec)
	for _, want := range []string{"replicas=3", "app:req(memory=300Mi)", "slices=1", "pods=1"} {
		if !strings.Contains(got, want) {
			t.Errorf("RecommendationSummary() = %q, want substring %q", got, want)
		}
	}

	// Scale-to-zero and combined slices+pods in RecommenderStatus must both render.
	zeroStatus := pb.RecommenderStatus_builder{
		Name:     new("cron"),
		Replicas: new(int32(0)),
		LabelledContainerResources: []*pb.LabelledContainerResource{
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("web-0")}.Build(),
			}.Build(),
		},
		PodResources: []*pb.PodContainerResource{
			pb.PodContainerResource_builder{PodName: new("web-1")}.Build(),
		},
	}.Build()
	if got := RecommenderStatusSummary(zeroStatus); got != "replicas=0 slices=1 pods=1" {
		t.Errorf("RecommenderStatusSummary(scale-to-zero + slices + pods) = %q, want replicas=0 slices=1 pods=1", got)
	}
}
