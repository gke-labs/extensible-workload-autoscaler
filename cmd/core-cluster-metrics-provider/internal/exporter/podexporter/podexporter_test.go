package podexporter

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter/exportertest"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

func TestNewValidation(t *testing.T) {
	client := exportertest.NewFakeIngestClient(nil)
	validPolicy := policy.ID{Cluster: "default", Namespace: "prod", Name: "web"}

	tests := []struct {
		name    string
		client  *exportertest.FakeIngestClient
		opts    *Options
		wantErr bool
	}{
		{name: "nil_client", client: nil, opts: &Options{Policy: validPolicy, MetricName: "q"}, wantErr: true},
		{name: "nil_options", client: client, opts: nil, wantErr: true},
		{name: "missing_cluster", client: client, opts: &Options{Policy: policy.ID{Namespace: "prod", Name: "web"}, MetricName: "q"}, wantErr: true},
		{name: "missing_namespace", client: client, opts: &Options{Policy: policy.ID{Cluster: "default", Name: "web"}, MetricName: "q"}, wantErr: true},
		{name: "missing_policy_name", client: client, opts: &Options{Policy: policy.ID{Cluster: "default", Namespace: "prod"}, MetricName: "q"}, wantErr: true},
		{name: "missing_metric_name", client: client, opts: &Options{Policy: validPolicy}, wantErr: true},
		{name: "valid_with_nil_clock_fallback", client: client, opts: &Options{Policy: validPolicy, MetricName: "q"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			if tc.client == nil {
				_, err = New(nil, tc.opts)
			} else {
				_, err = NewWithClock(tc.client, tc.opts, nil)
			}
			if (err != nil) != tc.wantErr {
				t.Errorf("NewWithClock() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestExport(t *testing.T) {
	ingestTime := time.Date(2026, 2, 1, 10, 0, 5, 0, time.UTC)
	sampleTime := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	fakeClock := &clock.FakeClock{CurrentTime: ingestTime}

	opts := &Options{
		Type:       ExporterType,
		Policy:     policy.ID{Cluster: "default", Namespace: "prod", Name: "web"},
		MetricName: "http_rps",
	}

	t.Run("sends_one_batch_per_pod", func(t *testing.T) {
		client := exportertest.NewFakeIngestClient(nil)
		exp, err := NewWithClock(client, opts, fakeClock)
		if err != nil {
			t.Fatalf("NewWithClock() unexpected error: %v", err)
		}

		err = exp.Export(t.Context(), model.MetricPoints{
			{Timestamp: sampleTime, Value: 12.5, PodName: "web-1"},
			{Timestamp: sampleTime, Value: 18.0, PodName: "web-2"},
		})
		if err != nil {
			t.Fatalf("Export() unexpected error: %v", err)
		}

		reqs := client.Requests()
		if len(reqs) != 1 {
			t.Fatalf("len(Requests) = %d, want 1", len(reqs))
		}
		want := pb.IngestMetricsRequest_builder{
			ClusterName: new("default"),
			Timestamp:   timestamppb.New(ingestTime),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("prod"),
					Name:      new("web"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName: new("web-1"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{
									Name:      new("http_rps"),
									Gauge:     new(12.5),
									Timestamp: timestamppb.New(sampleTime),
								}.Build(),
							},
						}.Build(),
						pb.MetricBatch_builder{
							PodName: new("web-2"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{
									Name:      new("http_rps"),
									Gauge:     new(18.0),
									Timestamp: timestamppb.New(sampleTime),
								}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()
		if diff := cmp.Diff(want, reqs[0], protocmp.Transform()); diff != "" {
			t.Errorf("IngestMetricsRequest mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("preserves_owner_when_set", func(t *testing.T) {
		client := exportertest.NewFakeIngestClient(nil)
		ownedOpts := *opts
		ownedOpts.Owner = "linear"
		exp, err := NewWithClock(client, &ownedOpts, fakeClock)
		if err != nil {
			t.Fatalf("NewWithClock() unexpected error: %v", err)
		}
		if err := exp.Export(t.Context(), model.MetricPoints{{Timestamp: sampleTime, Value: 5, PodName: "web-1"}}); err != nil {
			t.Fatalf("Export() unexpected error: %v", err)
		}
		gotOwner := client.Requests()[0].GetPolicyMetrics()[0].GetBatches()[0].GetSamples()[0].GetOwner()
		if gotOwner != "linear" {
			t.Errorf("Owner = %q, want %q", gotOwner, "linear")
		}
	})

	t.Run("omits_timestamp_when_zero_and_skips_nil_points", func(t *testing.T) {
		client := exportertest.NewFakeIngestClient(nil)
		exp, err := NewWithClock(client, opts, fakeClock)
		if err != nil {
			t.Fatalf("NewWithClock() unexpected error: %v", err)
		}
		if err := exp.Export(t.Context(), model.MetricPoints{nil, {Value: 3, PodName: "web-1"}}); err != nil {
			t.Fatalf("Export() unexpected error: %v", err)
		}
		batches := client.Requests()[0].GetPolicyMetrics()[0].GetBatches()
		if len(batches) != 1 {
			t.Fatalf("len(Batches) = %d, want 1", len(batches))
		}
		if batches[0].GetSamples()[0].HasTimestamp() {
			t.Errorf("Sample.HasTimestamp() = true, want false for zero timestamp")
		}
	})

	t.Run("skips_only_nil_points", func(t *testing.T) {
		client := exportertest.NewFakeIngestClient(nil)
		exp, err := NewWithClock(client, opts, fakeClock)
		if err != nil {
			t.Fatalf("NewWithClock() unexpected error: %v", err)
		}
		if err := exp.Export(t.Context(), model.MetricPoints{nil}); err != nil {
			t.Fatalf("Export() unexpected error: %v", err)
		}
		if len(client.Requests()) != 0 {
			t.Errorf("len(Requests) = %d, want 0", len(client.Requests()))
		}
	})

	t.Run("skips_empty_points", func(t *testing.T) {
		client := exportertest.NewFakeIngestClient(nil)
		exp, err := NewWithClock(client, opts, fakeClock)
		if err != nil {
			t.Fatalf("NewWithClock() unexpected error: %v", err)
		}
		if err := exp.Export(t.Context(), nil); err != nil {
			t.Fatalf("Export() unexpected error: %v", err)
		}
		if len(client.Requests()) != 0 {
			t.Errorf("len(Requests) = %d, want 0", len(client.Requests()))
		}
	})

	t.Run("rejects_point_without_pod_name_without_partial_send", func(t *testing.T) {
		client := exportertest.NewFakeIngestClient(nil)
		exp, err := NewWithClock(client, opts, fakeClock)
		if err != nil {
			t.Fatalf("NewWithClock() unexpected error: %v", err)
		}
		err = exp.Export(t.Context(), model.MetricPoints{
			{Timestamp: sampleTime, Value: 1, PodName: "web-1"},
			{Timestamp: sampleTime, Value: 2, PodName: ""},
		})
		if err == nil {
			t.Fatal("Export() expected error for non-pod point, got nil")
		}
		if len(client.Requests()) != 0 {
			t.Errorf("len(Requests) = %d, want 0", len(client.Requests()))
		}
	})

	t.Run("propagates_ingest_error", func(t *testing.T) {
		client := exportertest.NewFakeIngestClient(errors.New("rpc unavailable"))
		exp, err := NewWithClock(client, opts, fakeClock)
		if err != nil {
			t.Fatalf("NewWithClock() unexpected error: %v", err)
		}
		err = exp.Export(t.Context(), model.MetricPoints{
			{Timestamp: sampleTime, Value: 1, PodName: "web-1"},
		})
		if err == nil {
			t.Fatal("Export() expected error, got nil")
		}
	})
}
