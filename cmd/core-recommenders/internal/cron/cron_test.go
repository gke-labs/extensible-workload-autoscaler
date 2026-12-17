package cron_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/cron"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
)

func TestCronRecommend(t *testing.T) {
	// Mon Jan 2 15:04:05 MST 2006
	// Let's set time to a Monday, 10:00 AM
	// 2024-01-01 was a Monday.
	refTime := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: refTime}

	tests := []struct {
		name string
		def  *pb.RecommenderDefinition
		want *pb.Recommendation
	}{
		{
			name: "active_window",
			def: pb.RecommenderDefinition_builder{
				Name:        new("work_hours"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":    "0 9 * * *",
					"end":      "0 17 * * *",
					"timezone": "UTC",
					"replicas": "5",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Replicas: new(int32(5)),
			}.Build(),
		},
		{
			name: "active_window_with_off_schedule_replicas",
			def: pb.RecommenderDefinition_builder{
				Name:        new("work_hours"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":               "0 9 * * *",
					"end":                 "0 17 * * *",
					"timezone":            "UTC",
					"replicas":            "5",
					"offScheduleReplicas": "1",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Replicas: new(int32(5)),
			}.Build(),
		},
		{
			name: "inactive_window_default_off_schedule_replicas",
			def: pb.RecommenderDefinition_builder{
				Name:        new("night_shift"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":    "0 23 * * *",
					"end":      "0 7 * * *",
					"timezone": "UTC",
					"replicas": "10",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Replicas: new(int32(0)),
			}.Build(),
		},
		{
			name: "inactive_window_off_schedule_replicas_zero",
			def: pb.RecommenderDefinition_builder{
				Name:        new("night_shift"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":               "0 23 * * *",
					"end":                 "0 7 * * *",
					"timezone":            "UTC",
					"replicas":            "10",
					"offScheduleReplicas": "0",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Replicas: new(int32(0)),
			}.Build(),
		},
		{
			name: "inactive_window_off_schedule_replicas_nonzero",
			def: pb.RecommenderDefinition_builder{
				Name:        new("night_shift"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":               "0 23 * * *",
					"end":                 "0 7 * * *",
					"timezone":            "UTC",
					"replicas":            "10",
					"offScheduleReplicas": "3",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Replicas: new(int32(3)),
			}.Build(),
		},
		{
			name: "invalid_off_schedule_replicas_format",
			def: pb.RecommenderDefinition_builder{
				Name:        new("bad_off_schedule"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":               "0 9 * * *",
					"end":                 "0 17 * * *",
					"timezone":            "UTC",
					"replicas":            "5",
					"offScheduleReplicas": "abc",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Message: new("invalid offScheduleReplicas format"),
			}.Build(),
		},
		{
			name: "negative_off_schedule_replicas",
			def: pb.RecommenderDefinition_builder{
				Name:        new("neg_off_schedule"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":               "0 9 * * *",
					"end":                 "0 17 * * *",
					"timezone":            "UTC",
					"replicas":            "5",
					"offScheduleReplicas": "-1",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Message: new("offScheduleReplicas must be >= 0"),
			}.Build(),
		},
		{
			name: "negative_replicas",
			def: pb.RecommenderDefinition_builder{
				Name:        new("neg_replicas"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":    "0 9 * * *",
					"end":      "0 17 * * *",
					"timezone": "UTC",
					"replicas": "-1",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Message: new("replicas must be >= 0"),
			}.Build(),
		},
		{
			name: "missing_replicas_param",
			def: pb.RecommenderDefinition_builder{
				Name:        new("missing_replicas"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":    "0 9 * * *",
					"end":      "0 17 * * *",
					"timezone": "UTC",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Message: new("missing replicas param"),
			}.Build(),
		},
		{
			name: "invalid_cron",
			def: pb.RecommenderDefinition_builder{
				Name:        new("bad"),
				Recommender: new("Cron"),
				Params: map[string]string{
					"start":    "invalid",
					"end":      "* * * * *",
					"replicas": "5",
				},
			}.Build(),
			want: pb.Recommendation_builder{
				Message: new("expected exactly 5 fields, found 1: [invalid]"),
			}.Build(),
		},
	}

	rec := &cron.Recommender{Clock: clk}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := rec.Recommend(tc.def, nil, nil, 0, nil, nil); got != nil {
				t.Errorf("Recommend() = %v, want nil", got)
			}
			got := rec.PeriodicRecommend(tc.def)
			// Message varies slightly by library version, check prefix or simple diff
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("PeriodicRecommend() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
