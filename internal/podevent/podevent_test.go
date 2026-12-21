package podevent

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

func TestSlotKeyFor(t *testing.T) {
	t.Run("oom_killed_uses_pod_container_and_kind", func(t *testing.T) {
		evt := pb.PodEvent_builder{
			PodName:   new("web-0"),
			OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app")}.Build(),
		}.Build()
		want := SlotKey{PodName: "web-0", ContainerName: "app", Kind: uint32(pb.PodEvent_OomKilled_case)}
		if got := SlotKeyFor(evt); got != want {
			t.Errorf("SlotKeyFor() = %+v, want %+v", got, want)
		}
	})

	t.Run("unset_details_has_empty_container_and_zero_kind", func(t *testing.T) {
		evt := pb.PodEvent_builder{PodName: new("web-0")}.Build()
		want := SlotKey{PodName: "web-0"}
		if got := SlotKeyFor(evt); got != want {
			t.Errorf("SlotKeyFor() = %+v, want %+v", got, want)
		}
	})
}

func TestIsNewer(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	makeEvt := func(id string, ts time.Time, oom *pb.OOMKilledEvent) *pb.PodEvent {
		return pb.PodEvent_builder{
			Id:        new(id),
			Timestamp: timestamppb.New(ts),
			PodName:   new("web-0"),
			OomKilled: oom,
		}.Build()
	}

	base := makeEvt("id-b", t0, pb.OOMKilledEvent_builder{
		ContainerName:             new("app"),
		ContainerMemoryLimitBytes: new(int64(200)),
	}.Build())

	tests := []struct {
		name     string
		incoming *pb.PodEvent
		existing *pb.PodEvent
		want     bool
	}{
		{
			name:     "nil_incoming_and_nil_existing",
			incoming: nil,
			existing: nil,
			want:     false,
		},
		{
			name:     "nil_incoming_with_pre_epoch_existing",
			incoming: nil,
			existing: makeEvt("old", time.Date(1969, 1, 1, 0, 0, 0, 0, time.UTC), nil),
			want:     false,
		},
		{
			name:     "nil_existing",
			incoming: base,
			existing: nil,
			want:     true,
		},
		{
			name: "duplicate_id_ignored",
			incoming: makeEvt("id-b", t0.Add(time.Minute), pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(999)),
			}.Build()),
			existing: base,
			want:     false,
		},
		{
			name: "newer_timestamp_wins",
			incoming: makeEvt("id-a", t0.Add(time.Second), pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(100)),
			}.Build()),
			existing: base,
			want:     true,
		},
		{
			name: "older_timestamp_loses",
			incoming: makeEvt("id-z", t0.Add(-time.Second), pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(500)),
			}.Build()),
			existing: base,
			want:     false,
		},
		{
			name: "same_timestamp_lower_id_loses_even_with_higher_post_resize_memory",
			incoming: makeEvt("id-a", t0, pb.OOMKilledEvent_builder{
				ContainerName:         new("app"),
				PodMemoryLimitBytes:   new(int64(900)),
				PodMemoryRequestBytes: new(int64(800)),
				MemoryUsageBytes:      new(int64(700)),
			}.Build()),
			existing: base,
			want:     false,
		},
		{
			name: "same_timestamp_higher_id_wins_even_with_lower_memory",
			incoming: makeEvt("id-z", t0, pb.OOMKilledEvent_builder{
				ContainerName:    new("app"),
				MemoryUsageBytes: new(int64(150)),
			}.Build()),
			existing: base,
			want:     true,
		},
		{
			name: "same_timestamp_equal_memory_higher_id_wins",
			incoming: makeEvt("id-c", t0, pb.OOMKilledEvent_builder{
				ContainerName:       new("app"),
				PodMemoryLimitBytes: new(int64(200)),
			}.Build()),
			existing: base,
			want:     true,
		},
		{
			name: "same_timestamp_equal_memory_lower_id_loses",
			incoming: makeEvt("id-a", t0, pb.OOMKilledEvent_builder{
				ContainerName:               new("app"),
				ContainerMemoryRequestBytes: new(int64(200)),
			}.Build()),
			existing: base,
			want:     false,
		},
		{
			name:     "non_oom_same_timestamp_breaks_tie_by_id",
			incoming: makeEvt("id-c", t0, nil),
			existing: makeEvt("id-b", t0, nil),
			want:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsNewer(tc.incoming, tc.existing); got != tc.want {
				t.Errorf("IsNewer() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIsExpired(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		evt       *pb.PodEvent
		retention time.Duration
		want      bool
	}{
		{
			name:      "zero_retention_never_expires",
			evt:       pb.PodEvent_builder{Timestamp: timestamppb.New(now.Add(-48 * time.Hour))}.Build(),
			retention: 0,
			want:      false,
		},
		{
			name:      "negative_retention_never_expires",
			evt:       pb.PodEvent_builder{Timestamp: timestamppb.New(now.Add(-48 * time.Hour))}.Build(),
			retention: -time.Minute,
			want:      false,
		},
		{
			name:      "missing_timestamp_never_expires",
			evt:       pb.PodEvent_builder{}.Build(),
			retention: time.Hour,
			want:      false,
		},
		{
			name:      "exact_retention_boundary_not_expired",
			evt:       pb.PodEvent_builder{Timestamp: timestamppb.New(now.Add(-time.Hour))}.Build(),
			retention: time.Hour,
			want:      false,
		},
		{
			name:      "past_retention_boundary_expired",
			evt:       pb.PodEvent_builder{Timestamp: timestamppb.New(now.Add(-time.Hour - time.Nanosecond))}.Build(),
			retention: time.Hour,
			want:      true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsExpired(tc.evt, now, tc.retention); got != tc.want {
				t.Errorf("IsExpired() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCompareAndSort(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	e1 := pb.PodEvent_builder{Id: new("b"), PodName: new("p1"), Timestamp: timestamppb.New(t0)}.Build()
	e2 := pb.PodEvent_builder{Id: new("a"), PodName: new("p1"), Timestamp: timestamppb.New(t0.Add(time.Second))}.Build()
	e3 := pb.PodEvent_builder{Id: new("a"), PodName: new("p1"), Timestamp: timestamppb.New(t0)}.Build()
	// Same (timestamp, id) across distinct slots breaks ties deterministically by SlotKey.
	e4PodB := pb.PodEvent_builder{
		Id:        new("same"),
		PodName:   new("p2"),
		Timestamp: timestamppb.New(t0),
		OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app")}.Build(),
	}.Build()
	e4PodAApp := pb.PodEvent_builder{
		Id:        new("same"),
		PodName:   new("p1"),
		Timestamp: timestamppb.New(t0),
		OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app")}.Build(),
	}.Build()
	e4PodASidecar := pb.PodEvent_builder{
		Id:        new("same"),
		PodName:   new("p1"),
		Timestamp: timestamppb.New(t0),
		OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("sidecar")}.Build(),
	}.Build()
	e4PodANoKind := pb.PodEvent_builder{
		Id:        new("same"),
		PodName:   new("p1"),
		Timestamp: timestamppb.New(t0),
	}.Build()

	if got := Compare(e3, e1); got >= 0 {
		t.Errorf("Compare(e3, e1) = %d, want < 0", got)
	}
	if got := Compare(e2, e1); got <= 0 {
		t.Errorf("Compare(e2, e1) = %d, want > 0", got)
	}
	if got := Compare(e1, e1); got != 0 {
		t.Errorf("Compare(e1, e1) = %d, want 0", got)
	}
	if got := Compare(e4PodANoKind, e4PodAApp); got >= 0 {
		t.Errorf("Compare(no-kind, app) = %d, want < 0", got)
	}
	if got := Compare(e4PodAApp, e4PodASidecar); got >= 0 {
		t.Errorf("Compare(p1/app, p1/sidecar) = %d, want < 0", got)
	}
	if got := Compare(e4PodASidecar, e4PodB); got >= 0 {
		t.Errorf("Compare(p1/sidecar, p2/app) = %d, want < 0", got)
	}

	events := []*pb.PodEvent{e2, e4PodB, e1, e4PodASidecar, e3, e4PodAApp, e4PodANoKind}
	Sort(events)
	want := []*pb.PodEvent{e3, e1, e4PodANoKind, e4PodAApp, e4PodASidecar, e4PodB, e2}
	for i, got := range events {
		if got != want[i] {
			t.Errorf("Sort()[%d] = (%s, %v), want (%s, %v)", i, got.GetId(), SlotKeyFor(got), want[i].GetId(), SlotKeyFor(want[i]))
		}
	}
}
