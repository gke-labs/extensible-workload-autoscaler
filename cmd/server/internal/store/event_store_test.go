package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podevent"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

func oomEvent(id, pod, node, container string, ts time.Time, limitBytes int64) *pb.PodEvent {
	return pb.PodEvent_builder{
		Id:        new(id),
		Timestamp: timestamppb.New(ts),
		PodName:   new(pod),
		PodUid:    new("uid-" + pod),
		NodeName:  new(node),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new(container),
			ContainerMemoryLimitBytes: new(limitBytes),
			ExitCode:                  new(int32(137)),
		}.Build(),
	}.Build()
}

func TestValidatePodEvent(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name    string
		evt     *pb.PodEvent
		wantErr bool
	}{
		{
			name: "valid_oom_killed",
			evt:  oomEvent("id-1", "web-0", "node-a", "app", now, 256<<20),
		},
		{
			name:    "nil_event",
			evt:     nil,
			wantErr: true,
		},
		{
			name: "missing_id",
			evt: pb.PodEvent_builder{
				Timestamp: timestamppb.New(now),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app")}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "missing_timestamp",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app")}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "zero_timestamp",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(time.Time{}),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app")}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "missing_pod_name",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(now),
				OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app")}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "missing_details",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(now),
				PodName:   new("web-0"),
			}.Build(),
			wantErr: true,
		},
		{
			name: "oom_missing_container_name",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(now),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{ContainerMemoryLimitBytes: new(int64(128))}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "oom_negative_memory_limit",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(now),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{
					ContainerName:             new("app"),
					ContainerMemoryLimitBytes: new(int64(-1)),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "oom_negative_pod_memory_limit",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(now),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{
					ContainerName:       new("app"),
					PodMemoryLimitBytes: new(int64(-1)),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "oom_negative_memory_usage",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(now),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{
					ContainerName:    new("app"),
					MemoryUsageBytes: new(int64(-1)),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "oom_negative_container_memory_request",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(now),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{
					ContainerName:               new("app"),
					ContainerMemoryRequestBytes: new(int64(-1)),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "oom_negative_pod_memory_request",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: timestamppb.New(now),
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{
					ContainerName:         new("app"),
					PodMemoryRequestBytes: new(int64(-1)),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "invalid_protobuf_timestamp_nanos",
			evt: pb.PodEvent_builder{
				Id:        new("id-1"),
				Timestamp: &timestamppb.Timestamp{Seconds: now.Unix(), Nanos: 1_000_000_000},
				PodName:   new("web-0"),
				OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app")}.Build(),
			}.Build(),
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidatePodEvent(tc.evt)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("ValidatePodEvent() error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

func TestEventStoreCoalesceSnapshotAndGC(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ret := time.Hour
	es := NewEventStore()

	// Out-of-window events are rejected.
	if es.Add(oomEvent("too-old", "p1", "n1", "app", base.Add(-2*time.Hour), 100), base, ret) {
		t.Errorf("Add(expired) = true, want false")
	}
	if es.Add(oomEvent("too-future", "p1", "n1", "app", base.Add(maxEventLead+time.Second), 100), base, ret) {
		t.Errorf("Add(future) = true, want false")
	}

	// Distinct pods and distinct containers on the same pod occupy separate slots.
	e1 := oomEvent("a", "p1", "n1", "app", base.Add(-10*time.Minute), 100)
	e1Dup := oomEvent("a", "p1", "n1", "app", base.Add(-10*time.Minute), 999)
	eSidecar := oomEvent("b", "p1", "n1", "sidecar", base.Add(-5*time.Minute), 200)
	eOtherPod := oomEvent("c", "p2", "n1", "app", base.Add(-5*time.Minute), 300)

	if !es.Add(eSidecar, base, ret) || !es.Add(e1, base, ret) || !es.Add(eOtherPod, base, ret) {
		t.Fatalf("Add() returned false for valid distinct slots")
	}
	// Duplicate ID never overwrites original limit.
	if es.Add(e1Dup, base, ret) {
		t.Errorf("Add(duplicate id) = true, want false")
	}

	// Delayed older event for the same (p1, app) slot is ignored.
	e1Older := oomEvent("a-old", "p1", "n1", "app", base.Add(-15*time.Minute), 500)
	if es.Add(e1Older, base, ret) {
		t.Errorf("Add(older for same slot) = true, want false")
	}

	// Same-second tie-break uses higher ID deterministically (never mutable OOM memory).
	e1SameSecLowerIDHigherMem := pb.PodEvent_builder{
		Id:        new("0-lower-id"),
		Timestamp: timestamppb.New(base.Add(-10 * time.Minute)),
		PodName:   new("p1"),
		NodeName:  new("n1"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:               new("app"),
			PodMemoryLimitBytes:         new(int64(900)),
			ContainerMemoryRequestBytes: new(int64(900)),
		}.Build(),
	}.Build()
	if es.Add(e1SameSecLowerIDHigherMem, base, ret) {
		t.Errorf("Add(same second lower ID with higher post-resize memory) = true, want false")
	}
	e1SameSecHigherIDLowerMem := oomEvent("z-higher-id", "p1", "n1", "app", base.Add(-10*time.Minute), 50)
	if !es.Add(e1SameSecHigherIDLowerMem, base, ret) {
		t.Errorf("Add(same second higher ID) = false, want true")
	}
	e1SameSecStillLowerID := pb.PodEvent_builder{
		Id:        new("b-lower-id"),
		Timestamp: timestamppb.New(base.Add(-10 * time.Minute)),
		PodName:   new("p1"),
		NodeName:  new("n1"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:    new("app"),
			MemoryUsageBytes: new(int64(500)),
		}.Build(),
	}.Build()
	if es.Add(e1SameSecStillLowerID, base, ret) {
		t.Errorf("Add(same second lower ID than z-higher-id) = true, want false")
	}

	// Newer event replaces existing event in the same (p1, app) slot.
	e1Newer := oomEvent("a-newer", "p1", "n1", "app", base.Add(-2*time.Minute), 256)
	if !es.Add(e1Newer, base, ret) {
		t.Errorf("Add(newer for same slot) = false, want true")
	}

	// Mutating caller's proto must not affect stored event.
	e1Newer.SetPodName("mutated")

	snap := es.Snapshot(base, ret)
	want := []*pb.PodEvent{
		eSidecar,
		eOtherPod,
		oomEvent("a-newer", "p1", "n1", "app", base.Add(-2*time.Minute), 256),
	}
	if diff := cmp.Diff(want, snap, protocmp.Transform()); diff != "" {
		t.Errorf("Snapshot() mismatch (-want +got):\n%s", diff)
	}

	// MarshalJSON produces valid JSON array with snake_case proto names for /storez.
	b, err := json.Marshal(es)
	if err != nil {
		t.Fatalf("json.Marshal(EventStore) error = %v", err)
	}
	var decoded []map[string]any
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(EventStore) error = %v", err)
	}
	if len(decoded) != 3 {
		t.Fatalf("Marshaled event count = %d, want 3", len(decoded))
	}
	if got := decoded[0]["pod_name"]; got != "p1" {
		t.Errorf("Marshaled event[0][pod_name] = %v, want p1 (snake_case proto names)", got)
	}
	oomObj, ok := decoded[0]["oom_killed"].(map[string]any)
	if !ok || oomObj["container_name"] != "sidecar" {
		t.Errorf("Marshaled event[0][oom_killed] = %v, want map with container_name=sidecar", decoded[0]["oom_killed"])
	}

	// Verify MemoryStore.DumpJSON (/storez) includes PolicyState.Events with snake_case fields.
	clk := &clock.FakeClock{CurrentTime: base}
	ms := NewMemoryStoreWithClock(clk)
	polID := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("app")}.Build()
	if _, err := ms.CreatePolicy("c1", pb.Policy_builder{Id: polID}.Build()); err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}
	if _, err := ms.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("app"),
				Events:    []*pb.PodEvent{oomEvent("dump-ev", "p1", "n1", "app", base.Add(-time.Minute), 256)},
			}.Build(),
		},
	}.Build()); err != nil {
		t.Fatalf("AddEvents() error = %v", err)
	}
	dumpBytes, err := ms.DumpJSON()
	if err != nil {
		t.Fatalf("DumpJSON() error = %v", err)
	}
	var dumped map[string]struct {
		Events []map[string]any `json:"Events"`
	}
	if err := json.Unmarshal(dumpBytes, &dumped); err != nil {
		t.Fatalf("json.Unmarshal(DumpJSON) error = %v", err)
	}
	polKey := policy.IDFromProto(polID).String()
	dumpedEvents := dumped[polKey].Events
	if len(dumpedEvents) != 1 || dumpedEvents[0]["pod_name"] != "p1" {
		t.Errorf("DumpJSON()[%q].Events = %+v, want 1 event with pod_name=p1", polKey, dumpedEvents)
	}
	if dumpedOOM, ok := dumpedEvents[0]["oom_killed"].(map[string]any); !ok || dumpedOOM["container_name"] != "app" {
		t.Errorf("DumpJSON()[%q].Events[0][oom_killed] = %v, want container_name=app", polKey, dumpedEvents[0]["oom_killed"])
	}

	// Advance past eSidecar and eOtherPod retention: GC removes those 2, leaving a-newer.
	later := base.Add(56 * time.Minute)
	if !es.GC(later, ret) {
		t.Errorf("GC() = false, want true")
	}
	if got := es.Snapshot(later, ret); len(got) != 1 || got[0].GetId() != "a-newer" {
		t.Errorf("Snapshot() after GC = %v, want [a-newer]", got)
	}
	if es.GC(later, ret) {
		t.Errorf("Second GC() = true, want false")
	}
}

func TestEventStoreOverflowEvictsOldest(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ret := 24 * time.Hour
	es := NewEventStore()

	for i := range maxEventsPerPolicy {
		ts := base.Add(-time.Duration(maxEventsPerPolicy-i) * time.Second)
		if !es.Add(oomEvent(fmt.Sprintf("ev-%05d", i), fmt.Sprintf("p-%05d", i), "n", "app", ts, 100), base, ret) {
			t.Fatalf("Add(%d) = false, want true", i)
		}
	}

	// Adding an even older slot when full is immediately evicted and returns false.
	older := oomEvent("ev-older", "p-older", "n", "app", base.Add(-2*time.Hour), 100)
	if es.Add(older, base, ret) {
		t.Errorf("Add(older when full) = true, want false")
	}

	// Updating an existing slot when full replaces in place without evicting any other slot.
	updatedExisting := oomEvent("ev-updated", "p-00001", "n", "app", base.Add(-time.Second), 200)
	if !es.Add(updatedExisting, base, ret) {
		t.Errorf("Add(update existing slot when full) = false, want true")
	}
	if got := es.Len(); got != maxEventsPerPolicy {
		t.Errorf("Len() after slot update = %d, want %d", got, maxEventsPerPolicy)
	}
	if _, exists := es.bySlot[podevent.SlotKey{PodName: "p-00000", ContainerName: "app", Kind: uint32(pb.PodEvent_OomKilled_case)}]; !exists {
		t.Errorf("Updating existing slot unexpectedly evicted oldest slot p-00000")
	}

	// Adding a newer distinct slot evicts p-00000 and keeps size at maxEventsPerPolicy.
	newest := oomEvent("ev-newest", "p-newest", "n", "app", base, 200)
	if !es.Add(newest, base, ret) {
		t.Errorf("Add(newest when full) = false, want true")
	}
	if got := es.Len(); got != maxEventsPerPolicy {
		t.Errorf("Len() = %d, want %d", got, maxEventsPerPolicy)
	}
	if _, exists := es.bySlot[podevent.SlotKey{PodName: "p-00000", ContainerName: "app", Kind: uint32(pb.PodEvent_OomKilled_case)}]; exists {
		t.Errorf("Oldest slot p-00000 was not evicted")
	}
	if _, exists := es.bySlot[podevent.SlotKey{PodName: "p-newest", ContainerName: "app", Kind: uint32(pb.PodEvent_OomKilled_case)}]; !exists {
		t.Errorf("Newest slot p-newest was not retained")
	}
}

func TestMemoryStoreEventsWatchAndPersistence(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4))

	polID := policy.ID{Cluster: "c1", Namespace: "ns", Name: "app"}
	pol := pb.Policy_builder{
		Id: polID.Proto(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("ppv"), Type: new("PerPodVertical")}.Build(),
		},
	}.Build()
	if _, err := s.CreatePolicy("c1", pol); err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}

	cmCh, cmUnwatch := s.WatchControlMetrics("c1")
	defer cmUnwatch()

	initial, live, evUnwatch := s.WatchEvents("c1")
	defer evUnwatch()
	if len(initial) != 1 || !initial[0].Synced || initial[0].Retention != DefaultEventRetention {
		t.Fatalf("WatchEvents(initial empty) = %+v, want single Synced message", initial)
	}

	ev := oomEvent("uid-1/app/oom/1", "app-0", "node-a", "app", clk.Now(), 256<<20)
	req := pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("app"),
				Events:    []*pb.PodEvent{ev},
			}.Build(),
		},
	}.Build()

	accepted, err := s.AddEvents(req)
	if err != nil {
		t.Fatalf("AddEvents() error = %v", err)
	}
	if accepted != 1 {
		t.Errorf("AddEvents() accepted = %d, want 1", accepted)
	}

	// ControlMetrics watchers must NOT fire on event ingestion (decoupled).
	select {
	case extra := <-cmCh:
		t.Errorf("Unexpected WatchControlMetrics event on AddEvents: %+v", extra)
	default:
	}

	// WatchEvents receives the incremental Added delta immediately.
	select {
	case got := <-live:
		if diff := cmp.Diff([]*pb.PodEvent{ev}, got.Added, protocmp.Transform()); diff != "" {
			t.Errorf("WatchEvents live Added mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(polID.Proto(), got.AddedID, protocmp.Transform()); diff != "" {
			t.Errorf("WatchEvents live AddedID mismatch (-want +got):\n%s", diff)
		}
	default:
		t.Fatalf("Expected immediate WatchEvents delta on AddEvents")
	}

	// ListEvents returns the active event and retention.
	listed, ret, ok := s.ListEvents(polID.Proto())
	if !ok || ret != DefaultEventRetention {
		t.Fatalf("ListEvents() ok=%v retention=%v, want ok=true retention=%v", ok, ret, DefaultEventRetention)
	}
	if diff := cmp.Diff([]*pb.PodEvent{ev}, listed, protocmp.Transform()); diff != "" {
		t.Errorf("ListEvents() mismatch (-want +got):\n%s", diff)
	}

	// Duplicate ingestion returns accepted=0 and publishes no WatchEvents delta.
	accepted, err = s.AddEvents(req)
	if err != nil {
		t.Fatalf("AddEvents(dup) error = %v", err)
	}
	if accepted != 0 {
		t.Errorf("AddEvents(dup) accepted = %d, want 0", accepted)
	}
	select {
	case extra := <-live:
		t.Errorf("Unexpected WatchEvents delta on duplicate ingestion: %+v", extra)
	default:
	}

	// Newer OOM for the same (app-0, app) slot supersedes the previous one in place.
	clk.Advance(time.Minute)
	ev2 := oomEvent("uid-1/app/oom/2", "app-0", "node-a", "app", clk.Now(), 384<<20)
	accepted, err = s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("app"),
				Events:    []*pb.PodEvent{ev2},
			}.Build(),
		},
	}.Build())
	if err != nil || accepted != 1 {
		t.Fatalf("AddEvents(ev2) = (%d, %v), want (1, nil)", accepted, err)
	}
	select {
	case got := <-live:
		if diff := cmp.Diff([]*pb.PodEvent{ev2}, got.Added, protocmp.Transform()); diff != "" {
			t.Errorf("WatchEvents live superseded delta mismatch (-want +got):\n%s", diff)
		}
	default:
		t.Fatalf("Expected WatchEvents delta for ev2")
	}

	// New subscriber receives only the coalesced latest event in initial sync + Synced.
	init2, _, unwatch2 := s.WatchEvents("c1")
	defer unwatch2()
	if len(init2) != 2 || len(init2[0].Added) != 1 || init2[0].Added[0].GetId() != ev2.GetId() || !init2[1].Synced {
		t.Fatalf("WatchEvents(initial non-empty) = %+v, want [Added(ev2), Synced]", init2)
	}

	// Snapshot -> Restore into a fresh store -> CreatePolicy attaches hydrated
	// events, making them available via ListEvents and WatchEvents (live + initial).
	vshard := VShard(polID, 4)
	if !s.ShouldCheckpoint(vshard) {
		t.Errorf("ShouldCheckpoint() = false after AddEvents, want true")
	}
	snap := s.SnapshotShard(vshard)
	if len(snap.Policies) != 1 || len(snap.Policies[0].Events) != 1 {
		t.Fatalf("SnapshotShard() policies = %+v, want 1 policy with 1 event", snap.Policies)
	}

	s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
	stats := s2.RestoreShard(vshard, snap.Policies)
	if stats.Policies != 1 || stats.Events != 1 {
		t.Fatalf("RestoreShard() stats = %+v, want {Policies:1 Events:1}", stats)
	}

	_, live2, unwatchLive2 := s2.WatchEvents("c1")
	defer unwatchLive2()

	if _, err := s2.CreatePolicy("c1", pol); err != nil {
		t.Fatalf("CreatePolicy(s2) error = %v", err)
	}

	listed2, _, ok := s2.ListEvents(polID.Proto())
	if !ok {
		t.Fatalf("ListEvents(s2) ok = false, want true")
	}
	if diff := cmp.Diff([]*pb.PodEvent{ev2}, listed2, protocmp.Transform()); diff != "" {
		t.Errorf("ListEvents(s2) mismatch (-want +got):\n%s", diff)
	}
	select {
	case got := <-live2:
		if diff := cmp.Diff([]*pb.PodEvent{ev2}, got.Added, protocmp.Transform()); diff != "" {
			t.Errorf("WatchEvents live delta after hydration mismatch (-want +got):\n%s", diff)
		}
	default:
		t.Errorf("Expected WatchEvents delta when hydrated events attach on CreatePolicy")
	}

	// DeletePolicy marks shard dirty and publishes PolicyDeleted on WatchEvents.
	s2.MarkCheckpointed(vshard, s2.SnapshotShard(vshard).DirtyVersion)
	if err := s2.DeletePolicy(polID.Proto()); err != nil {
		t.Fatalf("DeletePolicy() error = %v", err)
	}
	if !s2.ShouldCheckpoint(vshard) {
		t.Errorf("ShouldCheckpoint() = false after deleting policy with active events, want true")
	}
	if got := s2.SnapshotShard(vshard).Policies; len(got) != 0 {
		t.Errorf("SnapshotShard() after DeletePolicy = %+v, want empty", got)
	}
	select {
	case del := <-live2:
		if diff := cmp.Diff(polID.Proto(), del.PolicyDeleted, protocmp.Transform()); diff != "" {
			t.Errorf("WatchEvents PolicyDeleted mismatch (-want +got):\n%s", diff)
		}
	default:
		t.Errorf("Expected WatchEvents PolicyDeleted on DeletePolicy")
	}

	// Deleting an already-deleted policy must not publish a redundant PolicyDeleted message.
	if err := s2.DeletePolicy(polID.Proto()); err != nil {
		t.Fatalf("DeletePolicy(second) error = %v", err)
	}
	select {
	case extra := <-live2:
		t.Errorf("Unexpected WatchEvents message on deleting non-existent policy: %+v", extra)
	default:
	}
}

func TestWatchEventsChunksLargeSnapshots(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4))

	polID := policy.ID{Cluster: "c1", Namespace: "ns", Name: "big-ds"}
	if _, err := s.CreatePolicy("c1", pb.Policy_builder{Id: polID.Proto()}.Build()); err != nil {
		t.Fatal(err)
	}

	const total = watchEventChunkSize + 123
	events := make([]*pb.PodEvent, total)
	for i := range total {
		events[i] = oomEvent(fmt.Sprintf("ev-%04d", i), fmt.Sprintf("pod-%04d", i), fmt.Sprintf("node-%04d", i), "app", clk.Now().Add(-time.Duration(total-i)*time.Second), 256<<20)
	}
	accepted, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("big-ds"),
				Events:    events,
			}.Build(),
		},
	}.Build())
	if err != nil || accepted != total {
		t.Fatalf("AddEvents() = (%d, %v), want (%d, nil)", accepted, err, total)
	}

	initial, _, unwatch := s.WatchEvents("c1")
	defer unwatch()
	// Expect 2 data chunks (500 + 123) + 1 Synced message.
	if len(initial) != 3 {
		t.Fatalf("len(initial) = %d, want 3", len(initial))
	}
	if len(initial[0].Added) != watchEventChunkSize || len(initial[1].Added) != 123 || !initial[2].Synced {
		t.Errorf("Initial chunks = [%d, %d, synced=%v], want [%d, 123, synced=true]",
			len(initial[0].Added), len(initial[1].Added), initial[2].Synced, watchEventChunkSize)
	}
}

func TestEventWatchersSlowSubscriberEviction(t *testing.T) {
	w := NewEventWatchers()
	ch, unwatch := w.Subscribe()

	msg := PodEventWatchMsg{Retention: DefaultEventRetention, Synced: true}
	for range eventWatcherChanCapacity {
		w.Publish(msg)
	}
	// One more publish overflows the slow subscriber and closes its channel.
	w.Publish(msg)

	for range eventWatcherChanCapacity {
		if _, ok := <-ch; !ok {
			t.Fatalf("Channel closed before draining buffered messages")
		}
	}
	if _, ok := <-ch; ok {
		t.Errorf("Slow subscriber channel remained open after buffer overflow, want closed")
	}
	// Calling unwatch after forced eviction must be a safe no-op.
	unwatch()
}

func TestLiveEventExpiryGCAndDeletePolicyAfterExpiry(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4))

	polID := policy.ID{Cluster: "c1", Namespace: "ns", Name: "idle-pol"}
	pol := pb.Policy_builder{Id: polID.Proto()}.Build()
	if _, err := s.CreatePolicy("c1", pol); err != nil {
		t.Fatal(err)
	}

	ev := oomEvent("ev-1", "p0", "n0", "app", t0, 256<<20)
	if _, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{Namespace: new("ns"), Name: new("idle-pol"), Events: []*pb.PodEvent{ev}}.Build(),
		},
	}.Build()); err != nil {
		t.Fatal(err)
	}

	vshard := VShard(polID, 4)
	s.MarkCheckpointed(vshard, s.SnapshotShard(vshard).DirtyVersion)
	if s.ShouldCheckpoint(vshard) {
		t.Fatalf("ShouldCheckpoint() = true immediately after MarkCheckpointed, want false")
	}

	// Advance past retention without any scrapes or new events.
	clk.Advance(DefaultEventRetention + time.Minute)
	if !s.ShouldCheckpoint(vshard) {
		t.Errorf("ShouldCheckpoint() = false after live event expired, want true")
	}

	// SnapshotShard maintenance prunes expired live events and bumps dirtyVersion.
	snap := s.SnapshotShard(vshard)
	if len(snap.Policies) != 0 {
		t.Errorf("SnapshotShard() policies after expiry = %+v, want empty", snap.Policies)
	}
	s.MarkCheckpointed(vshard, snap.DirtyVersion)

	// Repeat with DeletePolicy before GC runs: deleting a policy whose events
	// expired (not yet GC'd) must still mark the shard dirty.
	ev2 := oomEvent("ev-2", "p0", "n0", "app", clk.Now(), 256<<20)
	if _, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{Namespace: new("ns"), Name: new("idle-pol"), Events: []*pb.PodEvent{ev2}}.Build(),
		},
	}.Build()); err != nil {
		t.Fatal(err)
	}
	s.MarkCheckpointed(vshard, s.SnapshotShard(vshard).DirtyVersion)

	clk.Advance(DefaultEventRetention + time.Minute)
	if err := s.DeletePolicy(polID.Proto()); err != nil {
		t.Fatalf("DeletePolicy() error = %v", err)
	}
	if !s.ShouldCheckpoint(vshard) {
		t.Errorf("ShouldCheckpoint() = false after deleting policy with expired un-GC'd events, want true")
	}

	// CalculateAll also GCs expired live events for in-memory deployments.
	if _, err := s.CreatePolicy("c1", pol); err != nil {
		t.Fatal(err)
	}
	ev3 := oomEvent("ev-3", "p0", "n0", "app", clk.Now(), 256<<20)
	if _, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{Namespace: new("ns"), Name: new("idle-pol"), Events: []*pb.PodEvent{ev3}}.Build(),
		},
	}.Build()); err != nil {
		t.Fatal(err)
	}
	clk.Advance(DefaultEventRetention + time.Minute)
	s.CalculateAll()

	sh := s.shardFor(polID)
	sh.mu.RLock()
	remaining := sh.state[polID].Events.Len()
	sh.mu.RUnlock()
	if remaining != 0 {
		t.Errorf("Events.Len() after CalculateAll expiry GC = %d, want 0", remaining)
	}
}

func TestAddEventsMultiPolicyPartialFailureAndBatchOverflow(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4))

	polA := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol-a"}
	polC := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol-c"}
	if _, err := s.CreatePolicy("c1", pb.Policy_builder{Id: polA.Proto()}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreatePolicy("c1", pb.Policy_builder{Id: polC.Proto()}.Build()); err != nil {
		t.Fatal(err)
	}

	// Upfront validation prevents partial mutation when a later batch has an invalid event.
	_, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("pol-a"),
				Events:    []*pb.PodEvent{oomEvent("ev-a", "p0", "n0", "app", t0, 100)},
			}.Build(),
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("pol-c"),
				Events:    []*pb.PodEvent{pb.PodEvent_builder{Id: new("bad")}.Build()},
			}.Build(),
		},
	}.Build())
	if err == nil {
		t.Fatalf("AddEvents(invalid later batch) error = nil, want validation error")
	}
	if got, _, _ := s.ListEvents(polA.Proto()); len(got) != 0 {
		t.Errorf("ListEvents(pol-a) after invalid multi-policy request = %v, want empty", got)
	}

	// Unknown middle policy does not starve pol-c; ErrUnknownPolicy is still returned.
	accepted, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("pol-a"),
				Events:    []*pb.PodEvent{oomEvent("ev-a", "p0", "n0", "app", t0, 100)},
			}.Build(),
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("pol-missing"),
				Events:    []*pb.PodEvent{oomEvent("ev-b", "p0", "n0", "app", t0, 100)},
			}.Build(),
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("pol-c"),
				Events:    []*pb.PodEvent{oomEvent("ev-c", "p0", "n0", "app", t0, 100)},
			}.Build(),
		},
	}.Build())
	if !errors.Is(err, ErrUnknownPolicy) {
		t.Errorf("AddEvents(unknown middle policy) error = %v, want ErrUnknownPolicy", err)
	}
	if accepted != 2 {
		t.Errorf("AddEvents(unknown middle policy) accepted = %d, want 2", accepted)
	}
	if got, _, _ := s.ListEvents(polC.Proto()); len(got) != 1 || got[0].GetId() != "ev-c" {
		t.Errorf("ListEvents(pol-c) = %v, want [ev-c]", got)
	}

	// Batch overflow filters out events accepted early in the batch that get
	// evicted by newer events later in the same batch before publishing to WatchEvents.
	polFull := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol-full"}
	if _, err := s.CreatePolicy("c1", pb.Policy_builder{Id: polFull.Proto()}.Build()); err != nil {
		t.Fatal(err)
	}
	seed := make([]*pb.PodEvent, maxEventsPerPolicy)
	for i := range maxEventsPerPolicy {
		seed[i] = oomEvent(fmt.Sprintf("s-%05d", i), fmt.Sprintf("p-%05d", i), "n0", "app", t0.Add(-time.Duration(maxEventsPerPolicy-i)*time.Second), 100)
	}
	if _, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{Namespace: new("ns"), Name: new("pol-full"), Events: seed}.Build(),
		},
	}.Build()); err != nil {
		t.Fatal(err)
	}

	_, live, unwatch := s.WatchEvents("c1")
	defer unwatch()

	// evEarly is newer than s-00000 (so it is accepted first) but older than
	// s-00001, so evLater evicts evEarly within the same batch.
	evEarly := oomEvent("early-in-batch", "p-early", "n0", "app", t0.Add(-time.Duration(maxEventsPerPolicy)*time.Second+500*time.Millisecond), 100)
	evLater := oomEvent("later-in-batch", "p-later", "n0", "app", t0, 100)
	overflowAccepted, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("pol-full"),
				Events:    []*pb.PodEvent{evEarly, evLater},
			}.Build(),
		},
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if overflowAccepted != 1 {
		t.Errorf("AddEvents(intra-batch overflow) accepted = %d, want 1", overflowAccepted)
	}

	select {
	case msg := <-live:
		if len(msg.Added) != 1 || msg.Added[0].GetId() != "later-in-batch" {
			t.Errorf("WatchEvents live Added after intra-batch overflow = %v, want only [later-in-batch]", msg.Added)
		}
	default:
		t.Fatalf("Expected WatchEvents delta for evLater")
	}

	// Same-slot intra-batch coalescing returns accepted=1 regardless of input order.
	for _, tc := range []struct {
		name   string
		pol    string
		events []*pb.PodEvent
	}{
		{
			name: "older_then_newer",
			pol:  "order-asc",
			events: []*pb.PodEvent{
				oomEvent("asc-1", "p0", "n0", "app", t0.Add(-time.Minute), 100),
				oomEvent("asc-2", "p0", "n0", "app", t0, 200),
			},
		},
		{
			name: "newer_then_older",
			pol:  "order-desc",
			events: []*pb.PodEvent{
				oomEvent("desc-2", "p0", "n0", "app", t0, 200),
				oomEvent("desc-1", "p0", "n0", "app", t0.Add(-time.Minute), 100),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pid := policy.ID{Cluster: "c1", Namespace: "ns", Name: tc.pol}
			if _, err := s.CreatePolicy("c1", pb.Policy_builder{Id: pid.Proto()}.Build()); err != nil {
				t.Fatal(err)
			}
			got, err := s.AddEvents(pb.IngestEventsRequest_builder{
				ClusterName: new("c1"),
				PolicyEvents: []*pb.PolicyEventBatch{
					pb.PolicyEventBatch_builder{Namespace: new("ns"), Name: new(tc.pol), Events: tc.events}.Build(),
				},
			}.Build())
			if err != nil || got != 1 {
				t.Errorf("AddEvents(%s) = (%d, %v), want (1, nil)", tc.name, got, err)
			}
		})
	}
}

func TestHydratedEventsExpiryAndUpdatePolicyNoRepublish(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4))

	polID := policy.ID{Cluster: "c1", Namespace: "ns", Name: "app"}
	vshard := VShard(polID, 4)
	ev := oomEvent("ev-hyd", "app-0", "n0", "app", t0, 256<<20)

	t.Run("expired_before_create_policy_not_published", func(t *testing.T) {
		sExp := NewMemoryStoreWithClock(&clock.FakeClock{CurrentTime: t0}, WithNumShards(4))
		stats := sExp.RestoreShard(vshard, []DurablePolicySnapshot{{ID: polID, Events: []*pb.PodEvent{ev}}})
		if stats.Events != 1 {
			t.Fatalf("RestoreShard() stats = %+v, want Events=1", stats)
		}
		// Advance clock past retention before CreatePolicy arrives.
		sExp.clock = &clock.FakeClock{CurrentTime: t0.Add(DefaultEventRetention + time.Minute)}
		_, live, unwatch := sExp.WatchEvents("c1")
		defer unwatch()

		if _, err := sExp.CreatePolicy("c1", pb.Policy_builder{Id: polID.Proto()}.Build()); err != nil {
			t.Fatal(err)
		}
		if got, _, _ := sExp.ListEvents(polID.Proto()); len(got) != 0 {
			t.Errorf("ListEvents() after expired hydration = %v, want empty", got)
		}
		if !sExp.ShouldCheckpoint(vshard) {
			t.Errorf("ShouldCheckpoint() = false after dropping expired hydrated event on CreatePolicy, want true")
		}
		select {
		case extra := <-live:
			t.Errorf("Unexpected WatchEvents message for expired hydrated event: %+v", extra)
		default:
		}
	})

	t.Run("update_policy_with_staged_recommender_metrics_does_not_republish_events", func(t *testing.T) {
		recMetricDef := pb.MetricDefinition_builder{
			Name:  new("cpu"),
			Owner: new("ppv"),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(0.05,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		h, err := model.NewDecayingHistogram(t0, 24*time.Hour, 0.05)
		if err != nil {
			t.Fatalf("NewDecayingHistogram() error = %v", err)
		}
		h.Add(0.5, t0)

		// Seed a hydrated policy with both an event and a non-expired
		// recommender-owned histogram metric.
		stats := s.RestoreShard(vshard, []DurablePolicySnapshot{
			{
				ID:     polID,
				Events: []*pb.PodEvent{ev},
				Metrics: []DurableMetricSnapshot{
					{
						Name:       "cpu",
						Owner:      "ppv",
						Definition: recMetricDef,
						SampleType: model.SampleTypeGauge,
						Series: []DurableSeriesSnapshot{
							{
								Labels:       map[string]string{"pod": "pod-1"},
								LastIngested: t0,
								Histogram:    h,
							},
						},
					},
				},
			},
		})
		if stats.Histograms != 1 || stats.Events != 1 {
			t.Fatalf("RestoreShard() stats = %+v, want Histograms=1, Events=1", stats)
		}
		_, live, unwatch := s.WatchEvents("c1")
		defer unwatch()

		basePol := pb.Policy_builder{
			Id: polID.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("ppv"), Type: new("PerPodVertical")}.Build(),
			},
		}.Build()
		created, err := s.CreatePolicy("c1", basePol)
		if err != nil {
			t.Fatalf("CreatePolicy() error = %v", err)
		}
		// First attach publishes ev once and keeps the recommender metric staged.
		select {
		case msg := <-live:
			if len(msg.Added) != 1 || msg.Added[0].GetId() != "ev-hyd" {
				t.Errorf("CreatePolicy WatchEvents = %+v, want [ev-hyd]", msg.Added)
			}
		default:
			t.Fatalf("Expected WatchEvents delta on CreatePolicy")
		}
		sh := s.shardFor(polID)
		sh.mu.RLock()
		_, stillStaged := sh.hydrated[polID]
		sh.mu.RUnlock()
		if !stillStaged {
			t.Fatalf("Expected sh.hydrated[%v] to remain staged until recommender registers RecommenderMetrics", polID)
		}

		// Second UpdatePolicy registering recommender metrics attaches the staged
		// histogram, clears sh.hydrated, and must NOT republish ev.
		updated := pb.Policy_builder{
			Id:      polID.Proto(),
			Etag:    new(created.GetEtag()),
			Scaling: basePol.GetScaling(),
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"ppv": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{recMetricDef}}.Build(),
			},
		}.Build()
		if _, err := s.UpdatePolicy("c1", false /* allowMissing */, updated); err != nil {
			t.Fatalf("UpdatePolicy() error = %v", err)
		}
		sh.mu.RLock()
		_, stillStaged = sh.hydrated[polID]
		_, attached := sh.state[polID].Metrics.Series[metricID{name: "cpu", owner: "ppv"}]
		sh.mu.RUnlock()
		if stillStaged {
			t.Errorf("Expected sh.hydrated[%v] to be cleared after UpdatePolicy", polID)
		}
		if !attached {
			t.Errorf("Expected staged recommender metric to attach to ps.Metrics.Series on UpdatePolicy")
		}
		select {
		case extra := <-live:
			t.Errorf("Unexpected WatchEvents republish on UpdatePolicy: %+v", extra)
		default:
		}
	})
}

func TestEventStoreRestoreAndRestoreShardDropsStaleEvents(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ret := time.Hour

	t.Run("restore_detects_expired_invalid_duplicate_superseded_and_overflow", func(t *testing.T) {
		cases := []struct {
			name         string
			events       []*pb.PodEvent
			wantRestored int
			wantDropped  bool
		}{
			{
				name:         "all_valid_distinct",
				events:       []*pb.PodEvent{oomEvent("e1", "p1", "n1", "app", t0, 100), oomEvent("e2", "p2", "n1", "app", t0, 200)},
				wantRestored: 2,
				wantDropped:  false,
			},
			{
				name:         "expired_dropped",
				events:       []*pb.PodEvent{oomEvent("e1", "p1", "n1", "app", t0.Add(-2*time.Hour), 100), oomEvent("e2", "p2", "n1", "app", t0, 200)},
				wantRestored: 1,
				wantDropped:  true,
			},
			{
				name:         "invalid_dropped",
				events:       []*pb.PodEvent{pb.PodEvent_builder{Id: new("bad")}.Build(), oomEvent("e2", "p2", "n1", "app", t0, 200)},
				wantRestored: 1,
				wantDropped:  true,
			},
			{
				name:         "duplicate_dropped",
				events:       []*pb.PodEvent{oomEvent("e1", "p1", "n1", "app", t0, 100), oomEvent("e1", "p1", "n1", "app", t0, 100)},
				wantRestored: 1,
				wantDropped:  true,
			},
			{
				name:         "superseded_slot_dropped",
				events:       []*pb.PodEvent{oomEvent("e1", "p1", "n1", "app", t0.Add(-time.Minute), 100), oomEvent("e2", "p1", "n1", "app", t0, 200)},
				wantRestored: 1,
				wantDropped:  true,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				es := NewEventStore()
				restored, dropped := es.Restore(tc.events, t0, ret)
				if restored != tc.wantRestored || dropped != tc.wantDropped {
					t.Errorf("Restore() = (%d, %v), want (%d, %v)", restored, dropped, tc.wantRestored, tc.wantDropped)
				}
			})
		}

		// Overflow (> maxEventsPerPolicy) caps restored count and sets dropped=true.
		many := make([]*pb.PodEvent, maxEventsPerPolicy+2)
		for i := range many {
			many[i] = oomEvent(fmt.Sprintf("ev-%05d", i), fmt.Sprintf("p-%05d", i), "n1", "app", t0.Add(-time.Duration(len(many)-i)*time.Millisecond), 100)
		}
		es := NewEventStore()
		restored, dropped := es.Restore(many, t0, ret)
		if restored != maxEventsPerPolicy || !dropped {
			t.Errorf("Restore(overflow) = (%d, %v), want (%d, true)", restored, dropped, maxEventsPerPolicy)
		}
	})

	t.Run("restore_shard_marks_dirty_on_expired_or_superseded_events", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4))
		polID := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol"}
		vshard := VShard(polID, 4)

		stats := s.RestoreShard(vshard, []DurablePolicySnapshot{
			{
				ID: polID,
				Events: []*pb.PodEvent{
					oomEvent("expired", "p0", "n0", "app", t0.Add(-DefaultEventRetention-time.Minute), 100),
					oomEvent("older", "p1", "n0", "app", t0.Add(-2*time.Minute), 100),
					oomEvent("newer", "p1", "n0", "app", t0.Add(-time.Minute), 200),
				},
			},
		})
		if stats.Policies != 1 || stats.Events != 1 {
			t.Fatalf("RestoreShard() stats = %+v, want {Policies:1 Events:1}", stats)
		}
		if !s.ShouldCheckpoint(vshard) {
			t.Errorf("ShouldCheckpoint() = false after RestoreShard dropped expired/superseded events, want true")
		}
	})
}

func TestWatchEventsCrossClusterIsolation(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4))

	idC1 := policy.ID{Cluster: "c1", Namespace: "ns", Name: "app"}
	idC2 := policy.ID{Cluster: "c2", Namespace: "ns", Name: "app"}
	if _, err := s.CreatePolicy("c1", pb.Policy_builder{Id: idC1.Proto()}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreatePolicy("c2", pb.Policy_builder{Id: idC2.Proto()}.Build()); err != nil {
		t.Fatal(err)
	}

	evC2Init := oomEvent("c2-init", "p0", "n0", "app", t0, 256<<20)
	if _, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c2"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{Namespace: new("ns"), Name: new("app"), Events: []*pb.PodEvent{evC2Init}}.Build(),
		},
	}.Build()); err != nil {
		t.Fatal(err)
	}

	// Watcher on c1 must not see c2's existing events in initial sync.
	initial, liveC1, unwatch := s.WatchEvents("c1")
	defer unwatch()
	if len(initial) != 1 || !initial[0].Synced {
		t.Fatalf("WatchEvents(c1) initial = %+v, want only Synced", initial)
	}

	// Live events and DeletePolicy on c2 must not leak to c1 watcher.
	evC2Live := oomEvent("c2-live", "p1", "n0", "app", t0.Add(time.Second), 256<<20)
	if _, err := s.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c2"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{Namespace: new("ns"), Name: new("app"), Events: []*pb.PodEvent{evC2Live}}.Build(),
		},
	}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := s.DeletePolicy(idC2.Proto()); err != nil {
		t.Fatal(err)
	}
	select {
	case leak := <-liveC1:
		t.Errorf("Cluster c1 watcher received event from c2: %+v", leak)
	default:
	}
}

type reloadableRetentionConfig struct {
	eventRet time.Duration
}

func (r *reloadableRetentionConfig) OrphanRetention() time.Duration { return DefaultOrphanRetention }
func (r *reloadableRetentionConfig) HistogramIdleRetention() time.Duration {
	return DefaultHistogramIdleRetention
}
func (r *reloadableRetentionConfig) EventRetention() time.Duration { return r.eventRet }

func TestWatchEventsPublishesReloadedEventRetention(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}
	retCfg := &reloadableRetentionConfig{eventRet: time.Hour}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4), WithRetentionConfig(retCfg))

	initial, live, unwatch := s.WatchEvents("c1")
	defer unwatch()
	if len(initial) != 1 || !initial[0].Synced || initial[0].Retention != time.Hour {
		t.Fatalf("WatchEvents initial = %+v, want Synced with 1h retention", initial)
	}

	// Steady CalculateAll does not emit redundant retention messages.
	s.CalculateAll()
	select {
	case msg := <-live:
		t.Fatalf("Unexpected WatchEvents message when retention unchanged: %+v", msg)
	default:
	}

	// Live config reload lowering event_retention notifies open WatchEvents streams.
	retCfg.eventRet = 5 * time.Minute
	s.CalculateAll()
	select {
	case msg := <-live:
		if msg.Retention != 5*time.Minute || msg.Synced || msg.PolicyDeleted != nil || msg.AddedID != nil || len(msg.Added) != 0 {
			t.Fatalf("Reloaded retention msg = %+v, want retention-only 5m update", msg)
		}
	default:
		t.Fatalf("Expected retention update message on WatchEvents stream after reload")
	}

	// Subsequent CalculateAll with same retention does not re-emit.
	s.CalculateAll()
	select {
	case msg := <-live:
		t.Fatalf("Unexpected duplicate retention message: %+v", msg)
	default:
	}
}

func TestWatchEventsIncludesHydratedEventsBeforePolicyAttaches(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}

	polC1 := policy.ID{Cluster: "c1", Namespace: "ns", Name: "app-c1"}
	polC2 := policy.ID{Cluster: "c2", Namespace: "ns", Name: "app-c2"}
	evLive := oomEvent("ev-live", "app-0", "node-1", "app", t0, 256<<20)
	evOtherCluster := oomEvent("ev-other", "app-0", "node-1", "app", t0, 128<<20)

	s := NewMemoryStoreWithClock(clk, WithNumShards(4))
	s.RestoreShard(VShard(polC1, 4), []DurablePolicySnapshot{{ID: polC1, Events: []*pb.PodEvent{evLive}}})
	s.RestoreShard(VShard(polC2, 4), []DurablePolicySnapshot{{ID: polC2, Events: []*pb.PodEvent{evOtherCluster}}})

	// Before xas-controller pushes polC1 via CreatePolicy/UpdatePolicy,
	// WatchEvents("c1") must include polC1's hydrated event prior to Synced
	// and exclude other clusters' hydrated events.
	initial, live, unwatch := s.WatchEvents("c1")
	defer unwatch()
	if len(initial) != 2 {
		t.Fatalf("WatchEvents(c1) initial = %+v, want [Added(ev-live), Synced]", initial)
	}
	if diff := cmp.Diff(polC1.Proto(), initial[0].AddedID, protocmp.Transform()); diff != "" {
		t.Errorf("initial[0].AddedID mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]*pb.PodEvent{evLive}, initial[0].Added, protocmp.Transform()); diff != "" {
		t.Errorf("initial[0].Added mismatch (-want +got):\n%s", diff)
	}
	if !initial[1].Synced {
		t.Fatalf("initial[1].Synced = false, want true")
	}

	// Deleting an unattached hydrated policy with events publishes PolicyDeleted.
	if err := s.DeletePolicy(polC1.Proto()); err != nil {
		t.Fatalf("DeletePolicy(hydrated) error = %v", err)
	}
	select {
	case msg := <-live:
		if diff := cmp.Diff(polC1.Proto(), msg.PolicyDeleted, protocmp.Transform()); diff != "" {
			t.Errorf("DeletePolicy(hydrated) PolicyDeleted mismatch (-want +got):\n%s", diff)
		}
	default:
		t.Fatalf("Expected PolicyDeleted on WatchEvents when deleting hydrated policy with events")
	}
}

func TestWatchEventsPublishesPolicyDeletedWhenOrphanedHydratedEventsExpire(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}

	polID := policy.ID{Cluster: "c1", Namespace: "ns", Name: "orphaned-app"}
	vshard := VShard(polID, 4)
	ev := oomEvent("ev-orphan", "app-0", "node-1", "app", t0, 256<<20)

	s := NewMemoryStoreWithClock(clk, WithNumShards(4))
	s.RestoreShard(vshard, []DurablePolicySnapshot{{ID: polID, Events: []*pb.PodEvent{ev}}})

	initial, live, unwatch := s.WatchEvents("c1")
	defer unwatch()
	if len(initial) != 2 || !initial[1].Synced {
		t.Fatalf("WatchEvents initial = %+v, want [Added, Synced]", initial)
	}

	// First SnapshotShard stamps orphanedSince = t0.
	_ = s.SnapshotShard(vshard)
	select {
	case extra := <-live:
		t.Fatalf("Unexpected WatchEvents message on orphan stamp: %+v", extra)
	default:
	}

	// Advance past DefaultOrphanRetention (while event is still inside DefaultEventRetention).
	clk.Advance(DefaultOrphanRetention + time.Minute)
	_ = s.SnapshotShard(vshard)

	select {
	case msg := <-live:
		if diff := cmp.Diff(polID.Proto(), msg.PolicyDeleted, protocmp.Transform()); diff != "" {
			t.Errorf("Orphan expiry PolicyDeleted mismatch (-want +got):\n%s", diff)
		}
	default:
		t.Fatalf("Expected PolicyDeleted on WatchEvents when orphaned hydrated policy expires")
	}
}
