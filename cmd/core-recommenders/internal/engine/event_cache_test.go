package engine

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/engine/watchclient"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

type eventRecommenderInput struct {
	metrics, ownedMetrics *pb.ControlMetrics
	readyReplicas         int32
	workload              *pb.Workload
	events                []*pb.PodEvent
}

type recordingEventRecommender struct {
	plainCalls int
	got        map[string]eventRecommenderInput
}

func (r *recordingEventRecommender) Recommend(*pb.RecommenderDefinition, *pb.ControlMetrics, *pb.ControlMetrics, int32, *pb.Workload, *pb.WorkloadRef) *pb.Recommendation {
	r.plainCalls++
	return nil
}

func (r *recordingEventRecommender) RecommendWithEvents(def *pb.RecommenderDefinition, metrics, ownedMetrics *pb.ControlMetrics, readyReplicas int32, workload *pb.Workload, _ *pb.WorkloadRef, events []*pb.PodEvent) *pb.Recommendation {
	if r.got == nil {
		r.got = make(map[string]eventRecommenderInput)
	}
	r.got[def.GetName()] = eventRecommenderInput{
		metrics:       metrics,
		ownedMetrics:  ownedMetrics,
		readyReplicas: readyReplicas,
		workload:      workload,
		events:        events,
	}
	return pb.Recommendation_builder{Message: new("event-rec")}.Build()
}

func testOOMEvent(evID, pod string, ts time.Time) *pb.PodEvent {
	return testOOMEventWithMem(evID, pod, ts, 256<<20)
}

func testOOMEventWithMem(evID, pod string, ts time.Time, limitBytes int64) *pb.PodEvent {
	return pb.PodEvent_builder{
		Id:        new(evID),
		Timestamp: timestamppb.New(ts),
		PodName:   new(pod),
		NodeName:  new("node-1"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new("app"),
			ContainerMemoryLimitBytes: new(limitBytes),
		}.Build(),
	}.Build()
}

func TestEventCacheSyncDiffReconnectAndExpiry(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	c := newEventCache()
	idA := policyID("default", "prod", "app-a")
	pidA := policy.IDFromProto(idA)
	idB := policyID("default", "prod", "app-b")
	pidB := policy.IDFromProto(idB)

	ev1 := testOOMEvent("ev-1", "a-0", now.Add(-10*time.Minute))
	ev2 := testOOMEvent("ev-2", "a-0", now.Add(-5*time.Minute))
	ev3 := testOOMEvent("ev-3", "b-0", now.Add(-1*time.Minute))

	// Initial sync accumulates in staging until Synced arrives; PolicyDeleted during syncing removes from staging.
	changed := c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Added: pb.PolicyEventsAdded_builder{
				Id:     idA,
				Events: []*pb.PodEvent{ev1},
			}.Build(),
		}.Build(),
	}, now)
	if len(changed) != 0 || c.SyncedOnce() {
		t.Fatalf("Apply(during initial sync) changed=%v syncedOnce=%v, want empty and false", changed, c.SyncedOnce())
	}
	// Policy added then deleted during initial sync does not leak into active.
	c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Added: pb.PolicyEventsAdded_builder{Id: idB, Events: []*pb.PodEvent{ev3}}.Build(),
		}.Build(),
	}, now)
	c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{PolicyDeleted: idB}.Build(),
	}, now)

	changed = c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Synced:         pb.WatchEventsSynced_builder{}.Build(),
		}.Build(),
	}, now)
	if !c.SyncedOnce() {
		t.Errorf("SyncedOnce() = false after Synced, want true")
	}
	if diff := cmp.Diff([]policy.ID{pidA}, changed); diff != "" {
		t.Fatalf("Apply(Synced) changed mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]*pb.PodEvent{ev1}, c.ActiveEvents(pidA, now), protocmp.Transform()); diff != "" {
		t.Errorf("ActiveEvents(pidA) after Synced mismatch (-want +got):\n%s", diff)
	}

	// Duplicate ID with different memory never overwrites; same-timestamp tie-break uses higher ID only.
	ev1DupMutated := testOOMEventWithMem("ev-1", "a-0", now.Add(-10*time.Minute), 999<<20)
	if got := c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Added: pb.PolicyEventsAdded_builder{Id: idA, Events: []*pb.PodEvent{ev1DupMutated}}.Build(),
		}.Build(),
	}, now); len(got) != 0 {
		t.Errorf("Apply(dup ID) = %v, want empty", got)
	}
	ev1SameTSLowerIDHigherMem := testOOMEventWithMem("ev-0", "a-0", now.Add(-10*time.Minute), 999<<20)
	if got := c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Added: pb.PolicyEventsAdded_builder{Id: idA, Events: []*pb.PodEvent{ev1SameTSLowerIDHigherMem}}.Build(),
		}.Build(),
	}, now); len(got) != 0 {
		t.Errorf("Apply(same timestamp lower ID higher mem) = %v, want empty", got)
	}
	ev1SameTSHigherID := testOOMEventWithMem("ev-9", "a-0", now.Add(-10*time.Minute), 128<<20)
	if got := c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Added: pb.PolicyEventsAdded_builder{Id: idA, Events: []*pb.PodEvent{ev1SameTSHigherID}}.Build(),
		}.Build(),
	}, now); len(got) != 1 || got[0] != pidA {
		t.Errorf("Apply(same timestamp higher ID) = %v, want [%v]", got, pidA)
	}

	// Incremental Added delta after Synced coalesces newer event for same (a-0, app) slot; duplicate/older ignored.
	addMsg := watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Added: pb.PolicyEventsAdded_builder{
				Id:     idA,
				Events: []*pb.PodEvent{ev1, ev2},
			}.Build(),
		}.Build(),
	}
	if got := c.Apply("default", addMsg, now); len(got) != 1 || got[0] != pidA {
		t.Errorf("Apply(delta) = %v, want [%v]", got, pidA)
	}
	if got := c.Apply("default", addMsg, now); len(got) != 0 {
		t.Errorf("Apply(dup delta) = %v, want empty", got)
	}
	if diff := cmp.Diff([]*pb.PodEvent{ev2}, c.ActiveEvents(pidA, now), protocmp.Transform()); diff != "" {
		t.Errorf("ActiveEvents(pidA) after delta mismatch (-want +got):\n%s", diff)
	}

	// Live PolicyDeleted clears active events without triggering re-evaluation of the deleted policy.
	if got := c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{PolicyDeleted: idA}.Build(),
	}, now); len(got) != 0 {
		t.Errorf("Apply(live PolicyDeleted) = %v, want empty", got)
	}
	if got := c.ActiveEvents(pidA, now); len(got) != 0 {
		t.Errorf("ActiveEvents(pidA) after live PolicyDeleted = %v, want empty", got)
	}
	if got := c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{PolicyDeleted: idA}.Build(),
	}, now); len(got) != 0 {
		t.Errorf("Apply(second PolicyDeleted) = %v, want empty", got)
	}

	// Re-add ev2, then disconnect (Reset): existing active events stay served during reconnect.
	c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Added: pb.PolicyEventsAdded_builder{Id: idA, Events: []*pb.PodEvent{ev2}}.Build(),
		}.Build(),
	}, now)
	if got := c.Apply("default", watchclient.EventWatchMessage{Reset: true}, now); len(got) != 0 {
		t.Errorf("Apply(Reset) = %v, want empty", got)
	}
	if diff := cmp.Diff([]*pb.PodEvent{ev2}, c.ActiveEvents(pidA, now), protocmp.Transform()); diff != "" {
		t.Errorf("ActiveEvents(pidA) during reconnect mismatch (-want +got):\n%s", diff)
	}

	// Reconnect Synced arrives after ev2 expired (or server shortened event_retention to 2m):
	// pidA MUST still appear in changed so the engine drops the stale OOM recommendation!
	changed = c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(2 * time.Minute),
			Synced:         pb.WatchEventsSynced_builder{}.Build(),
		}.Build(),
	}, now)
	if diff := cmp.Diff([]policy.ID{pidA}, changed); diff != "" {
		t.Errorf("Apply(reconnect Synced after retention shortened) changed mismatch (-want +got):\n%s", diff)
	}
	if got := c.ActiveEvents(pidA, now); len(got) != 0 {
		t.Errorf("ActiveEvents(pidA) after shortened retention Synced = %v, want empty", got)
	}

	// Reconnect Synced after wall-clock expiry during disconnect also reports pidB as changed.
	c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Added:          pb.PolicyEventsAdded_builder{Id: idB, Events: []*pb.PodEvent{ev3}}.Build(),
		}.Build(),
	}, now)
	c.Apply("default", watchclient.EventWatchMessage{Reset: true}, now)
	afterExpiry := now.Add(2 * time.Hour)
	changed = c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Synced: pb.WatchEventsSynced_builder{}.Build(),
		}.Build(),
	}, afterExpiry)
	if diff := cmp.Diff([]policy.ID{pidB}, changed); diff != "" {
		t.Errorf("Apply(reconnect Synced after wall-clock expiry) changed mismatch (-want +got):\n%s", diff)
	}

	// HasActive must not mutate c.active so subsequent PruneExpired still reports expired policies.
	c.Apply("default", watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Added:          pb.PolicyEventsAdded_builder{Id: idB, Events: []*pb.PodEvent{testOOMEvent("ev-pure", "b-0", afterExpiry)}}.Build(),
		}.Build(),
	}, afterExpiry)
	later := afterExpiry.Add(2 * time.Hour)
	if c.HasActive(pidB, later) {
		t.Errorf("HasActive(expired) = true, want false")
	}
	if pruned := c.PruneExpired(later); len(pruned) != 1 || pruned[0] != pidB {
		t.Errorf("PruneExpired() after HasActive = %v, want [%v]", pruned, pidB)
	}
}

func TestEngineEventsDecoupledStartupDeferralAndTickReeval(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	id := policyID("default", "prod", "web")
	webID := policy.IDFromProto(id)
	pol := pb.Policy_builder{
		Id:       id,
		Workload: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("web")}.Build(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("lin"), Recommender: new("lin-class")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("ppv"), Recommender: new("ppv-class")}.Build(),
		},
	}.Build()
	workload := testWorkload("web-0")

	plainRec := &recordingRecommender{}
	evRec := &recordingEventRecommender{}
	client := &recommendClient{policies: []*pb.Policy{pol}, workload: workload}
	e := newTestEngine(t, client, map[string]string{
		"lin-class": "Linear",
		"ppv-class": "PerPodVertical",
	}, map[string]Recommender{
		"Linear":         plainRec,
		"PerPodVertical": evRec,
	})
	e.clock = clk
	e.eventsWatching = true
	e.state[webID] = &PolicyState{policy: pol, workload: workload}

	ev1 := testOOMEvent("uid-1/app/oom/1", "web-0", clk.Now())

	// 1. Startup race: ControlMetrics arrives BEFORE initial WatchEvents Synced.
	// Plain recommender runs immediately, while EventRecommender is deferred until Synced.
	cm := pb.ControlMetrics_builder{Values: map[string]float64{"cpu": 2}}.Build()
	owned := pb.ControlMetrics_builder{Values: map[string]float64{"memory": 100}}.Build()
	e.handleControlMetricsUpdate(t.Context(), pb.ControlMetricsEvent_builder{
		Id:                        id,
		ControlMetrics:            cm,
		RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ppv": owned},
		ReadyReplicas:             new(int32(2)),
	}.Build())

	if len(plainRec.got) != 1 {
		t.Errorf("Plain recommender calls before Synced = %d, want 1", len(plainRec.got))
	}
	if len(evRec.got) != 0 {
		t.Errorf("EventRecommender called before initial Synced: %+v, want deferred", evRec.got)
	}
	if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "lin" {
		t.Fatalf("Pushed recommendations before Synced = %+v, want only lin", client.pushed)
	}

	// 2. Initial WatchEvents snapshot + Synced arrives: deferred EventRecommender
	// runs with BOTH cached metrics and ev1; plain recommender is not woken.
	client.pushed = nil
	e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Added: pb.PolicyEventsAdded_builder{
				Id:     id,
				Events: []*pb.PodEvent{ev1},
			}.Build(),
		}.Build(),
	})
	e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Synced: pb.WatchEventsSynced_builder{}.Build(),
		}.Build(),
	})

	if evRec.plainCalls != 0 {
		t.Errorf("EventRecommender.Recommend called %d times, want 0", evRec.plainCalls)
	}
	if diff := cmp.Diff(eventRecommenderInput{
		metrics:       cm,
		ownedMetrics:  owned,
		readyReplicas: 2,
		workload:      workload,
		events:        []*pb.PodEvent{ev1},
	}, evRec.got["ppv"], cmp.AllowUnexported(eventRecommenderInput{}), protocmp.Transform()); diff != "" {
		t.Errorf("EventRecommender input on Synced mismatch (-want +got):\n%s", diff)
	}
	if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "ppv" {
		t.Fatalf("Pushed recommendations on Synced = %+v, want 1 for ppv", client.pushed)
	}

	// 3. Tick re-evaluates existing policy when Workload changes (e.g. new pod labels or removed containers).
	updatedWorkload := pb.Workload_builder{
		Pods: []*pb.PodState{
			pb.PodState_builder{
				Name:   new("web-0"),
				Labels: map[string]string{"gpu-tier": "a100"},
			}.Build(),
		},
	}.Build()
	client.workload = updatedWorkload
	client.pushed = nil
	e.Tick(t.Context())

	if len(client.pushed) != 2 || client.pushed[0].GetRecommenderName() != "lin" || client.pushed[1].GetRecommenderName() != "ppv" {
		t.Fatalf("Pushed recommendations after Workload change in Tick = %+v, want [lin, ppv]", client.pushed)
	}
	if diff := cmp.Diff(updatedWorkload, evRec.got["ppv"].workload, protocmp.Transform()); diff != "" {
		t.Errorf("EventRecommender workload after Tick mismatch (-want +got):\n%s", diff)
	}

	// 4. Tick re-evaluates a newly discovered policy whose events were already cached by WatchEvents.
	id2 := policyID("default", "prod", "web-2")
	ev2 := testOOMEvent("uid-2/app/oom/1", "web-2-0", clk.Now())
	e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			Added: pb.PolicyEventsAdded_builder{Id: id2, Events: []*pb.PodEvent{ev2}}.Build(),
		}.Build(),
	})
	pol2 := pb.Policy_builder{
		Id:       id2,
		Workload: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("web-2")}.Build(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("ppv"), Recommender: new("ppv-class")}.Build(),
		},
	}.Build()
	client.policies = []*pb.Policy{pol, pol2}
	client.pushed = nil
	e.Tick(t.Context())

	if len(client.pushed) != 1 || client.pushed[0].GetId().GetName() != "web-2" {
		t.Fatalf("Pushed recommendations for newly discovered policy with cached event = %+v, want web-2", client.pushed)
	}

	// 5. Advancing clock past retention and running Tick expires events and re-evaluates.
	clk.Advance(2 * time.Hour)
	client.pushed = nil
	e.Tick(t.Context())

	if len(evRec.got["ppv"].events) != 0 {
		t.Errorf("EventRecommender events after retention expiry = %v, want empty", evRec.got["ppv"].events)
	}
	if len(client.pushed) != 2 {
		t.Errorf("Pushed recommendations after expiry tick = %d, want 2 (web and web-2)", len(client.pushed))
	}
}

func TestEngineEventsSyncedBeforeWatchMetricsAndTransientTickError(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	id := policyID("default", "prod", "web")
	webID := policy.IDFromProto(id)
	pol := pb.Policy_builder{
		Id:       id,
		Workload: pb.WorkloadRef_builder{Kind: new("StatefulSet"), Name: new("web")}.Build(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("ppv"), Recommender: new("ppv-class")}.Build(),
		},
	}.Build()
	workload := testWorkload("web-0")
	ev1 := testOOMEvent("uid-1/app/oom/1", "web-0", clk.Now())

	cm := pb.ControlMetrics_builder{Values: map[string]float64{"cpu": 2}}.Build()
	owned := pb.ControlMetrics_builder{Values: map[string]float64{"memory": 100}}.Build()

	t.Run("fetches_existing_control_metrics_when_watch_events_wins_startup_race", func(t *testing.T) {
		evRec := &recordingEventRecommender{}
		client := &recommendClient{
			policies: []*pb.Policy{pol},
			workload: workload,
			controlMetrics: pb.GetControlMetricsResponse_builder{
				ControlMetrics:            cm,
				RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ppv": owned},
				ReadyReplicas:             new(int32(3)),
			}.Build(),
		}
		e := newTestEngine(t, client, map[string]string{"ppv-class": "PerPodVertical"}, map[string]Recommender{"PerPodVertical": evRec})
		e.clock = clk
		e.eventsWatching = true
		e.state[webID] = &PolicyState{policy: pol, workload: workload}

		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Added:          pb.PolicyEventsAdded_builder{Id: id, Events: []*pb.PodEvent{ev1}}.Build(),
			}.Build(),
		})
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{Synced: pb.WatchEventsSynced_builder{}.Build()}.Build(),
		})

		if diff := cmp.Diff(eventRecommenderInput{
			metrics:       cm,
			ownedMetrics:  owned,
			readyReplicas: 3,
			workload:      workload,
			events:        []*pb.PodEvent{ev1},
		}, evRec.got["ppv"], cmp.AllowUnexported(eventRecommenderInput{}), protocmp.Transform()); diff != "" {
			t.Errorf("EventRecommender input mismatch (-want +got):\n%s", diff)
		}
		if len(client.pushed) != 1 {
			t.Fatalf("Pushed recommendations = %d, want 1", len(client.pushed))
		}

		// Transient GetWorkload failure during Tick must NOT erase cached lastMetrics.
		client.workloadErr = status.Error(codes.Unavailable, "transient")
		client.controlMetrics = nil
		client.controlMetricsErr = status.Error(codes.Unavailable, "should not be needed")
		e.Tick(t.Context())

		if _, ok := e.lastMetrics[webID]; !ok {
			t.Fatalf("lastMetrics[webID] was erased on transient processPolicy error, want retained")
		}

		// Once workload recovers on next Tick, EventRecommender re-evaluates with cached lastMetrics.
		client.workloadErr = nil
		client.pushed = nil
		e.Tick(t.Context())
		if diff := cmp.Diff(cm, evRec.got["ppv"].metrics, protocmp.Transform()); diff != "" {
			t.Errorf("Metrics after transient Tick recovery mismatch (-want +got):\n%s", diff)
		}
		if len(client.pushed) != 1 {
			t.Errorf("Pushed recommendations after Tick recovery = %d, want 1", len(client.pushed))
		}
	})

	t.Run("retries_transient_rpc_errors_and_expiry_push_failures_on_next_tick", func(t *testing.T) {
		evRec := &recordingEventRecommender{}
		client := &recommendClient{
			policies:          []*pb.Policy{pol},
			workload:          workload,
			controlMetricsErr: status.Error(codes.Unavailable, "server down"),
		}
		e := newTestEngine(t, client, map[string]string{"ppv-class": "PerPodVertical"}, map[string]Recommender{"PerPodVertical": evRec})
		e.clock = clk
		e.eventsWatching = true
		e.state[webID] = &PolicyState{policy: pol, workload: workload}

		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Added:          pb.PolicyEventsAdded_builder{Id: id, Events: []*pb.PodEvent{ev1}}.Build(),
			}.Build(),
		})
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{Synced: pb.WatchEventsSynced_builder{}.Build()}.Build(),
		})
		if len(client.pushed) != 0 {
			t.Errorf("Pushed %d recommendations on transient GetControlMetrics error, want 0", len(client.pushed))
		}

		// Recovery happens automatically on the next Tick without any workload/policy change:
		// with NotFound (no metrics calculated yet), OOM-only evaluation proceeds.
		client.controlMetricsErr = status.Error(codes.NotFound, "not found")
		e.Tick(t.Context())
		if len(client.pushed) != 1 {
			t.Fatalf("Pushed %d recommendations on Tick retry after GetControlMetrics error, want 1", len(client.pushed))
		}
		if evRec.got["ppv"].metrics != nil {
			t.Errorf("Metrics = %v, want nil on NotFound", evRec.got["ppv"].metrics)
		}

		// Transient UpdateRecommenderState failure on event expiry is also retried on the next Tick.
		clk.Advance(2 * time.Hour)
		client.pushed = nil
		client.pushErr = status.Error(codes.Unavailable, "push failed")
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Pushed %d recommendations while UpdateRecommenderState failed, want 0", len(client.pushed))
		}

		// Next Tick retries pushing the post-expiry recommendation (even though eventCache is now empty).
		client.pushErr = nil
		e.Tick(t.Context())
		if len(client.pushed) != 1 {
			t.Fatalf("Pushed %d recommendations on Tick retry after expiry push failure, want 1", len(client.pushed))
		}
		if len(evRec.got["ppv"].events) != 0 {
			t.Errorf("Events after expiry retry = %v, want empty", evRec.got["ppv"].events)
		}
	})

	t.Run("retries_deferred_startup_sync_when_policy_temporarily_absent_from_state", func(t *testing.T) {
		evRec := &recordingEventRecommender{}
		client := &recommendClient{
			policies: []*pb.Policy{pol},
			workload: workload,
		}
		e := newTestEngine(t, client, map[string]string{"ppv-class": "PerPodVertical"}, map[string]Recommender{"PerPodVertical": evRec})
		e.clock = clk
		e.eventsWatching = true
		e.state[webID] = &PolicyState{policy: pol, workload: workload}

		// Metric arrives before initial Synced -> deferred in pendingEventSync.
		e.handleControlMetricsUpdate(t.Context(), pb.ControlMetricsEvent_builder{
			Id:                        id,
			ControlMetrics:            cm,
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ppv": owned},
			ReadyReplicas:             new(int32(1)),
		}.Build())
		// Transient GetWorkload failure drops webID from e.state right before Synced arrives.
		client.workloadErr = status.Error(codes.Unavailable, "transient")
		e.Tick(t.Context())

		// Initial Synced arrives with zero events while webID is absent from e.state.
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{Synced: pb.WatchEventsSynced_builder{}.Build()}.Build(),
		})
		if len(client.pushed) != 0 {
			t.Fatalf("Pushed %d recommendations while policy absent from state, want 0", len(client.pushed))
		}

		// Once workload recovers on next Tick, deferred startup evaluation runs with cached metrics!
		client.workloadErr = nil
		e.Tick(t.Context())
		if len(client.pushed) != 1 {
			t.Fatalf("Pushed %d recommendations after Tick restored state, want 1", len(client.pushed))
		}
		if diff := cmp.Diff(cm, evRec.got["ppv"].metrics, protocmp.Transform()); diff != "" {
			t.Errorf("Metrics on deferred recovery mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("expired_event_during_transient_workload_error_reevaluates_on_recovery", func(t *testing.T) {
		subClk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		evRec := &recordingEventRecommender{}
		client := &recommendClient{
			policies: []*pb.Policy{pol},
			workload: workload,
		}
		e := newTestEngine(t, client, map[string]string{"ppv-class": "PerPodVertical"}, map[string]Recommender{"PerPodVertical": evRec})
		e.clock = subClk
		e.eventsWatching = true
		e.state[webID] = &PolicyState{policy: pol, workload: workload}

		// Sync with an active event and populate lastMetrics.
		e.handleControlMetricsUpdate(t.Context(), pb.ControlMetricsEvent_builder{
			Id:                        id,
			ControlMetrics:            cm,
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ppv": owned},
			ReadyReplicas:             new(int32(1)),
		}.Build())
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Added: pb.PolicyEventsAdded_builder{
					Id:     id,
					Events: []*pb.PodEvent{testOOMEvent("uid-1/app/oom/1", "web-0", subClk.Now().Add(-10*time.Minute))},
				}.Build(),
			}.Build(),
		})
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Synced:         pb.WatchEventsSynced_builder{}.Build(),
			}.Build(),
		})
		if len(client.pushed) != 1 || len(evRec.got["ppv"].events) != 1 {
			t.Fatalf("Initial sync pushed %d recs (events=%d), want 1 rec with 1 event", len(client.pushed), len(evRec.got["ppv"].events))
		}

		// Advance past retention while GetWorkload transiently fails so webID
		// is dropped from e.state during the Tick that prunes the expired event.
		subClk.Advance(time.Hour)
		client.workloadErr = status.Error(codes.Unavailable, "transient")
		e.Tick(t.Context())
		if len(client.pushed) != 1 {
			t.Fatalf("Pushed %d recs while policy absent from state, want 1", len(client.pushed))
		}

		// Once workload recovers on the next Tick, the post-expiry re-evaluation
		// must run with 0 active events (and not repeat on a third Tick).
		client.workloadErr = nil
		e.Tick(t.Context())
		if len(client.pushed) != 2 {
			t.Fatalf("Pushed %d recs after recovery Tick, want 2", len(client.pushed))
		}
		if len(evRec.got["ppv"].events) != 0 {
			t.Errorf("Events after expiry recovery = %d, want 0", len(evRec.got["ppv"].events))
		}
		e.Tick(t.Context())
		if len(client.pushed) != 2 {
			t.Errorf("Pushed %d recs on subsequent steady Tick, want 2", len(client.pushed))
		}
	})

	t.Run("reloaded_shorter_event_retention_immediately_expires_and_reevaluates", func(t *testing.T) {
		subClk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		evRec := &recordingEventRecommender{}
		client := &recommendClient{
			policies: []*pb.Policy{pol},
			workload: workload,
		}
		e := newTestEngine(t, client, map[string]string{"ppv-class": "PerPodVertical"}, map[string]Recommender{"PerPodVertical": evRec})
		e.clock = subClk
		e.eventsWatching = true
		e.state[webID] = &PolicyState{policy: pol, workload: workload}

		e.handleControlMetricsUpdate(t.Context(), pb.ControlMetricsEvent_builder{
			Id:                        id,
			ControlMetrics:            cm,
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ppv": owned},
			ReadyReplicas:             new(int32(1)),
		}.Build())
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Added: pb.PolicyEventsAdded_builder{
					Id:     id,
					Events: []*pb.PodEvent{testOOMEvent("uid-1/app/oom/1", "web-0", subClk.Now().Add(-10*time.Minute))},
				}.Build(),
			}.Build(),
		})
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Synced:         pb.WatchEventsSynced_builder{}.Build(),
			}.Build(),
		})
		if len(client.pushed) != 1 || len(evRec.got["ppv"].events) != 1 {
			t.Fatalf("Initial sync pushed %d recs (events=%d), want 1 rec with 1 event", len(client.pushed), len(evRec.got["ppv"].events))
		}

		// Server reloads event_retention down to 5m and sends a retention-only WatchEventsResponse.
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(5 * time.Minute),
			}.Build(),
		})
		if len(client.pushed) != 2 {
			t.Fatalf("Pushed %d recs after retention-only expiry update, want 2", len(client.pushed))
		}
		if len(evRec.got["ppv"].events) != 0 {
			t.Errorf("Active events after shortened retention reload = %d, want 0", len(evRec.got["ppv"].events))
		}
	})
}
