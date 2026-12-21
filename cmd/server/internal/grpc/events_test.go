package grpc_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	servergrpc "github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
)

type blockingWatchEventsStream struct {
	grpc.ServerStreamingServer[pb.WatchEventsResponse]
	ctx        context.Context
	syncedSent chan struct{}
	blockFirst chan struct{}
	release    chan struct{}
	blocked    bool
}

func (s *blockingWatchEventsStream) Context() context.Context     { return s.ctx }
func (s *blockingWatchEventsStream) SendHeader(metadata.MD) error { return nil }
func (s *blockingWatchEventsStream) Send(msg *pb.WatchEventsResponse) error {
	if msg.WhichEvent() == pb.WatchEventsResponse_Synced_case {
		close(s.syncedSent)
		return nil
	}
	if !s.blocked {
		s.blocked = true
		close(s.blockFirst)
		<-s.release
	}
	return nil
}

func TestEventsGRPC(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	_, client, cleanup := setupGRPCServer(t, clk)
	defer cleanup()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	if _, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id:       id,
			Workload: pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("StatefulSet"), Name: new("web"), Namespace: new("prod")}.Build(),
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}

	makeOOM := func(evID, pod string, ts time.Time) *pb.PodEvent {
		return pb.PodEvent_builder{
			Id:        new(evID),
			Timestamp: timestamppb.New(ts),
			PodName:   new(pod),
			PodUid:    new("uid-" + pod),
			NodeName:  new("node-1"),
			OomKilled: pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(256 << 20)),
				ExitCode:                  new(int32(137)),
			}.Build(),
		}.Build()
	}

	ev1 := makeOOM("uid-0/app/oom/c1", "web-0", clk.Now().Add(-2*time.Minute))
	ev2 := makeOOM("uid-1/app/oom/c2", "web-1", clk.Now().Add(-1*time.Minute))
	ev3 := makeOOM("uid-2/app/oom/c3", "web-2", clk.Now())

	t.Run("ingest_validation_errors", func(t *testing.T) {
		tests := []struct {
			name string
			req  *pb.IngestEventsRequest
		}{
			{
				name: "missing_cluster_name",
				req:  pb.IngestEventsRequest_builder{}.Build(),
			},
			{
				name: "missing_policy_namespace",
				req: pb.IngestEventsRequest_builder{
					ClusterName: new("default"),
					PolicyEvents: []*pb.PolicyEventBatch{
						pb.PolicyEventBatch_builder{Name: new("web")}.Build(),
					},
				}.Build(),
			},
			{
				name: "missing_policy_name",
				req: pb.IngestEventsRequest_builder{
					ClusterName: new("default"),
					PolicyEvents: []*pb.PolicyEventBatch{
						pb.PolicyEventBatch_builder{Namespace: new("prod")}.Build(),
					},
				}.Build(),
			},
			{
				name: "invalid_pod_event",
				req: pb.IngestEventsRequest_builder{
					ClusterName: new("default"),
					PolicyEvents: []*pb.PolicyEventBatch{
						pb.PolicyEventBatch_builder{
							Namespace: new("prod"),
							Name:      new("web"),
							Events: []*pb.PodEvent{
								pb.PodEvent_builder{Id: new("only-id")}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				_, err := client.IngestEvents(ctx, tc.req)
				if got := status.Code(err); got != codes.InvalidArgument {
					t.Errorf("IngestEvents() code = %v (err=%v), want InvalidArgument", got, err)
				}
			})
		}
	})

	t.Run("list_and_watch_validation_and_not_found", func(t *testing.T) {
		if _, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{}.Build()); status.Code(err) != codes.InvalidArgument {
			t.Errorf("ListEvents(empty) code = %v, want InvalidArgument", status.Code(err))
		}
		if _, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{Id: id, PageSize: new(int32(-1))}.Build()); status.Code(err) != codes.InvalidArgument {
			t.Errorf("ListEvents(negative page_size) code = %v, want InvalidArgument", status.Code(err))
		}
		if _, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{Id: id, PageToken: new("not-base64!")}.Build()); status.Code(err) != codes.InvalidArgument {
			t.Errorf("ListEvents(bad token) code = %v, want InvalidArgument", status.Code(err))
		}
		unknownID := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("missing")}.Build()
		if _, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{Id: unknownID}.Build()); status.Code(err) != codes.NotFound {
			t.Errorf("ListEvents(unknown) code = %v, want NotFound", status.Code(err))
		}
		if _, err := client.IngestEvents(ctx, pb.IngestEventsRequest_builder{
			ClusterName: new("default"),
			PolicyEvents: []*pb.PolicyEventBatch{
				pb.PolicyEventBatch_builder{Namespace: new("prod"), Name: new("missing"), Events: []*pb.PodEvent{ev1}}.Build(),
			},
		}.Build()); status.Code(err) != codes.NotFound {
			t.Errorf("IngestEvents(unknown) code = %v, want NotFound", status.Code(err))
		}
		badWatch, err := client.WatchEvents(ctx, pb.WatchEventsRequest_builder{}.Build())
		if err == nil {
			_, err = badWatch.Recv()
		}
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("WatchEvents(empty cluster) code = %v, want InvalidArgument", status.Code(err))
		}
	})

	t.Run("list_pagination_and_watch_diff_stream", func(t *testing.T) {
		// Seed ev1 before opening WatchEvents so initial sync has 1 event.
		resp, err := client.IngestEvents(ctx, pb.IngestEventsRequest_builder{
			ClusterName: new("default"),
			PolicyEvents: []*pb.PolicyEventBatch{
				pb.PolicyEventBatch_builder{Namespace: new("prod"), Name: new("web"), Events: []*pb.PodEvent{ev1}}.Build(),
			},
		}.Build())
		if err != nil || resp.GetAccepted() != 1 {
			t.Fatalf("IngestEvents(ev1) = (%v, %v), want accepted=1", resp, err)
		}

		stream, err := client.WatchEvents(ctx, pb.WatchEventsRequest_builder{
			ClusterName: new("default"),
		}.Build())
		if err != nil {
			t.Fatalf("WatchEvents() error = %v", err)
		}
		if _, err := stream.Header(); err != nil {
			t.Fatalf("stream.Header() error = %v", err)
		}

		// Initial snapshot chunk + Synced marker.
		initChunk, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv(initial) error = %v", err)
		}
		if initChunk.GetEventRetention().AsDuration() != store.DefaultEventRetention {
			t.Errorf("Initial EventRetention = %v, want %v", initChunk.GetEventRetention().AsDuration(), store.DefaultEventRetention)
		}
		if diff := cmp.Diff([]*pb.PodEvent{ev1}, initChunk.GetAdded().GetEvents(), protocmp.Transform()); diff != "" {
			t.Errorf("Initial WatchEvents Added mismatch (-want +got):\n%s", diff)
		}
		synced, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv(synced) error = %v", err)
		}
		if synced.WhichEvent() != pb.WatchEventsResponse_Synced_case {
			t.Fatalf("Second WatchEvents message = %v, want Synced", synced.WhichEvent())
		}

		// Ingest duplicate ev1 + new ev2 and ev3: only ev2 and ev3 are accepted and streamed as delta!
		resp2, err := client.IngestEvents(ctx, pb.IngestEventsRequest_builder{
			ClusterName: new("default"),
			PolicyEvents: []*pb.PolicyEventBatch{
				pb.PolicyEventBatch_builder{Namespace: new("prod"), Name: new("web"), Events: []*pb.PodEvent{ev1, ev3, ev2}}.Build(),
			},
		}.Build())
		if err != nil || resp2.GetAccepted() != 2 {
			t.Fatalf("IngestEvents(ev1+ev2+ev3) = (%v, %v), want accepted=2", resp2, err)
		}

		delta, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv(delta) error = %v", err)
		}
		if diff := cmp.Diff([]*pb.PodEvent{ev2, ev3}, delta.GetAdded().GetEvents(), protocmp.Transform()); diff != "" {
			t.Errorf("Live WatchEvents delta mismatch (-want +got):\n%s", diff)
		}

		// ListEvents paginates across all 3 events deterministically.
		page1, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{Id: id, PageSize: new(int32(2))}.Build())
		if err != nil {
			t.Fatalf("ListEvents(page1) error = %v", err)
		}
		if diff := cmp.Diff([]*pb.PodEvent{ev1, ev2}, page1.GetEvents(), protocmp.Transform()); diff != "" {
			t.Errorf("ListEvents(page1) mismatch (-want +got):\n%s", diff)
		}
		if page1.GetNextPageToken() == "" {
			t.Fatalf("ListEvents(page1) next_page_token is empty, want non-empty")
		}
		if page1.GetEventRetention().AsDuration() != store.DefaultEventRetention {
			t.Errorf("ListEvents(page1) EventRetention = %v, want %v", page1.GetEventRetention().AsDuration(), store.DefaultEventRetention)
		}

		// Page token bound to policy cannot be reused for another policy.
		otherID := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("other")}.Build()
		if _, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{Id: otherID, PageToken: new(page1.GetNextPageToken())}.Build()); status.Code(err) != codes.InvalidArgument {
			t.Errorf("ListEvents(wrong policy token) code = %v, want InvalidArgument", status.Code(err))
		}

		page2, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{Id: id, PageSize: new(int32(2)), PageToken: new(page1.GetNextPageToken())}.Build())
		if err != nil {
			t.Fatalf("ListEvents(page2) error = %v", err)
		}
		if diff := cmp.Diff([]*pb.PodEvent{ev3}, page2.GetEvents(), protocmp.Transform()); diff != "" {
			t.Errorf("ListEvents(page2) mismatch (-want +got):\n%s", diff)
		}
		if page2.GetNextPageToken() != "" {
			t.Errorf("ListEvents(page2) next_page_token = %q, want empty", page2.GetNextPageToken())
		}

		// Exact page_size boundary (len == page_size) yields empty next_page_token.
		exactPage, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{Id: id, PageSize: new(int32(3))}.Build())
		if err != nil {
			t.Fatalf("ListEvents(exact page_size) error = %v", err)
		}
		if len(exactPage.GetEvents()) != 3 || exactPage.GetNextPageToken() != "" {
			t.Errorf("ListEvents(exact page_size) len=%d next_page_token=%q, want 3 and empty", len(exactPage.GetEvents()), exactPage.GetNextPageToken())
		}

		// Cursor event superseded mid-pagination advances cleanly to remaining events.
		ev2Newer := makeOOM("uid-1/app/oom/c2-newer", "web-1", clk.Now().Add(time.Minute))
		if _, err := client.IngestEvents(ctx, pb.IngestEventsRequest_builder{
			ClusterName: new("default"),
			PolicyEvents: []*pb.PolicyEventBatch{
				pb.PolicyEventBatch_builder{Namespace: new("prod"), Name: new("web"), Events: []*pb.PodEvent{ev2Newer}}.Build(),
			},
		}.Build()); err != nil {
			t.Fatalf("IngestEvents(ev2Newer) error = %v", err)
		}
		// Consume ev2Newer delta from open watch stream so stream stays aligned.
		if _, err := stream.Recv(); err != nil {
			t.Fatalf("stream.Recv(ev2Newer) error = %v", err)
		}
		afterSupersede, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{
			Id:        id,
			PageSize:  new(int32(10)),
			PageToken: new(page1.GetNextPageToken()),
		}.Build())
		if err != nil {
			t.Fatalf("ListEvents(after supersede) error = %v", err)
		}
		if diff := cmp.Diff([]*pb.PodEvent{ev3, ev2Newer}, afterSupersede.GetEvents(), protocmp.Transform()); diff != "" {
			t.Errorf("ListEvents(after supersede) mismatch (-want +got):\n%s", diff)
		}

		// Malformed cursors (empty EventID / empty PodName / ListPolicies cursor / invalid Nanos) are rejected.
		for _, rawCursor := range []string{
			`{"c":"default","ns":"prod","n":"web"}`,
			`{"c":"default","ns":"prod","n":"web","s":100,"ns_t":0,"id":"x"}`,
			`{"c":"default","ns":"prod","n":"web","s":100,"ns_t":1000000000,"id":"x","p":"web-0"}`,
			`{"c":"default","ns":"prod","n":"web","s":100,"ns_t":-1,"id":"x","p":"web-0"}`,
		} {
			tok := base64.URLEncoding.EncodeToString([]byte(rawCursor))
			if _, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{Id: id, PageToken: new(tok)}.Build()); status.Code(err) != codes.InvalidArgument {
				t.Errorf("ListEvents(bad cursor %s) code = %v, want InvalidArgument", rawCursor, status.Code(err))
			}
		}

		// Deleting policy streams PolicyDeleted on WatchEvents.
		if _, err := client.DeletePolicy(ctx, pb.DeletePolicyRequest_builder{Id: id}.Build()); err != nil {
			t.Fatalf("DeletePolicy() error = %v", err)
		}
		delMsg, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv(policy_deleted) error = %v", err)
		}
		if delMsg.WhichEvent() != pb.WatchEventsResponse_PolicyDeleted_case {
			t.Fatalf("WatchEvents after DeletePolicy = %v, want PolicyDeleted", delMsg.WhichEvent())
		}
		if diff := cmp.Diff(id, delMsg.GetPolicyDeleted(), protocmp.Transform()); diff != "" {
			t.Errorf("WatchEvents PolicyDeleted ID mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("slow_watch_subscriber_returns_resource_exhausted", func(t *testing.T) {
		slowStore := store.NewMemoryStoreWithClock(clk)
		srv := servergrpc.NewServer(slowStore, clk)

		slowPolID := pb.PolicyId_builder{ClusterName: new("slow-cluster"), Namespace: new("prod"), Name: new("storm")}.Build()
		if _, err := slowStore.CreatePolicy("slow-cluster", pb.Policy_builder{Id: slowPolID}.Build()); err != nil {
			t.Fatalf("CreatePolicy() error = %v", err)
		}

		fakeStream := &blockingWatchEventsStream{
			ctx:        ctx,
			syncedSent: make(chan struct{}),
			blockFirst: make(chan struct{}),
			release:    make(chan struct{}),
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- srv.WatchEvents(pb.WatchEventsRequest_builder{ClusterName: new("slow-cluster")}.Build(), fakeStream)
		}()
		<-fakeStream.syncedSent

		ingestOne := func(i int) {
			t.Helper()
			ev := makeOOM(fmt.Sprintf("storm-%d", i), fmt.Sprintf("pod-%d", i), clk.Now().Add(time.Duration(i)*time.Millisecond))
			if _, err := slowStore.AddEvents(pb.IngestEventsRequest_builder{
				ClusterName: new("slow-cluster"),
				PolicyEvents: []*pb.PolicyEventBatch{
					pb.PolicyEventBatch_builder{Namespace: new("prod"), Name: new("storm"), Events: []*pb.PodEvent{ev}}.Build(),
				},
			}.Build()); err != nil {
				t.Fatalf("AddEvents(%d) error = %v", i, err)
			}
		}

		// First live event blocks inside Send; the next 1,001 events overflow
		// eventWatcherChanCapacity (1,000) and close the subscriber channel.
		ingestOne(0)
		<-fakeStream.blockFirst
		for i := 1; i <= 1001; i++ {
			ingestOne(i)
		}
		close(fakeStream.release)

		if got := status.Code(<-errCh); got != codes.ResourceExhausted {
			t.Errorf("Slow WatchEvents terminal code = %v, want ResourceExhausted", got)
		}
	})

	t.Run("list_pagination_terminates_when_distinct_slots_share_timestamp_and_id", func(t *testing.T) {
		tieID := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("tied")}.Build()
		if _, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
			Policy: pb.Policy_builder{Id: tieID}.Build(),
		}.Build()); err != nil {
			t.Fatalf("CreatePolicy(tied) error = %v", err)
		}
		sameTS := clk.Now().Add(-time.Minute)
		tiedEvents := []*pb.PodEvent{
			makeOOM("shared-id", "pod-c", sameTS),
			makeOOM("shared-id", "pod-a", sameTS),
			makeOOM("shared-id", "pod-b", sameTS),
		}
		if _, err := client.IngestEvents(ctx, pb.IngestEventsRequest_builder{
			ClusterName: new("default"),
			PolicyEvents: []*pb.PolicyEventBatch{
				pb.PolicyEventBatch_builder{Namespace: new("prod"), Name: new("tied"), Events: tiedEvents}.Build(),
			},
		}.Build()); err != nil {
			t.Fatalf("IngestEvents(tied) error = %v", err)
		}

		var gotPods []string
		var token string
		for pageNum := range 10 {
			resp, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{
				Id:        tieID,
				PageSize:  new(int32(1)),
				PageToken: new(token),
			}.Build())
			if err != nil {
				t.Fatalf("ListEvents(page %d) error = %v", pageNum, err)
			}
			for _, ev := range resp.GetEvents() {
				gotPods = append(gotPods, ev.GetPodName())
			}
			token = resp.GetNextPageToken()
			if token == "" {
				break
			}
		}
		if token != "" {
			t.Fatalf("ListEvents() did not terminate after 10 pages, remaining token = %q", token)
		}
		if diff := cmp.Diff([]string{"pod-a", "pod-b", "pod-c"}, gotPods); diff != "" {
			t.Errorf("Paginated pod names mismatch (-want +got):\n%s", diff)
		}
	})
}

type dynamicRetentionCfg struct {
	eventRet time.Duration
}

func (d *dynamicRetentionCfg) OrphanRetention() time.Duration { return store.DefaultOrphanRetention }
func (d *dynamicRetentionCfg) HistogramIdleRetention() time.Duration {
	return store.DefaultHistogramIdleRetention
}
func (d *dynamicRetentionCfg) EventRetention() time.Duration { return d.eventRet }

type captureWatchEventsStream struct {
	grpc.ServerStreamingServer[pb.WatchEventsResponse]
	ctx  context.Context
	msgs chan *pb.WatchEventsResponse
}

func (s *captureWatchEventsStream) Context() context.Context     { return s.ctx }
func (s *captureWatchEventsStream) SendHeader(metadata.MD) error { return nil }
func (s *captureWatchEventsStream) Send(msg *pb.WatchEventsResponse) error {
	s.msgs <- msg
	return nil
}

func TestWatchEventsStreamsReloadedRetention(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	retCfg := &dynamicRetentionCfg{eventRet: time.Hour}
	mem := store.NewMemoryStoreWithClock(clk, store.WithRetentionConfig(retCfg))
	srv := servergrpc.NewServer(mem, clk)

	streamCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	capture := &captureWatchEventsStream{ctx: streamCtx, msgs: make(chan *pb.WatchEventsResponse, 4)}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.WatchEvents(pb.WatchEventsRequest_builder{ClusterName: new("default")}.Build(), capture)
	}()

	initMsg := <-capture.msgs
	if initMsg.WhichEvent() != pb.WatchEventsResponse_Synced_case || initMsg.GetEventRetention().AsDuration() != time.Hour {
		t.Fatalf("Initial WatchEvents message = %v, want Synced with 1h retention", initMsg)
	}

	retCfg.eventRet = 3 * time.Minute
	mem.CalculateAll()

	updateMsg := <-capture.msgs
	if updateMsg.WhichEvent() != pb.WatchEventsResponse_Event_not_set_case {
		t.Errorf("Reloaded retention WatchEvents oneof = %v, want unset", updateMsg.WhichEvent())
	}
	if got := updateMsg.GetEventRetention().AsDuration(); got != 3*time.Minute {
		t.Errorf("Reloaded event_retention = %v, want 3m", got)
	}

	cancel()
	<-errCh
}
