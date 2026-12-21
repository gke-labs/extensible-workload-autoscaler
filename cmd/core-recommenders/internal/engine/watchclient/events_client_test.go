package watchclient

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"k8s.io/apimachinery/pkg/util/wait"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

type fakeWatchEventsServer struct {
	pb.UnimplementedXASServerServer
	attempts  atomic.Int32
	failUntil int32
	dropAfter int32
}

func (f *fakeWatchEventsServer) WatchEvents(_ *pb.WatchEventsRequest, stream grpc.ServerStreamingServer[pb.WatchEventsResponse]) error {
	attempt := f.attempts.Add(1)
	if attempt <= f.failUntil {
		return status.Error(codes.Unavailable, "server is not ready")
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}
	if err := stream.Send(pb.WatchEventsResponse_builder{
		Synced: pb.WatchEventsSynced_builder{}.Build(),
	}.Build()); err != nil {
		return err
	}
	if attempt == f.dropAfter {
		return status.Error(codes.Unavailable, "server restarting")
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func TestEventsClientBackoffAndSingleReset(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	fake := &fakeWatchEventsServer{
		failUntil: 3, // Reject first 3 attempts with Unavailable (Trailers-Only).
		dropAfter: 4, // Succeed on attempt 4, then drop to trigger reconnect + Reset.
	}
	srv := grpc.NewServer()
	pb.RegisterXASServerServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := NewEventsClient(conn, "c1")
	client.backoff = wait.Backoff{
		Duration: 20 * time.Millisecond,
		Factor:   2.0,
		Cap:      200 * time.Millisecond,
		Steps:    100,
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	ch := make(chan EventWatchMessage, 16)
	done := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(done)
		client.Run(ctx, ch)
	}()

	// Expect:
	// 1. First message is Synced from attempt 4 (no Reset sent during initial Unavailable failures!).
	// 2. Second message is a single Reset when attempt 4 drops.
	// 3. Third message is Synced from attempt 5.
	var got []EventWatchMessage
	for len(got) < 3 {
		select {
		case msg := <-ch:
			got = append(got, msg)
		case <-ctx.Done():
			t.Fatalf("Timed out waiting for 3 messages, got %d: %+v", len(got), got)
		}
	}
	elapsed := time.Since(start)
	cancel()
	<-done

	if got[0].Reset || got[0].Msg.WhichEvent() != pb.WatchEventsResponse_Synced_case {
		t.Errorf("Message 0 = %+v, want Synced without Reset", got[0])
	}
	if !got[1].Reset {
		t.Errorf("Message 1 = %+v, want Reset=true", got[1])
	}
	if got[2].Reset || got[2].Msg.WhichEvent() != pb.WatchEventsResponse_Synced_case {
		t.Errorf("Message 2 = %+v, want Synced after reconnect", got[2])
	}
	// Attempts 1-3 backed off exponentially (20ms + 40ms + 80ms = 140ms) + attempt 4
	// drop backed off (20ms) = >= 160ms (vs 80ms if backoff were constant 20ms).
	if elapsed < 120*time.Millisecond {
		t.Errorf("Elapsed = %v, want >= 120ms confirming exponential backoff on Unavailable rejections", elapsed)
	}
}
