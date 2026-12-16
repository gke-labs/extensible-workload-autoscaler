package harness

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

const bufConnSize = 1024 * 1024

// FakeXASServer runs an in-process gRPC pb.XASServerServer over bufconn,
// serving configured policies via ListPolicies and recording all
// IngestMetricsRequests sent by the SUT.
type FakeXASServer struct {
	grpcServer *grpc.Server
	conn       *grpc.ClientConn
	client     pb.XASServerClient

	mu       sync.Mutex
	policies map[policy.ID]*pb.Policy
	ingested []*pb.IngestMetricsRequest
	notifyCh chan struct{}
}

type fakeXASGRPCService struct {
	pb.UnimplementedXASServerServer
	parent *FakeXASServer
}

// NewFakeXASServer starts an in-process gRPC XASServer over bufconn and
// registers its cleanup with t.Cleanup.
func NewFakeXASServer(t *testing.T) *FakeXASServer {
	t.Helper()

	lis := bufconn.Listen(bufConnSize)
	s := &FakeXASServer{
		grpcServer: grpc.NewServer(),
		policies:   make(map[policy.ID]*pb.Policy),
		notifyCh:   make(chan struct{}, 1),
	}
	pb.RegisterXASServerServer(s.grpcServer, &fakeXASGRPCService{parent: s})

	go func() {
		_ = s.grpcServer.Serve(lis)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		s.grpcServer.Stop()
		t.Fatalf("Dialing in-process fake XASServer: %v", err)
	}
	s.conn = conn
	s.client = pb.NewXASServerClient(conn)

	t.Cleanup(func() {
		_ = s.conn.Close()
		s.grpcServer.Stop()
		_ = lis.Close()
	})
	return s
}

// Client returns a real gRPC client connected to the fake XASServer.
func (s *FakeXASServer) Client() pb.XASServerClient {
	return s.client
}

// SetPolicy adds or replaces a policy served by ListPolicies.
func (s *FakeXASServer) SetPolicy(pol *pb.Policy) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := policy.IDFromProto(pol.GetId())
	s.policies[id] = proto.CloneOf(pol)
}

// DeletePolicy removes a policy from ListPolicies.
func (s *FakeXASServer) DeletePolicy(id policy.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.policies, id)
}

// IngestedRequests returns a snapshot of all IngestMetricsRequests received.
func (s *FakeXASServer) IngestedRequests() []*pb.IngestMetricsRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*pb.IngestMetricsRequest, len(s.ingested))
	copy(out, s.ingested)
	return out
}

// WaitForIngest blocks until an IngestMetricsRequest satisfying match is
// received or timeout elapses.
func (s *FakeXASServer) WaitForIngest(timeout time.Duration, match func(*pb.IngestMetricsRequest) bool) (*pb.IngestMetricsRequest, error) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	for {
		s.mu.Lock()
		for _, req := range s.ingested {
			if match(req) {
				s.mu.Unlock()
				return req, nil
			}
		}
		received := len(s.ingested)
		s.mu.Unlock()

		select {
		case <-s.notifyCh:
		case <-deadline.C:
			return nil, fmt.Errorf("timed out after %s waiting for matching IngestMetricsRequest (received %d requests)", timeout, received)
		}
	}
}

// ListPolicies implements pb.XASServerServer.
func (g *fakeXASGRPCService) ListPolicies(_ context.Context, req *pb.ListPoliciesRequest) (*pb.ListPoliciesResponse, error) {
	s := g.parent
	s.mu.Lock()
	var pols []*pb.Policy
	for id, pol := range s.policies {
		if req.GetClusterName() != "" && id.Cluster != req.GetClusterName() {
			continue
		}
		pols = append(pols, proto.CloneOf(pol))
	}
	s.mu.Unlock()

	return pb.ListPoliciesResponse_builder{Policies: pols}.Build(), nil
}

// IngestMetrics implements pb.XASServerServer.
func (g *fakeXASGRPCService) IngestMetrics(_ context.Context, req *pb.IngestMetricsRequest) (*pb.IngestMetricsResponse, error) {
	s := g.parent
	s.mu.Lock()
	s.ingested = append(s.ingested, proto.CloneOf(req))
	s.mu.Unlock()

	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
	return pb.IngestMetricsResponse_builder{Success: new(true)}.Build(), nil
}
