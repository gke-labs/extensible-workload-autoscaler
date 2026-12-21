package cli

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/conn"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podevent"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

type fakePolicyEntry struct {
	policy         *pb.Policy
	workload       *pb.Workload
	controlMetrics *pb.GetControlMetricsResponse
	recommendation *pb.ArbitratedRecommendation
	events         []*pb.PodEvent
}

// fakeXASServer is a realistic in-memory XASServer gRPC implementation matching
// the real server's validation contracts over bufconn.
type fakeXASServer struct {
	pb.UnimplementedXASServerServer

	mu               sync.Mutex
	ready            atomic.Bool
	eventRetention   time.Duration
	maxPageSize      int
	policies         map[policy.ID]*fakePolicyEntry
	eventWatchers    map[chan *pb.WatchEventsResponse]struct{}
	eventWatchSynced chan struct{}
	cmWatchers       map[chan *pb.ControlMetricsEvent]struct{}
	recWatchers      map[chan *pb.ArbitratedRecommendationsEvent]struct{}
}

func newFakeXASServer() *fakeXASServer {
	s := &fakeXASServer{
		eventRetention:   24 * time.Hour,
		policies:         make(map[policy.ID]*fakePolicyEntry),
		eventWatchers:    make(map[chan *pb.WatchEventsResponse]struct{}),
		eventWatchSynced: make(chan struct{}, 8),
		cmWatchers:       make(map[chan *pb.ControlMetricsEvent]struct{}),
		recWatchers:      make(map[chan *pb.ArbitratedRecommendationsEvent]struct{}),
	}
	s.ready.Store(true)
	return s
}

func (s *fakeXASServer) checkReady() error {
	if !s.ready.Load() {
		return status.Error(codes.Unavailable, "server is not ready")
	}
	return nil
}

func (s *fakeXASServer) putPolicy(entry *fakePolicyEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := policy.IDFromProto(entry.policy.GetId())
	s.policies[id] = entry
}

func (s *fakeXASServer) addLiveEvent(id *pb.PolicyId, ev *pb.PodEvent) {
	s.mu.Lock()
	key := policy.IDFromProto(id)
	if entry, ok := s.policies[key]; ok {
		entry.events = append(entry.events, ev)
	}
	msg := pb.WatchEventsResponse_builder{
		EventRetention: durationpb.New(s.eventRetention),
		Added: pb.PolicyEventsAdded_builder{
			Id:     id,
			Events: []*pb.PodEvent{ev},
		}.Build(),
	}.Build()
	for ch := range s.eventWatchers {
		ch <- msg
	}
	s.mu.Unlock()
}

func (s *fakeXASServer) deletePolicy(id *pb.PolicyId) {
	s.mu.Lock()
	delete(s.policies, policy.IDFromProto(id))
	msg := pb.WatchEventsResponse_builder{
		EventRetention: durationpb.New(s.eventRetention),
		PolicyDeleted:  id,
	}.Build()
	for ch := range s.eventWatchers {
		ch <- msg
	}
	s.mu.Unlock()
}

func (s *fakeXASServer) GetPolicy(_ context.Context, req *pb.GetPolicyRequest) (*pb.Policy, error) {
	if err := s.checkReady(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.policies[policy.IDFromProto(req.GetId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "policy not found")
	}
	return e.policy, nil
}

func (s *fakeXASServer) ListPolicies(_ context.Context, req *pb.ListPoliciesRequest) (*pb.ListPoliciesResponse, error) {
	if err := s.checkReady(); err != nil {
		return nil, err
	}
	if req.GetClusterName() == "" {
		return nil, status.Error(codes.InvalidArgument, "cluster_name is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*pb.Policy
	for key, e := range s.policies {
		if key.Cluster != req.GetClusterName() {
			continue
		}
		list = append(list, e.policy)
	}
	slices.SortFunc(list, func(a, b *pb.Policy) int {
		return cmp.Or(
			cmp.Compare(a.GetId().GetClusterName(), b.GetId().GetClusterName()),
			cmp.Compare(a.GetId().GetNamespace(), b.GetId().GetNamespace()),
			cmp.Compare(a.GetId().GetName(), b.GetId().GetName()),
		)
	})
	start := 0
	if tok := req.GetPageToken(); tok != "" {
		n, err := strconv.Atoi(tok)
		if err != nil || n < 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid page_token")
		}
		start = min(n, len(list))
	}
	size := int(req.GetPageSize())
	if size <= 0 {
		size = 100
	}
	if s.maxPageSize > 0 && size > s.maxPageSize {
		size = s.maxPageSize
	}
	end := min(start+size, len(list))
	var next string
	if end < len(list) {
		next = strconv.Itoa(end)
	}
	return pb.ListPoliciesResponse_builder{
		Policies:      list[start:end],
		NextPageToken: new(next),
	}.Build(), nil
}

func (s *fakeXASServer) GetWorkload(_ context.Context, req *pb.GetWorkloadRequest) (*pb.Workload, error) {
	if err := s.checkReady(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.policies[policy.IDFromProto(req.GetId())]
	if !ok || e.workload == nil {
		return nil, status.Error(codes.NotFound, "workload not found")
	}
	return e.workload, nil
}

func (s *fakeXASServer) GetControlMetrics(_ context.Context, req *pb.GetControlMetricsRequest) (*pb.GetControlMetricsResponse, error) {
	if err := s.checkReady(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.policies[policy.IDFromProto(req.GetId())]
	if !ok || e.controlMetrics == nil {
		return nil, status.Error(codes.NotFound, "control metrics not found")
	}
	return e.controlMetrics, nil
}

func (s *fakeXASServer) GetArbitratedRecommendation(_ context.Context, req *pb.GetArbitratedRecommendationRequest) (*pb.ArbitratedRecommendation, error) {
	if err := s.checkReady(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.policies[policy.IDFromProto(req.GetId())]
	if !ok || e.recommendation == nil {
		return nil, status.Error(codes.NotFound, "recommendation not found")
	}
	return e.recommendation, nil
}

func (s *fakeXASServer) ListEvents(_ context.Context, req *pb.ListEventsRequest) (*pb.ListEventsResponse, error) {
	if err := s.checkReady(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.policies[policy.IDFromProto(req.GetId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "policy not found")
	}
	events := slices.Clone(e.events)
	podevent.Sort(events)
	start := 0
	if tok := req.GetPageToken(); tok != "" {
		n, err := strconv.Atoi(tok)
		if err != nil || n < 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid page_token")
		}
		start = min(n, len(events))
	}
	size := int(req.GetPageSize())
	if size <= 0 {
		size = 100
	}
	if s.maxPageSize > 0 && size > s.maxPageSize {
		size = s.maxPageSize
	}
	end := min(start+size, len(events))
	var next string
	if end < len(events) {
		next = strconv.Itoa(end)
	}
	return pb.ListEventsResponse_builder{
		Events:         events[start:end],
		EventRetention: durationpb.New(s.eventRetention),
		NextPageToken:  new(next),
	}.Build(), nil
}

func (s *fakeXASServer) sortedPolicyKeysLocked(clusterName string) []policy.ID {
	var keys []policy.ID
	for key := range s.policies {
		if key.Cluster == clusterName {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(a, b policy.ID) int {
		return cmp.Or(
			cmp.Compare(a.Cluster, b.Cluster),
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.Name, b.Name),
		)
	})
	return keys
}

func (s *fakeXASServer) WatchEvents(req *pb.WatchEventsRequest, stream grpc.ServerStreamingServer[pb.WatchEventsResponse]) error {
	if err := s.checkReady(); err != nil {
		return err
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}
	ch := make(chan *pb.WatchEventsResponse, 64)
	s.mu.Lock()
	s.eventWatchers[ch] = struct{}{}
	var initial []*pb.WatchEventsResponse
	for _, key := range s.sortedPolicyKeysLocked(req.GetClusterName()) {
		e := s.policies[key]
		if len(e.events) == 0 {
			continue
		}
		initial = append(initial, pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(s.eventRetention),
			Added: pb.PolicyEventsAdded_builder{
				Id:     key.Proto(),
				Events: slices.Clone(e.events),
			}.Build(),
		}.Build())
	}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.eventWatchers, ch)
		s.mu.Unlock()
	}()

	for _, msg := range initial {
		if err := stream.Send(msg); err != nil {
			return err
		}
	}
	if err := stream.Send(pb.WatchEventsResponse_builder{
		EventRetention: durationpb.New(s.eventRetention),
		Synced:         pb.WatchEventsSynced_builder{}.Build(),
	}.Build()); err != nil {
		return err
	}
	select {
	case s.eventWatchSynced <- struct{}{}:
	default:
	}
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case msg := <-ch:
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

func (s *fakeXASServer) WatchControlMetrics(req *pb.WatchControlMetricsRequest, stream grpc.ServerStreamingServer[pb.ControlMetricsEvent]) error {
	if err := s.checkReady(); err != nil {
		return err
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}
	ch := make(chan *pb.ControlMetricsEvent, 32)
	s.mu.Lock()
	s.cmWatchers[ch] = struct{}{}
	var initial []*pb.ControlMetricsEvent
	for _, key := range s.sortedPolicyKeysLocked(req.GetClusterName()) {
		e := s.policies[key]
		if e.controlMetrics == nil {
			continue
		}
		initial = append(initial, pb.ControlMetricsEvent_builder{
			Id:                        key.Proto(),
			ControlMetrics:            e.controlMetrics.GetControlMetrics(),
			RecommenderControlMetrics: e.controlMetrics.GetRecommenderControlMetrics(),
			ReadyReplicas:             new(e.controlMetrics.GetReadyReplicas()),
		}.Build())
	}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.cmWatchers, ch)
		s.mu.Unlock()
	}()

	for _, msg := range initial {
		if err := stream.Send(msg); err != nil {
			return err
		}
	}
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case msg := <-ch:
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

func (s *fakeXASServer) WatchArbitratedRecommendations(req *pb.WatchArbitratedRecommendationsRequest, stream grpc.ServerStreamingServer[pb.ArbitratedRecommendationsEvent]) error {
	if err := s.checkReady(); err != nil {
		return err
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}
	ch := make(chan *pb.ArbitratedRecommendationsEvent, 32)
	s.mu.Lock()
	s.recWatchers[ch] = struct{}{}
	var initial []*pb.ArbitratedRecommendationsEvent
	for _, key := range s.sortedPolicyKeysLocked(req.GetClusterName()) {
		e := s.policies[key]
		if e.recommendation == nil {
			continue
		}
		initial = append(initial, pb.ArbitratedRecommendationsEvent_builder{
			Id:             key.Proto(),
			Recommendation: e.recommendation.GetRecommendation(),
			Explanation:    e.recommendation.GetExplanation(),
			MetricStatuses: e.recommendation.GetMetricStatuses(),
		}.Build())
	}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.recWatchers, ch)
		s.mu.Unlock()
	}()

	for _, msg := range initial {
		if err := stream.Send(msg); err != nil {
			return err
		}
	}
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case msg := <-ch:
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

func (s *fakeXASServer) dumpPolicyJSON(entry *fakePolicyEntry) ([]byte, error) {
	opts := protojson.MarshalOptions{UseProtoNames: true}
	polBytes, err := opts.Marshal(entry.policy)
	if err != nil {
		return nil, err
	}
	evRaw := make([]json.RawMessage, 0, len(entry.events))
	for _, ev := range entry.events {
		b, err := opts.Marshal(ev)
		if err != nil {
			return nil, err
		}
		evRaw = append(evRaw, b)
	}
	return json.MarshalIndent(struct {
		Policy json.RawMessage   `json:"Policy"`
		Events []json.RawMessage `json:"Events"`
	}{
		Policy: polBytes,
		Events: evRaw,
	}, "", "  ")
}

type fakeCRDClient struct {
	mu      sync.Mutex
	items   map[string]*xasv1.ScalingPolicy // key: ns/name
	listErr error
	getErr  error
}

func newFakeCRDClient() *fakeCRDClient {
	return &fakeCRDClient{items: make(map[string]*xasv1.ScalingPolicy)}
}

func (c *fakeCRDClient) put(sp *xasv1.ScalingPolicy) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items[sp.Namespace+"/"+sp.Name] = sp.DeepCopy()
}

func (c *fakeCRDClient) GetScalingPolicy(_ context.Context, namespace, name string) (*xasv1.ScalingPolicy, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.getErr != nil {
		return nil, c.getErr
	}
	sp, ok := c.items[namespace+"/"+name]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: "xas.gke.io", Resource: "scalingpolicies"}, name)
	}
	return sp.DeepCopy(), nil
}

func (c *fakeCRDClient) ListScalingPolicies(_ context.Context, namespace string) ([]xasv1.ScalingPolicy, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.listErr != nil {
		return nil, c.listErr
	}
	var out []xasv1.ScalingPolicy
	for _, sp := range c.items {
		if namespace != "" && sp.Namespace != namespace {
			continue
		}
		out = append(out, *sp.DeepCopy())
	}
	return out, nil
}

type cancelingCRDClient struct {
	cancel context.CancelFunc
}

func (c cancelingCRDClient) GetScalingPolicy(ctx context.Context, _, _ string) (*xasv1.ScalingPolicy, error) {
	c.cancel()
	return nil, ctx.Err()
}

func (c cancelingCRDClient) ListScalingPolicies(ctx context.Context, _ string) ([]xasv1.ScalingPolicy, error) {
	c.cancel()
	return nil, ctx.Err()
}

type syncBuffer struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	notify chan struct{}
}

func newSyncBuffer() *syncBuffer {
	return &syncBuffer{notify: make(chan struct{}, 1)}
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	n, err := b.buf.Write(p)
	b.mu.Unlock()
	select {
	case b.notify <- struct{}{}:
	default:
	}
	return n, err
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) waitContains(t *testing.T, substr string) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		if strings.Contains(b.String(), substr) {
			return
		}
		select {
		case <-b.notify:
		case <-deadline.C:
			t.Fatalf("Timed out waiting for output containing %q; got:\n%s", substr, b.String())
		}
	}
}

type testHarness struct {
	clk       *clock.FakeClock
	srv       *fakeXASServer
	crd       *fakeCRDClient
	httpReady atomic.Bool
	grpcConn  *grpc.ClientConn
	httpSrv   *httptest.Server
	defaultNS string
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	fakeSrv := newFakeXASServer()
	fakeCRD := newFakeCRDClient()

	h := &testHarness{
		clk:       clk,
		srv:       fakeSrv,
		crd:       fakeCRD,
		defaultNS: "prod",
	}
	h.httpReady.Store(true)

	lis := bufconn.Listen(2 * 1024 * 1024)
	grpcSrv := grpc.NewServer()
	pb.RegisterXASServerServer(grpcSrv, fakeSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	cc, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	h.grpcConn = cc

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !h.httpReady.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/storez", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		cl, ns, name := q.Get("cluster"), q.Get("namespace"), q.Get("name")
		fakeSrv.mu.Lock()
		defer fakeSrv.mu.Unlock()
		if cl == "" && ns == "" && name == "" {
			all := make(map[string]json.RawMessage, len(fakeSrv.policies))
			for key, entry := range fakeSrv.policies {
				b, err := fakeSrv.dumpPolicyJSON(entry)
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				all[key.String()] = b
			}
			out, _ := json.MarshalIndent(all, "", "  ")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(out)
			return
		}
		if ns == "" || name == "" {
			http.Error(w, "namespace and name required", http.StatusBadRequest)
			return
		}
		if cl == "" {
			cl = "default"
		}
		entry, ok := fakeSrv.policies[policy.ID{Cluster: cl, Namespace: ns, Name: name}]
		if !ok {
			http.Error(w, "policy not found", http.StatusNotFound)
			return
		}
		b, err := fakeSrv.dumpPolicyJSON(entry)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
	h.httpSrv = httptest.NewServer(mux)
	t.Cleanup(h.httpSrv.Close)

	return h
}

func (h *testHarness) factory(out, errOut *syncBuffer) *Factory {
	return &Factory{
		DialGRPC: func(context.Context, conn.Options) (*conn.Session, error) {
			return &conn.Session{
				GRPCClient: pb.NewXASServerClient(h.grpcConn),
				Target:     "bufnet",
			}, nil
		},
		DialHTTP: func(context.Context, conn.Options, bool) (*conn.Session, error) {
			return &conn.Session{
				HTTPBaseURL: h.httpSrv.URL,
				HTTPClient:  h.httpSrv.Client(),
				Target:      h.httpSrv.URL,
			}, nil
		},
		DialBoth: func(context.Context, conn.Options, bool) (*conn.Session, error) {
			return &conn.Session{
				GRPCClient:  pb.NewXASServerClient(h.grpcConn),
				HTTPBaseURL: h.httpSrv.URL,
				HTTPClient:  h.httpSrv.Client(),
				Target:      "pod xas-system/xas-server-0",
				PodReady:    new(h.httpReady.Load()),
			}, nil
		},
		PortForwardHTTP: func(_ context.Context, opts conn.Options, _ int) (*conn.Session, error) {
			if opts.HTTPAddr != "" {
				return &conn.Session{
					HTTPBaseURL: opts.HTTPAddr,
					HTTPClient:  h.httpSrv.Client(),
					Target:      opts.HTTPAddr,
				}, nil
			}
			sess := &conn.Session{
				HTTPBaseURL: h.httpSrv.URL,
				HTTPClient:  h.httpSrv.Client(),
				Target:      "pod xas-system/xas-server-0",
			}
			sess.SetTunnelMonitor(make(chan struct{}), nil)
			return sess, nil
		},
		OpenCRDClient: func(opts conn.Options) (conn.CRDClient, error) {
			if opts.Addr != "" {
				return nil, nil
			}
			return h.crd, nil
		},
		DefaultNamespace: func(conn.Options) string { return h.defaultNS },
		Clock:            h.clk,
		Out:              out,
		ErrOut:           errOut,
	}
}

func (h *testHarness) runWithWriters(ctx context.Context, out, errOut *syncBuffer, args ...string) error {
	cmd := NewRootCommand(h.factory(out, errOut))
	cmd.SetArgs(args)
	return cmd.ExecuteContext(ctx)
}

func (h *testHarness) run(ctx context.Context, args ...string) (string, string, error) {
	out, errOut := newSyncBuffer(), newSyncBuffer()
	err := h.runWithWriters(ctx, out, errOut, args...)
	return out.String(), errOut.String(), err
}

func (h *testHarness) seedWebPolicy() *pb.PolicyId {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	pol := pb.Policy_builder{
		Id: id,
		Workload: pb.WorkloadRef_builder{
			Group:     new("apps"),
			Version:   new("v1"),
			Kind:      new("StatefulSet"),
			Name:      new("web"),
			Namespace: new("prod"),
		}.Build(),
		MinReplicas: new(int32(1)),
		MaxReplicas: new(int32(10)),
		Selector:    new("app=web"),
		Etag:        new("etag-1234567890abcdef"),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:     new("cpu"),
				Provider: new("core-node"),
				Scope:    new(""),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new("xas.dev/pod")}.Build(),
					},
				}.Build(),
			}.Build(),
		},
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{
				Name:        new("lin"),
				Recommender: new("linear"),
				Type:        new("Linear"),
				Mode:        new("Active"),
				Params:      map[string]string{"target": "0.7"},
			}.Build(),
			pb.RecommenderDefinition_builder{
				Name:        new("ppv"),
				Recommender: new("perpodvertical"),
				Type:        new("PerPodVertical"),
				Mode:        new("Active"),
			}.Build(),
		},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"ppv": pb.MetricDefinitionList_builder{
				Definitions: []*pb.MetricDefinition{
					pb.MetricDefinition_builder{
						Name:  new("memory"),
						Owner: new("ppv"),
					}.Build(),
				},
			}.Build(),
		},
	}.Build()

	minRep := int32(1)
	crd := &xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "web",
			Namespace:         "prod",
			Generation:        4,
			CreationTimestamp: metav1.NewTime(h.clk.Now().Add(-2 * time.Hour)),
		},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{
				APIVersion: "apps/v1",
				Kind:       "StatefulSet",
				Name:       "web",
			},
			Horizontal: &xasv1.HorizontalScaling{
				MinReplicas: &minRep,
				MaxReplicas: 10,
			},
			Vertical: &xasv1.VerticalScaling{
				ActuationPolicy: &xasv1.ActuationPolicy{InPlaceFallback: "EvictOnFailure"},
			},
			Metrics: []xasv1.MetricDefinition{
				{
					Name:     "cpu",
					Provider: "core-node",
					Aggregation: &xasv1.Aggregation{
						Series: []xasv1.SeriesAggregation{
							{Op: "Avg", Label: "xas.dev/pod"},
						},
					},
				},
			},
			Scaling: []xasv1.RecommenderDefinition{
				{Name: "lin", Recommender: "linear", Mode: "Active", Params: map[string]string{"target": "0.7"}},
				{Name: "ppv", Recommender: "perpodvertical", Mode: "Active"},
			},
		},
		Status: xasv1.ScalingPolicyStatus{
			CurrentReplicas: 2,
			DesiredReplicas: 3,
			Selector:        "app=web",
			LastUpdated:     h.clk.Now().Add(-15 * time.Second).Format(time.RFC3339),
		},
	}

	wl := pb.Workload_builder{
		Pods: []*pb.PodState{
			pb.PodState_builder{
				Name:     new("web-0"),
				IsReady:  new(true),
				Phase:    new("Running"),
				Labels:   map[string]string{"app": "web"},
				Requests: map[string]string{"memory": "512Mi"},
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{
						Name:     new("app"),
						Requests: map[string]string{"cpu": "200m", "memory": "256Mi"},
						Limits:   map[string]string{"memory": "256Mi"},
					}.Build(),
				},
			}.Build(),
		},
	}.Build()

	cm := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(h.clk.Now().Add(-30 * time.Second)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"cpu": 0.85},
		}.Build(),
		RecommenderControlMetrics: map[string]*pb.ControlMetrics{
			"ppv": pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					pb.LabelledControlMetrics_builder{
						Name:  new("memory"),
						Value: new(float64(200 * 1024 * 1024)),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("web-0")}.Build(),
							pb.MetricLabel_builder{Key: new("xas.dev/container"), Value: new("app")}.Build(),
						},
					}.Build(),
					pb.LabelledControlMetrics_builder{
						Name:  new("memory"),
						Value: new(float64(300 * 1024 * 1024)),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("web-1")}.Build(),
							pb.MetricLabel_builder{Key: new("xas.dev/container"), Value: new("app")}.Build(),
						},
					}.Build(),
				},
			}.Build(),
		},
	}.Build()

	rec := pb.ArbitratedRecommendation_builder{
		Recommendation: pb.Recommendation_builder{
			Replicas: new(int32(3)),
			WorkloadResources: []*pb.ContainerResource{
				pb.ContainerResource_builder{
					ContainerName: new("app"),
					Requests:      map[string]string{"memory": "356Mi"},
				}.Build(),
			},
			LabelledContainerResources: []*pb.LabelledContainerResource{
				pb.LabelledContainerResource_builder{
					Label: pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("web-0")}.Build(),
					ContainerResources: pb.ContainerResource_builder{
						ContainerName: new("app"),
						Requests:      map[string]string{"memory": "356Mi"},
					}.Build(),
				}.Build(),
			},
		}.Build(),
		MetricStatuses: []*pb.MetricStatus{
			pb.MetricStatus_builder{
				Name:      new("cpu"),
				Value:     new(0.85),
				Timestamp: timestamppb.New(h.clk.Now().Add(-30 * time.Second)),
			}.Build(),
		},
		Explanation: []*pb.RecommenderStatus{
			pb.RecommenderStatus_builder{
				Name:        new("lin"),
				Type:        new("Linear"),
				Mode:        new("Active"),
				Replicas:    new(int32(3)),
				LastUpdated: timestamppb.New(h.clk.Now().Add(-10 * time.Second)),
				Message:     new("cpu above target"),
			}.Build(),
		},
	}.Build()

	ev := pb.PodEvent_builder{
		Id:        new("uid-web-0/app/oom/1"),
		Timestamp: timestamppb.New(h.clk.Now().Add(-5 * time.Minute)),
		PodName:   new("web-0"),
		PodUid:    new("uid-web-0"),
		NodeName:  new("node-1"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:               new("app"),
			ContainerMemoryLimitBytes:   new(int64(256 * 1024 * 1024)),
			ContainerMemoryRequestBytes: new(int64(256 * 1024 * 1024)),
			MemoryUsageBytes:            new(int64(250 * 1024 * 1024)),
			ExitCode:                    new(int32(137)),
		}.Build(),
	}.Build()

	h.srv.putPolicy(&fakePolicyEntry{
		policy:         pol,
		workload:       wl,
		controlMetrics: cm,
		recommendation: rec,
		events:         []*pb.PodEvent{ev},
	})
	h.crd.put(crd)
	return id
}

func TestComparePolicySync(t *testing.T) {
	h := newTestHarness(t)
	h.seedWebPolicy()
	baseCRD := h.crd.items["prod/web"]
	baseSrv := h.srv.policies[policy.ID{Cluster: "default", Namespace: "prod", Name: "web"}].policy

	t.Run("synced_ignores_server_enriched_fields", func(t *testing.T) {
		st, diffs := ComparePolicySync(baseCRD, baseSrv)
		if st != SyncSynced || len(diffs) != 0 {
			t.Errorf("ComparePolicySync() = (%v, %v), want (Synced, nil)", st, diffs)
		}
	})

	t.Run("nil_min_replicas_defaults_to_1", func(t *testing.T) {
		crdCopy := baseCRD.DeepCopy()
		crdCopy.Spec.Horizontal.MinReplicas = nil
		st, diffs := ComparePolicySync(crdCopy, baseSrv)
		if st != SyncSynced || len(diffs) != 0 {
			t.Errorf("ComparePolicySync(nil minReplicas) = (%v, %v), want (Synced, nil)", st, diffs)
		}
	})

	t.Run("detects_max_replicas_and_target_drift_including_api_version", func(t *testing.T) {
		crdCopy := baseCRD.DeepCopy()
		crdCopy.Spec.Horizontal.MaxReplicas = 20
		crdCopy.Spec.ScaleTargetRef.Name = "web-v2"
		st, diffs := ComparePolicySync(crdCopy, baseSrv)
		if st != SyncOutOfSync || len(diffs) != 2 {
			t.Errorf("ComparePolicySync(drift) = (%v, %v), want OutOfSync with 2 diffs", st, diffs)
		}

		apiCopy := baseCRD.DeepCopy()
		apiCopy.Spec.ScaleTargetRef.APIVersion = "extensions/v1beta1"
		st2, diffs2 := ComparePolicySync(apiCopy, baseSrv)
		if st2 != SyncOutOfSync || len(diffs2) != 1 || !strings.Contains(diffs2[0], "extensions/v1beta1") || !strings.Contains(diffs2[0], "apps/v1") {
			t.Errorf("ComparePolicySync(apiVersion drift) = (%v, %v), want diff showing both apiVersions", st2, diffs2)
		}
	})

	t.Run("missing_on_server_and_server_only", func(t *testing.T) {
		if st, _ := ComparePolicySync(baseCRD, nil); st != SyncMissingOnServer {
			t.Errorf("ComparePolicySync(crd only) = %v, want MissingOnServer", st)
		}
		if st, _ := ComparePolicySync(nil, baseSrv); st != SyncServerOnly {
			t.Errorf("ComparePolicySync(server only) = %v, want ServerOnly", st)
		}
	})
}

func TestStatusCommand(t *testing.T) {
	h := newTestHarness(t)
	h.seedWebPolicy()

	t.Run("ready_table_and_json", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "status")
		if err != nil {
			t.Fatalf("Status error = %v", err)
		}
		for _, want := range []string{"Cluster:", "default", "Health (/healthz):", "OK (ok)", "Readiness (/readyz):", "gRPC:", "Policies:\t"} {
			if !strings.Contains(out, strings.ReplaceAll(want, "\t", "")) && !strings.Contains(out, want) {
				t.Errorf("Status output missing %q:\n%s", want, out)
			}
		}

		jsonOut, _, err := h.run(t.Context(), "status", "-o", "json")
		if err != nil {
			t.Fatalf("Status -o json error = %v", err)
		}
		var rep statusReport
		if err := json.Unmarshal([]byte(jsonOut), &rep); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if !rep.Ready || rep.GRPCReachable == nil || !*rep.GRPCReachable || rep.GRPCLatencyMs == nil || *rep.GRPCLatencyMs != 0 || rep.Policies == nil || *rep.Policies != 1 || rep.Cluster != "default" {
			t.Errorf("Status report = %+v, want ready=true grpc=true latency=0 policies=1 cluster=default", rep)
		}
		var raw map[string]any
		if err := json.Unmarshal([]byte(jsonOut), &raw); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if _, hasLatency := raw["grpc_latency_ms"]; !hasLatency {
			t.Errorf("Status ready JSON omitted grpc_latency_ms for 0ms latency: %v", raw)
		}
	})

	t.Run("grpc_failure_marks_not_ready_and_omits_policies_in_json", func(t *testing.T) {
		h.httpReady.Store(true)
		h.srv.ready.Store(false)
		jsonOut, _, err := h.run(t.Context(), "status", "-o", "json")
		if err != nil {
			t.Fatalf("Status error = %v", err)
		}
		var raw map[string]any
		if err := json.Unmarshal([]byte(jsonOut), &raw); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if raw["ready"] != false || raw["grpc_reachable"] != false {
			t.Errorf("Status JSON = %v, want ready=false grpc_reachable=false", raw)
		}
		if _, hasPolicies := raw["policies"]; hasPolicies {
			t.Errorf("Status JSON unexpectedly included policies key on gRPC error: %v", raw)
		}
		if _, hasLatency := raw["grpc_latency_ms"]; hasLatency {
			t.Errorf("Status JSON unexpectedly included grpc_latency_ms key on gRPC error: %v", raw)
		}
		if _, _, err := h.run(t.Context(), "status", "--fail-unready"); err == nil {
			t.Errorf("Status --fail-unready returned nil while gRPC failed, want error")
		}
	})

	t.Run("http_only_omits_grpc_fields_in_json", func(t *testing.T) {
		h.httpReady.Store(true)
		out, errOut := newSyncBuffer(), newSyncBuffer()
		f := h.factory(out, errOut)
		f.DialBoth = func(context.Context, conn.Options, bool) (*conn.Session, error) {
			return &conn.Session{
				HTTPBaseURL: h.httpSrv.URL,
				HTTPClient:  h.httpSrv.Client(),
				Target:      "http=" + h.httpSrv.URL,
			}, nil
		}
		cmd := NewRootCommand(f)
		cmd.SetArgs([]string{"status", "--http-addr", h.httpSrv.URL, "-o", "json"})
		if err := cmd.ExecuteContext(t.Context()); err != nil {
			t.Fatalf("Status --http-addr error = %v", err)
		}
		var raw map[string]any
		if err := json.Unmarshal([]byte(out.String()), &raw); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if raw["ready"] != true {
			t.Errorf("Status --http-addr JSON ready = %v, want true", raw["ready"])
		}
		for _, omitted := range []string{"grpc_reachable", "grpc_latency_ms", "policies"} {
			if _, ok := raw[omitted]; ok {
				t.Errorf("Status --http-addr JSON unexpectedly included %s: %v", omitted, raw)
			}
		}
	})

	t.Run("http_unready_succeeds_unless_fail_unready_set", func(t *testing.T) {
		h.httpReady.Store(false)
		h.srv.ready.Store(false)
		out, _, err := h.run(t.Context(), "status")
		if err != nil {
			t.Fatalf("Status while unready returned error = %v, want nil", err)
		}
		if !strings.Contains(out, "FAIL (503") {
			t.Errorf("Status output missing 503 readiness:\n%s", out)
		}
	})

	t.Run("canceled_parent_context_aborts_without_printing_report", func(t *testing.T) {
		h.httpReady.Store(true)
		h.srv.ready.Store(true)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		out, _, err := h.run(ctx, "status")
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Status with canceled ctx error = %v, want context.Canceled", err)
		}
		if out != "" {
			t.Errorf("Status with canceled ctx wrote stdout = %q, want empty", out)
		}
	})
}

func TestGetPolicyCommand(t *testing.T) {
	h := newTestHarness(t)
	h.srv.maxPageSize = 1 // Force multi-page ListPolicies pagination.
	h.seedWebPolicy()

	// Policy present only on xas-server (CRD deleted).
	h.srv.putPolicy(&fakePolicyEntry{
		policy: pb.Policy_builder{
			Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("staging"), Name: new("orphan")}.Build(),
		}.Build(),
	})
	// Policy present only as CRD (controller hasn't pushed to xas-server yet).
	h.crd.put(&xasv1.ScalingPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "unsynced", Namespace: "prod"},
		Spec: xasv1.ScalingPolicySpec{
			ScaleTargetRef: xasv1.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "unsynced"},
		},
	})

	t.Run("list_policies_consolidates_crd_and_server_sync_status", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "get", "policies", "-A")
		if err != nil {
			t.Fatalf("Get policies -A error = %v", err)
		}
		for _, want := range []string{"SYNC", "web", "Synced", "unsynced", "MissingOnServer", "orphan", "ServerOnly"} {
			if !strings.Contains(out, want) {
				t.Errorf("Get policies -A output missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("get_single_policy_missing_on_server_and_json_envelope", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "get", "policy", "unsynced", "-o", "json")
		if err != nil {
			t.Fatalf("Get policy unsynced error = %v", err)
		}
		var view PolicyView
		if err := json.Unmarshal([]byte(out), &view); err != nil {
			t.Fatalf("json.Unmarshal(PolicyView) error = %v", err)
		}
		if view.SyncStatus != SyncMissingOnServer || view.CRD == nil || view.ServerPolicy != nil {
			t.Errorf("PolicyView(unsynced) = %+v, want MissingOnServer with CRD only", view)
		}
	})

	t.Run("server_only_skips_crd_lookup", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "get", "policies", "--server-only")
		if err != nil {
			t.Fatalf("Get policies --server-only error = %v", err)
		}
		if strings.Contains(out, "SYNC") || strings.Contains(out, "unsynced") || !strings.Contains(out, "web") {
			t.Errorf("Get policies --server-only output unexpected:\n%s", out)
		}
	})

	t.Run("crd_error_degrades_gracefully_with_stderr_warning_and_stable_json_schema", func(t *testing.T) {
		h.crd.listErr = errors.New("forbidden")
		h.crd.getErr = errors.New("forbidden")
		defer func() {
			h.crd.listErr = nil
			h.crd.getErr = nil
		}()
		out, errOut, err := h.run(t.Context(), "get", "policies")
		if err != nil {
			t.Fatalf("Get policies with CRD error = %v, want graceful fallback", err)
		}
		if !strings.Contains(out, "web") || strings.Contains(out, "SYNC") || !strings.Contains(errOut, "Warning: unable to list ScalingPolicy CRDs") {
			t.Errorf("Graceful fallback out=%q err=%q", out, errOut)
		}

		// JSON output in default mode must preserve the PolicyView schema with SyncUnknown.
		listJSON, _, err := h.run(t.Context(), "get", "policies", "-o", "json")
		if err != nil {
			t.Fatalf("Get policies -o json with CRD error = %v", err)
		}
		var views []PolicyView
		if err := json.Unmarshal([]byte(listJSON), &views); err != nil {
			t.Fatalf("json.Unmarshal([]PolicyView) error = %v", err)
		}
		if len(views) != 1 || views[0].SyncStatus != SyncUnknown || views[0].ServerPolicy == nil || views[0].CRD != nil {
			t.Errorf("Get policies -o json on CRD error = %+v, want 1 PolicyView with SyncUnknown and ServerPolicy", views)
		}

		singleJSON, _, err := h.run(t.Context(), "get", "policy", "web", "-o", "json")
		if err != nil {
			t.Fatalf("Get policy web -o json with CRD error = %v", err)
		}
		var view PolicyView
		if err := json.Unmarshal([]byte(singleJSON), &view); err != nil {
			t.Fatalf("json.Unmarshal(PolicyView) error = %v", err)
		}
		if view.SyncStatus != SyncUnknown || view.ServerPolicy == nil || view.CRD != nil {
			t.Errorf("Get policy web -o json on CRD error = %+v, want PolicyView with SyncUnknown and ServerPolicy", view)
		}

		// Explicit --server-only still emits raw proto Policy JSON.
		rawJSON, _, err := h.run(t.Context(), "get", "policy", "web", "--server-only", "-o", "json")
		if err != nil {
			t.Fatalf("Get policy web --server-only -o json error = %v", err)
		}
		var rawObj map[string]any
		if err := json.Unmarshal([]byte(rawJSON), &rawObj); err != nil {
			t.Fatalf("json.Unmarshal(raw Policy) error = %v", err)
		}
		if _, hasSync := rawObj["sync_status"]; hasSync {
			t.Errorf("Get policy --server-only -o json unexpectedly wrapped PolicyView: %v", rawObj)
		}
		if _, hasID := rawObj["id"]; !hasID {
			t.Errorf("Get policy --server-only -o json missing raw proto id field: %v", rawObj)
		}
	})

	t.Run("parent_context_cancel_during_crd_lookup_aborts_without_output", func(t *testing.T) {
		for _, args := range [][]string{
			{"get", "policy", "web"},
			{"get", "policies"},
			{"describe", "policy", "web"},
		} {
			ctx, cancel := context.WithCancel(t.Context())
			out, errOut := newSyncBuffer(), newSyncBuffer()
			f := h.factory(out, errOut)
			f.OpenCRDClient = func(conn.Options) (conn.CRDClient, error) {
				return cancelingCRDClient{cancel: cancel}, nil
			}
			cmd := NewRootCommand(f)
			cmd.SetArgs(args)
			err := cmd.ExecuteContext(ctx)
			cancel()
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Command %v with canceled parent ctx error = %v, want context.Canceled", args, err)
			}
			if out.String() != "" || errOut.String() != "" {
				t.Errorf("Command %v with canceled parent ctx wrote stdout=%q stderr=%q, want both empty", args, out.String(), errOut.String())
			}
		}
	})
}

func TestDescribePolicyCommand(t *testing.T) {
	h := newTestHarness(t)
	h.seedWebPolicy()

	t.Run("full_consolidated_table_output", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "describe", "policy", "web")
		if err != nil {
			t.Fatalf("Describe policy web error = %v", err)
		}
		for _, want := range []string{
			"=== Kubernetes CRD & Sync ===", "Sync Status:", "Synced", "EvictOnFailure", "Actuation Note:",
			"=== xAS Server Policy ===", "default/prod/web", "StatefulSet/web",
			"=== Workload ===", "Pods: 1/1 Ready", "<pod>(req=memory=512Mi", "web-0",
			"=== Control Metrics ===", "0.85", "ppv",
			"=== Active Lifecycle Events (retention: 24h) ===", "OOMKilled", "256Mi", "137",
			"=== Arbitrated Recommendation ===", "Replicas:", "3", "cpu above target",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("Describe policy output missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("crd_only_policy_succeeds_and_reports_missing_on_server", func(t *testing.T) {
		h.crd.put(&xasv1.ScalingPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pending", Namespace: "prod"},
			Spec: xasv1.ScalingPolicySpec{
				ScaleTargetRef: xasv1.CrossVersionObjectReference{Kind: "Deployment", Name: "pending"},
			},
		})
		out, _, err := h.run(t.Context(), "describe", "policy", "pending")
		if err != nil {
			t.Fatalf("Describe policy pending error = %v", err)
		}
		if !strings.Contains(out, "MissingOnServer") || !strings.Contains(out, "<not present on xas-server>") {
			t.Errorf("Describe policy pending output unexpected:\n%s", out)
		}
	})

	t.Run("json_envelope_includes_crd_sync_and_server_sections", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "describe", "policy", "prod/web", "-o", "json")
		if err != nil {
			t.Fatalf("Describe policy -o json error = %v", err)
		}
		var env map[string]any
		if err := json.Unmarshal([]byte(out), &env); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		for _, key := range []string{"sync_status", "crd", "policy", "workload", "control_metrics", "recommendation", "events", "event_retention"} {
			if _, ok := env[key]; !ok {
				t.Errorf("Describe JSON missing key %q", key)
			}
		}

		// Transient CRD error preserves envelope and reports sync_status="Unknown".
		h.crd.getErr = errors.New("forbidden")
		defer func() { h.crd.getErr = nil }()
		degradedOut, degradedErr, err := h.run(t.Context(), "describe", "policy", "prod/web", "-o", "json")
		if err != nil {
			t.Fatalf("Describe policy -o json with CRD error = %v", err)
		}
		var degraded map[string]any
		if err := json.Unmarshal([]byte(degradedOut), &degraded); err != nil {
			t.Fatalf("json.Unmarshal(degraded) error = %v", err)
		}
		if degraded["sync_status"] != string(SyncUnknown) {
			t.Errorf("Describe JSON sync_status on CRD error = %v, want %q", degraded["sync_status"], SyncUnknown)
		}
		if !strings.Contains(degradedErr, "Warning: unable to read ScalingPolicy CRD") {
			t.Errorf("Describe stderr on CRD error = %q, want warning", degradedErr)
		}
	})
}

func TestGetResourceSubcommands(t *testing.T) {
	h := newTestHarness(t)
	h.srv.maxPageSize = 1 // Force multi-page ListEvents pagination.
	id := h.seedWebPolicy()
	h.srv.addLiveEvent(id, pb.PodEvent_builder{
		Id:        new("uid-web-1/sidecar/oom/2"),
		Timestamp: timestamppb.New(h.clk.Now().Add(-2 * time.Minute)),
		PodName:   new("web-1"),
		PodUid:    new("uid-web-1"),
		NodeName:  new("node-2"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new("sidecar"),
			ContainerMemoryLimitBytes: new(int64(128 * 1024 * 1024)),
			ExitCode:                  new(int32(137)),
		}.Build(),
	}.Build())

	t.Run("get_workload_wide", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "get", "workload", "web", "-o", "wide")
		if err != nil {
			t.Fatalf("Get workload error = %v", err)
		}
		for _, want := range []string{"web-0", "<pod>", "memory=512Mi", "cpu=200m,memory=256Mi", "app=web"} {
			if !strings.Contains(out, want) {
				t.Errorf("Get workload -o wide missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("get_metrics_filters_table_and_json", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "get", "metrics", "web", "--recommender", "ppv", "--slice", "xas.dev/pod=web-0")
		if err != nil {
			t.Fatalf("Get metrics error = %v", err)
		}
		if !strings.Contains(out, "ppv") || !strings.Contains(out, "web-0") || strings.Contains(out, "web-1") || strings.Contains(out, "0.85") {
			t.Errorf("Get metrics filtered table unexpected:\n%s", out)
		}

		// Structured JSON must also honor --recommender and --slice filters.
		jsonOut, _, err := h.run(t.Context(), "get", "metrics", "web", "--recommender", "ppv", "--slice", "xas.dev/pod=web-0", "-o", "json")
		if err != nil {
			t.Fatalf("Get metrics -o json error = %v", err)
		}
		if strings.Contains(jsonOut, "0.85") || strings.Contains(jsonOut, "web-1") || !strings.Contains(jsonOut, "web-0") {
			t.Errorf("Get metrics filtered JSON leaked unfiltered metrics:\n%s", jsonOut)
		}
	})

	t.Run("get_metrics_policy_without_metrics_yet_and_missing_policy", func(t *testing.T) {
		h.srv.putPolicy(&fakePolicyEntry{
			policy: pb.Policy_builder{
				Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("nometrics")}.Build(),
			}.Build(),
		})
		out, errOut, err := h.run(t.Context(), "get", "metrics", "nometrics")
		if err != nil {
			t.Fatalf("Get metrics nometrics error = %v, want nil", err)
		}
		if out != "" || !strings.Contains(errOut, "No control metrics calculated yet") {
			t.Errorf("Get metrics nometrics stdout=%q stderr=%q, want empty stdout and notice on stderr", out, errOut)
		}

		jsonOut, _, err := h.run(t.Context(), "get", "metrics", "nometrics", "-o", "json")
		if err != nil {
			t.Fatalf("Get metrics nometrics -o json error = %v", err)
		}
		if strings.TrimSpace(jsonOut) != "{}" {
			t.Errorf("Get metrics nometrics -o json = %q, want {}", jsonOut)
		}

		_, _, missingErr := h.run(t.Context(), "get", "metrics", "nonexistent")
		if missingErr == nil || !strings.Contains(missingErr.Error(), "not found") || !strings.Contains(missingErr.Error(), "kubectl xas get policies -A") {
			t.Errorf("Get metrics nonexistent error = %v, want not found with recovery hint", missingErr)
		}
		if got := ExitCode(missingErr); got != ExitRuntimeError {
			t.Errorf("ExitCode(get metrics nonexistent) = %d, want %d", got, ExitRuntimeError)
		}
	})

	t.Run("get_recommendation_yaml_and_empty_recommendation", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "get", "rec", "web", "-o", "yaml")
		if err != nil {
			t.Fatalf("Get rec -o yaml error = %v", err)
		}
		if !strings.Contains(out, "replicas: 3") || !strings.Contains(out, "workload_resources:") {
			t.Errorf("Get rec -o yaml missing fields:\n%s", out)
		}

		h.srv.putPolicy(&fakePolicyEntry{
			policy: pb.Policy_builder{
				Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("emptyrec")}.Build(),
			}.Build(),
			recommendation: pb.ArbitratedRecommendation_builder{
				Recommendation: pb.Recommendation_builder{}.Build(),
				Explanation: []*pb.RecommenderStatus{
					pb.RecommenderStatus_builder{
						Name: new("defaultmode"),
						Type: new("Linear"),
					}.Build(),
				},
			}.Build(),
		})
		emptyRecOut, _, err := h.run(t.Context(), "get", "rec", "emptyrec")
		if err != nil {
			t.Fatalf("Get rec emptyrec error = %v", err)
		}
		if !strings.Contains(emptyRecOut, "Recommendation:") || !strings.Contains(emptyRecOut, "<none>") {
			t.Errorf("Get rec emptyrec output = %q, want Recommendation: <none>", emptyRecOut)
		}
		if !strings.Contains(emptyRecOut, "Active") {
			t.Errorf("Get rec emptyrec missing default Active mode:\n%s", emptyRecOut)
		}
	})

	t.Run("explicit_ns_slash_name_skips_default_namespace_lookup", func(t *testing.T) {
		out, errOut := newSyncBuffer(), newSyncBuffer()
		f := h.factory(out, errOut)
		called := false
		f.DefaultNamespace = func(conn.Options) string {
			called = true
			return "should-not-be-used"
		}
		cmd := NewRootCommand(f)
		cmd.SetArgs([]string{"get", "rec", "prod/web"})
		if err := cmd.ExecuteContext(t.Context()); err != nil {
			t.Fatalf("Get rec prod/web error = %v", err)
		}
		if called {
			t.Errorf("DefaultNamespace was called even though policy ref included explicit namespace")
		}
	})

	t.Run("get_events_paginates_filters_and_no_headers", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "get", "events", "web", "-o", "wide")
		if err != nil {
			t.Fatalf("Get events error = %v", err)
		}
		for _, want := range []string{"Event Retention: 24h", "uid-web-0/app/oom/1", "uid-web-1/sidecar/oom/2"} {
			if !strings.Contains(out, want) {
				t.Errorf("Get events -o wide missing %q:\n%s", want, out)
			}
		}

		noHdr, _, err := h.run(t.Context(), "get", "events", "web", "--limit", "1", "--no-headers")
		if err != nil {
			t.Fatalf("Get events --limit 1 --no-headers error = %v", err)
		}
		if strings.Contains(noHdr, "Event Retention:") || strings.Contains(noHdr, "CTR LIMIT") {
			t.Errorf("Get events --no-headers included header/banner:\n%s", noHdr)
		}
		if lines := strings.Split(strings.TrimSpace(noHdr), "\n"); len(lines) != 1 {
			t.Errorf("Get events --limit 1 returned %d lines, want 1:\n%s", len(lines), noHdr)
		}

		emptyOut, emptyErr, err := h.run(t.Context(), "get", "events", "web", "--pod", "nonexistent")
		if err != nil {
			t.Fatalf("Get events empty error = %v", err)
		}
		if emptyOut != "" || !strings.Contains(emptyErr, "No active lifecycle events") {
			t.Errorf("Get events empty stdout=%q stderr=%q, want empty stdout and stderr notice", emptyOut, emptyErr)
		}
	})
}

func TestWatchCommands(t *testing.T) {
	t.Run("watch_events_initial_delta_and_deleted", func(t *testing.T) {
		h := newTestHarness(t)
		id := h.seedWebPolicy()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		out, errOut := newSyncBuffer(), newSyncBuffer()
		done := make(chan error, 1)
		go func() {
			done <- h.runWithWriters(ctx, out, errOut, "watch", "events", "--no-reconnect", "prod/web")
		}()

		out.waitContains(t, "--- synced (retention: 24h) ---")

		h.srv.addLiveEvent(id, pb.PodEvent_builder{
			Id:        new("uid-web-1/app/oom/2"),
			Timestamp: timestamppb.New(h.clk.Now()),
			PodName:   new("web-1"),
			PodUid:    new("uid-web-1"),
			NodeName:  new("node-2"),
			OomKilled: pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(512 * 1024 * 1024)),
				ExitCode:                  new(int32(137)),
			}.Build(),
		}.Build())
		out.waitContains(t, "web-1")

		h.srv.deletePolicy(id)
		out.waitContains(t, "DELETED  prod/web")

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Watch events error = %v", err)
		}
		got := out.String()
		for _, want := range []string{"TIME", "EVENT", "POLICY", "DETAILS", "INIT", "web-0", "--- synced (retention: 24h) ---", "ADDED", "web-1", "512Mi", "DELETED  prod/web"} {
			if !strings.Contains(got, want) {
				t.Errorf("Watch events output missing %q:\n%s", want, got)
			}
		}
	})

	t.Run("watch_events_wide_includes_requests_uid_and_id", func(t *testing.T) {
		h := newTestHarness(t)
		h.seedWebPolicy()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		out, errOut := newSyncBuffer(), newSyncBuffer()
		done := make(chan error, 1)
		go func() {
			done <- h.runWithWriters(ctx, out, errOut, "watch", "events", "-o", "wide", "--no-reconnect", "prod/web")
		}()

		out.waitContains(t, "uid-web-0/app/oom/1")
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Watch events -o wide error = %v", err)
		}
		got := out.String()
		for _, want := range []string{"ctr_req=256Mi", "pod_req=-", "pod_uid=uid-web-0", "id=uid-web-0/app/oom/1"} {
			if !strings.Contains(got, want) {
				t.Errorf("Watch events -o wide output missing %q:\n%s", want, got)
			}
		}
	})

	t.Run("watch_events_no_initial_ndjson", func(t *testing.T) {
		h := newTestHarness(t)
		id := h.seedWebPolicy()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		out, errOut := newSyncBuffer(), newSyncBuffer()
		done := make(chan error, 1)
		go func() {
			done <- h.runWithWriters(ctx, out, errOut, "watch", "events", "--no-initial", "--no-reconnect", "-o", "json")
		}()

		select {
		case <-h.srv.eventWatchSynced:
		case <-time.After(5 * time.Second):
			t.Fatalf("Timed out waiting for WatchEvents Synced")
		}
		h.srv.addLiveEvent(id, pb.PodEvent_builder{
			Id:        new("uid-live/app/oom/10"),
			Timestamp: timestamppb.New(h.clk.Now()),
			PodName:   new("web-live"),
			PodUid:    new("uid-live"),
			NodeName:  new("node-3"),
			OomKilled: pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(128 * 1024 * 1024)),
			}.Build(),
		}.Build())
		out.waitContains(t, "web-live")

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Watch events -o json error = %v", err)
		}
		got := out.String()
		if strings.Contains(got, "web-0") {
			t.Errorf("Watch events --no-initial unexpectedly printed initial event web-0:\n%s", got)
		}
		firstLine := strings.Split(strings.TrimSpace(got), "\n")[0]
		var obj map[string]any
		if err := json.Unmarshal([]byte(firstLine), &obj); err != nil {
			t.Errorf("NDJSON line %q is not valid JSON: %v", firstLine, err)
		}
	})

	t.Run("watch_metrics_and_recommendations", func(t *testing.T) {
		h := newTestHarness(t)
		h.seedWebPolicy()

		ctxM, cancelM := context.WithCancel(t.Context())
		defer cancelM()
		outM, errM := newSyncBuffer(), newSyncBuffer()
		doneM := make(chan error, 1)
		go func() {
			doneM <- h.runWithWriters(ctxM, outM, errM, "watch", "metrics", "--no-reconnect", "prod/web")
		}()
		outM.waitContains(t, "prod/web")
		cancelM()
		if err := <-doneM; err != nil {
			t.Fatalf("Watch metrics error = %v", err)
		}
		if !strings.Contains(outM.String(), "cpu=0.85") {
			t.Errorf("Watch metrics output missing cpu=0.85:\n%s", outM.String())
		}

		ctxR, cancelR := context.WithCancel(t.Context())
		defer cancelR()
		outR, errR := newSyncBuffer(), newSyncBuffer()
		doneR := make(chan error, 1)
		go func() {
			doneR <- h.runWithWriters(ctxR, outR, errR, "watch", "recs", "--no-reconnect", "prod/web")
		}()
		outR.waitContains(t, "prod/web")
		cancelR()
		if err := <-doneR; err != nil {
			t.Fatalf("Watch recs error = %v", err)
		}
		if !strings.Contains(outR.String(), "replicas=3") {
			t.Errorf("Watch recs output missing replicas=3:\n%s", outR.String())
		}
	})

	t.Run("watch_namespace_filtering_headers_and_readable_metric_values", func(t *testing.T) {
		h := newTestHarness(t)
		h.seedWebPolicy()
		// Place the non-matching policy in namespace "alpha" (sorts before "prod")
		// so observing "prod/web" deterministically proves "alpha/api" was delivered
		// and filtered out.
		otherID := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("alpha"), Name: new("api")}.Build()
		h.srv.putPolicy(&fakePolicyEntry{
			policy: pb.Policy_builder{Id: otherID}.Build(),
			controlMetrics: pb.GetControlMetricsResponse_builder{
				ReadyReplicas: new(int32(2)),
				ControlMetrics: pb.ControlMetrics_builder{
					PodMetrics: map[string]*pb.MetricValues{
						"api-0": pb.MetricValues_builder{Values: map[string]float64{"cpu": 0.5}}.Build(),
					},
					PodContainerMetrics: map[string]*pb.ContainerMetrics{
						"api-0": pb.ContainerMetrics_builder{
							ContainerMetrics: map[string]*pb.MetricValues{
								"app": pb.MetricValues_builder{Values: map[string]float64{"mem": 100}}.Build(),
							},
						}.Build(),
					},
					ContainerMetrics: pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{Values: map[string]float64{"cpu": 0.5}}.Build(),
						},
					}.Build(),
				}.Build(),
			}.Build(),
		})

		// Default namespace ("prod") with --no-headers excludes "alpha/api" and omits header.
		ctxDefault, cancelDefault := context.WithCancel(t.Context())
		defer cancelDefault()
		outD, errD := newSyncBuffer(), newSyncBuffer()
		doneD := make(chan error, 1)
		go func() {
			doneD <- h.runWithWriters(ctxDefault, outD, errD, "watch", "metrics", "--no-headers", "--no-reconnect")
		}()
		outD.waitContains(t, "prod/web")
		cancelDefault()
		if err := <-doneD; err != nil {
			t.Fatalf("Watch metrics (default ns) error = %v", err)
		}
		gotD := outD.String()
		if strings.Contains(gotD, "alpha/api") {
			t.Errorf("Watch metrics (default ns) unexpectedly included alpha/api:\n%s", gotD)
		}
		if strings.Contains(gotD, "METRICS") {
			t.Errorf("Watch metrics --no-headers included header row:\n%s", gotD)
		}
		if !strings.Contains(gotD, "ppv/memory[container=app,pod=web-0]=") {
			t.Errorf("Watch metrics output missing readable labelled value:\n%s", gotD)
		}

		// -A includes header and both namespaces with actual Pod/PodContainer/Container values.
		ctxAll, cancelAll := context.WithCancel(t.Context())
		defer cancelAll()
		outA, errA := newSyncBuffer(), newSyncBuffer()
		doneA := make(chan error, 1)
		go func() {
			doneA <- h.runWithWriters(ctxAll, outA, errA, "watch", "metrics", "-A", "--no-reconnect")
		}()
		outA.waitContains(t, "alpha/api")
		outA.waitContains(t, "prod/web")
		cancelAll()
		if err := <-doneA; err != nil {
			t.Fatalf("Watch metrics (-A) error = %v", err)
		}
		gotA := outA.String()
		for _, want := range []string{"TIME", "POLICY", "READY", "METRICS", "cpu[pod=api-0]=0.5", "mem[container=app,pod=api-0]=100", "cpu[container=app]=0.5"} {
			if !strings.Contains(gotA, want) {
				t.Errorf("Watch metrics (-A) output missing %q:\n%s", want, gotA)
			}
		}
	})

	t.Run("watch_dial_honors_timeout_and_recovers_on_reconnect", func(t *testing.T) {
		h := newTestHarness(t)
		h.seedWebPolicy()

		out, errOut := newSyncBuffer(), newSyncBuffer()
		f := h.factory(out, errOut)
		var dials atomic.Int32
		f.DialGRPC = func(dialCtx context.Context, _ conn.Options) (*conn.Session, error) {
			if dials.Add(1) == 1 {
				<-dialCtx.Done()
				return nil, dialCtx.Err()
			}
			return &conn.Session{GRPCClient: pb.NewXASServerClient(h.grpcConn), Target: "bufnet"}, nil
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cmd := NewRootCommand(f)
		cmd.SetArgs([]string{"watch", "metrics", "--timeout", "50ms", "prod/web"})
		done := make(chan error, 1)
		go func() {
			done <- cmd.ExecuteContext(ctx)
		}()
		out.waitContains(t, "prod/web")
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Watch metrics after dial timeout error = %v", err)
		}
		if got := dials.Load(); got < 2 {
			t.Errorf("DialGRPC attempts = %d, want >= 2 after dial timeout", got)
		}
		if !strings.Contains(errOut.String(), "context deadline exceeded") {
			t.Errorf("Watch stderr = %q, want deadline exceeded reconnect notice", errOut.String())
		}
	})

	t.Run("watch_events_no_headers_suppresses_header_and_synced_banner", func(t *testing.T) {
		h := newTestHarness(t)
		id := h.seedWebPolicy()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		out, errOut := newSyncBuffer(), newSyncBuffer()
		done := make(chan error, 1)
		go func() {
			done <- h.runWithWriters(ctx, out, errOut, "watch", "events", "--no-headers", "--no-reconnect", "prod/web")
		}()

		out.waitContains(t, "web-0")
		select {
		case <-h.srv.eventWatchSynced:
		case <-time.After(5 * time.Second):
			t.Fatalf("Timed out waiting for WatchEvents Synced")
		}
		// Send a post-Synced live event and wait for it to appear so we know the
		// client has processed the Synced message in stream order before canceling.
		h.srv.addLiveEvent(id, pb.PodEvent_builder{
			Id:        new("uid-web-after/app/oom/1"),
			Timestamp: timestamppb.New(h.clk.Now()),
			PodName:   new("web-after-sync"),
			OomKilled: pb.OOMKilledEvent_builder{ContainerName: new("app"), ExitCode: new(int32(137))}.Build(),
		}.Build())
		out.waitContains(t, "web-after-sync")
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Watch events --no-headers error = %v", err)
		}
		got := out.String()
		if strings.Contains(got, "DETAILS") || strings.Contains(got, "--- synced") {
			t.Errorf("Watch events --no-headers unexpectedly printed header or synced banner:\n%s", got)
		}
	})

	t.Run("watch_startup_failure_leaves_stdout_empty", func(t *testing.T) {
		h := newTestHarness(t)
		h.srv.ready.Store(false)
		for _, sub := range []string{"events", "metrics", "recommendations"} {
			out, _, err := h.run(t.Context(), "watch", sub, "--no-reconnect")
			if err == nil {
				t.Errorf("Watch %s against unready server returned nil, want error", sub)
			}
			if out != "" {
				t.Errorf("Watch %s printed to stdout on startup failure: %q", sub, out)
			}
		}
	})

	t.Run("watch_loop_backoff_permanent_errors_and_broken_pipe", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Server-sent Canceled while client ctx is active must reconnect (not silently exit 0).
			ctx, cancel := context.WithCancel(t.Context())
			var errOut bytes.Buffer
			attempts := 0
			err := runWatchLoop(ctx, &errOut, false /* noReconnect */, func(context.Context) (bool, error) {
				attempts++
				if attempts == 1 {
					return false, status.Error(codes.Canceled, "server evicted stream")
				}
				if attempts == 2 {
					return false, status.Error(codes.Unavailable, "restarting")
				}
				cancel()
				return true, errors.New("canceled")
			})
			if err != nil {
				t.Fatalf("runWatchLoop() error = %v, want nil on client cancel", err)
			}
			if attempts != 3 {
				t.Errorf("Attempts = %d, want 3", attempts)
			}

			// Permanent gRPC error fails immediately without retry.
			permAttempts := 0
			permErr := runWatchLoop(t.Context(), &errOut, false /* noReconnect */, func(context.Context) (bool, error) {
				permAttempts++
				return false, status.Error(codes.InvalidArgument, "bad cluster")
			})
			if permErr == nil || permAttempts != 1 {
				t.Errorf("Permanent error = (%v, attempts=%d), want non-nil error with 1 attempt", permErr, permAttempts)
			}

			// Non-retryable stdout write error (broken pipe) terminates immediately.
			pipeAttempts := 0
			pipeErr := runWatchLoop(t.Context(), &errOut, false /* noReconnect */, func(context.Context) (bool, error) {
				pipeAttempts++
				return true, nonRetryableError{err: errors.New("broken pipe")}
			})
			if pipeErr == nil || !strings.Contains(pipeErr.Error(), "broken pipe") || pipeAttempts != 1 {
				t.Errorf("Broken pipe = (%v, attempts=%d), want broken pipe with 1 attempt", pipeErr, pipeAttempts)
			}

			// Kubeconfig load error fails immediately without retrying.
			kubeAttempts := 0
			kubeErr := runWatchLoop(t.Context(), &errOut, false /* noReconnect */, func(context.Context) (bool, error) {
				kubeAttempts++
				return false, fmt.Errorf("%w: missing file", conn.ErrKubeconfig)
			})
			if !errors.Is(kubeErr, conn.ErrKubeconfig) || kubeAttempts != 1 {
				t.Errorf("Kubeconfig error = (%v, attempts=%d), want ErrKubeconfig with 1 attempt", kubeErr, kubeAttempts)
			}
		})
	})
}

func TestDumpAndUICommands(t *testing.T) {
	h := newTestHarness(t)
	h.seedWebPolicy()

	t.Run("dump_single_policy_json_and_yaml", func(t *testing.T) {
		out, _, err := h.run(t.Context(), "dump", "web")
		if err != nil {
			t.Fatalf("Dump web error = %v", err)
		}
		var state map[string]any
		if err := json.Unmarshal([]byte(out), &state); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if _, ok := state["Events"]; !ok {
			t.Errorf("Dump web JSON missing Events key:\n%s", out)
		}

		yamlOut, _, err := h.run(t.Context(), "dump", "web", "-o", "yaml")
		if err != nil {
			t.Fatalf("Dump web -o yaml error = %v", err)
		}
		if !strings.Contains(yamlOut, "pod_name: web-0") {
			t.Errorf("Dump web -o yaml missing pod_name:\n%s", yamlOut)
		}
	})

	t.Run("dump_all_and_not_found_hint", func(t *testing.T) {
		allOut, _, err := h.run(t.Context(), "dump", "--all")
		if err != nil {
			t.Fatalf("Dump --all error = %v", err)
		}
		if !strings.Contains(allOut, "default/prod/web") {
			t.Errorf("Dump --all missing default/prod/web:\n%s", allOut)
		}

		_, _, err = h.run(t.Context(), "dump", "missing")
		if err == nil || !strings.Contains(err.Error(), "not found") || !strings.Contains(err.Error(), "kubectl xas get policies -A") {
			t.Errorf("Dump missing error = %v, want not found with recovery hint", err)
		}
		if got := ExitCode(err); got != ExitRuntimeError {
			t.Errorf("ExitCode(dump missing) = %d, want %d", got, ExitRuntimeError)
		}
	})

	t.Run("dump_validates_policy_ref_before_dialing_http", func(t *testing.T) {
		out, errOut := newSyncBuffer(), newSyncBuffer()
		f := h.factory(out, errOut)
		dialed := false
		f.DialHTTP = func(context.Context, conn.Options, bool) (*conn.Session, error) {
			dialed = true
			return nil, errors.New("unreachable cluster")
		}
		cmd := NewRootCommand(f)
		cmd.SetArgs([]string{"dump", "a/b/c"})
		err := cmd.ExecuteContext(t.Context())
		if dialed {
			t.Errorf("Dump dialed HTTP before validating policy ref")
		}
		if got := ExitCode(err); got != ExitUsageError {
			t.Errorf("ExitCode(dump a/b/c) = %d (err=%v), want %d", got, err, ExitUsageError)
		}
	})

	t.Run("ui_prints_url_exits_on_cancel_and_detects_tunnel_death", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		out, errOut := newSyncBuffer(), newSyncBuffer()
		done := make(chan error, 1)
		go func() {
			done <- h.runWithWriters(ctx, out, errOut, "ui")
		}()
		want := fmt.Sprintf("xAS UI available at %s/ (Ctrl+C to stop)", h.httpSrv.URL)
		out.waitContains(t, want)
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Ui error = %v", err)
		}

		// Direct --http-addr mode prints the URL and exits immediately without blocking.
		directOut, _, err := h.run(t.Context(), "ui", "--http-addr", h.httpSrv.URL)
		if err != nil {
			t.Fatalf("Ui --http-addr error = %v", err)
		}
		wantDirect := fmt.Sprintf("xAS UI available at %s/\n", h.httpSrv.URL)
		if directOut != wantDirect {
			t.Errorf("Ui --http-addr output = %q, want %q", directOut, wantDirect)
		}

		// Simulate port-forward tunnel closing unexpectedly while ui is running.
		tunnelDone := make(chan struct{})
		out2, errOut2 := newSyncBuffer(), newSyncBuffer()
		f := h.factory(out2, errOut2)
		f.PortForwardHTTP = func(context.Context, conn.Options, int) (*conn.Session, error) {
			sess := &conn.Session{
				HTTPBaseURL: h.httpSrv.URL,
				Target:      "pod xas-system/xas-server-0",
			}
			sess.SetTunnelMonitor(tunnelDone, func() error { return errors.New("lost connection to pod") })
			return sess, nil
		}
		cmd2 := NewRootCommand(f)
		cmd2.SetArgs([]string{"ui"})
		uiErrCh := make(chan error, 1)
		go func() {
			uiErrCh <- cmd2.ExecuteContext(t.Context())
		}()
		out2.waitContains(t, want)
		close(tunnelDone)
		uiErr := <-uiErrCh
		if uiErr == nil || !strings.Contains(uiErr.Error(), "lost connection to pod") {
			t.Errorf("Ui after tunnel death error = %v, want tunnel error", uiErr)
		}
	})
}

func TestEmptyStatesAndNoHeaders(t *testing.T) {
	h := newTestHarness(t)
	h.seedWebPolicy()

	t.Run("get_policies_empty_namespace_writes_hint_to_stderr", func(t *testing.T) {
		out, errOut, err := h.run(t.Context(), "get", "policies", "-n", "empty-ns")
		if err != nil {
			t.Fatalf("Get policies -n empty-ns error = %v", err)
		}
		if out != "" {
			t.Errorf("Get policies empty stdout = %q, want empty", out)
		}
		if !strings.Contains(errOut, "try -A") {
			t.Errorf("Get policies empty stderr = %q, want recovery hint", errOut)
		}
	})

	t.Run("no_headers_suppresses_headers_on_tabular_commands", func(t *testing.T) {
		polOut, _, err := h.run(t.Context(), "get", "policies", "--no-headers")
		if err != nil {
			t.Fatalf("Get policies --no-headers error = %v", err)
		}
		if strings.Contains(polOut, "NAMESPACE") || !strings.Contains(polOut, "web") {
			t.Errorf("Get policies --no-headers unexpected:\n%s", polOut)
		}

		wlOut, _, err := h.run(t.Context(), "get", "workload", "web", "--no-headers")
		if err != nil {
			t.Fatalf("Get workload --no-headers error = %v", err)
		}
		if strings.Contains(wlOut, "CONTAINER") || !strings.Contains(wlOut, "web-0") {
			t.Errorf("Get workload --no-headers unexpected:\n%s", wlOut)
		}

		mOut, _, err := h.run(t.Context(), "get", "metrics", "web", "--no-headers")
		if err != nil {
			t.Fatalf("Get metrics --no-headers error = %v", err)
		}
		if strings.Contains(mOut, "Ready Replicas:") || strings.Contains(mOut, "OWNER") || !strings.Contains(mOut, "0.85") {
			t.Errorf("Get metrics --no-headers unexpected:\n%s", mOut)
		}
	})
}

func TestSemanticExitCodes(t *testing.T) {
	h := newTestHarness(t)
	h.seedWebPolicy()

	if got := ExitCode(nil); got != ExitOK {
		t.Errorf("ExitCode(nil) = %d, want %d", got, ExitOK)
	}

	usageCases := []struct {
		name string
		args []string
	}{
		{name: "invalid_output_format", args: []string{"get", "policies", "-o", "xml"}},
		{name: "invalid_grpc_port_zero", args: []string{"get", "policies", "--grpc-port", "0"}},
		{name: "invalid_http_port_high", args: []string{"status", "--http-port", "70000"}},
		{name: "negative_timeout", args: []string{"status", "--timeout", "-1s"}},
		{name: "empty_cluster", args: []string{"status", "--cluster", ""}},
		{name: "unknown_flag", args: []string{"get", "policies", "--nonexistent"}},
		{name: "get_unknown_noun", args: []string{"get", "bogus"}},
		{name: "describe_missing_noun", args: []string{"describe", "web"}},
		{name: "watch_unknown_noun", args: []string{"watch", "pods"}},
		{name: "get_invalid_output_flag", args: []string{"get", "-o", "xml"}},
		{name: "get_policy_all_namespaces_with_name", args: []string{"get", "policy", "-A", "web"}},
		{name: "missing_policy_arg_on_describe", args: []string{"describe", "policy"}},
		{name: "extra_arg_on_status", args: []string{"status", "extra"}},
		{name: "invalid_slice_format", args: []string{"get", "metrics", "web", "--slice", "noequals"}},
		{name: "negative_event_limit", args: []string{"get", "events", "web", "--limit", "-1"}},
		{name: "watch_all_namespaces_with_policy", args: []string{"watch", "events", "-A", "web"}},
		{name: "dump_missing_policy_and_all", args: []string{"dump"}},
		{name: "dump_conflicting_all_and_policy", args: []string{"dump", "--all", "web"}},
		{name: "ui_invalid_local_port", args: []string{"ui", "--local-port", "70000"}},
		{name: "invalid_policy_ref", args: []string{"describe", "policy", "a/b/c"}},
	}
	for _, tc := range usageCases {
		t.Run("usage_"+tc.name, func(t *testing.T) {
			_, _, err := h.run(t.Context(), tc.args...)
			if got := ExitCode(err); got != ExitUsageError {
				t.Errorf("ExitCode(%v) = %d (err=%v), want %d", tc.args, got, err, ExitUsageError)
			}
		})
	}

	t.Run("bare_verb_groups_print_help_with_exit_0", func(t *testing.T) {
		for _, verb := range []string{"get", "describe", "watch"} {
			out, _, err := h.run(t.Context(), verb)
			if err != nil {
				t.Errorf("Bare %q returned error = %v, want nil", verb, err)
			}
			if !strings.Contains(out, "Usage:") {
				t.Errorf("Bare %q stdout missing Usage:\n%s", verb, out)
			}
		}
	})

	t.Run("runtime_not_found_returns_exit_1_with_hint", func(t *testing.T) {
		_, _, err := h.run(t.Context(), "describe", "policy", "missing")
		if got := ExitCode(err); got != ExitRuntimeError {
			t.Errorf("ExitCode(not found) = %d, want %d", got, ExitRuntimeError)
		}
		if err == nil || !strings.Contains(err.Error(), "kubectl xas get policies -A") {
			t.Errorf("NotFound error = %v, want recovery hint", err)
		}
	})

	t.Run("runtime_fail_unready_returns_exit_1", func(t *testing.T) {
		h.httpReady.Store(false)
		h.srv.ready.Store(false)
		_, _, err := h.run(t.Context(), "status", "--fail-unready")
		if got := ExitCode(err); got != ExitRuntimeError {
			t.Errorf("ExitCode(fail-unready) = %d, want %d", got, ExitRuntimeError)
		}
	})
}

func TestEnvVarPrecedence(t *testing.T) {
	h := newTestHarness(t)
	h.srv.putPolicy(&fakePolicyEntry{
		policy: pb.Policy_builder{
			Id: pb.PolicyId_builder{ClusterName: new("eu-west"), Namespace: new("prod"), Name: new("eu-app")}.Build(),
		}.Build(),
	})

	var captured conn.Options
	runWithEnv := func(env map[string]string, args ...string) (string, error) {
		var out, errOut bytes.Buffer
		f := &Factory{
			DialGRPC: func(_ context.Context, opts conn.Options) (*conn.Session, error) {
				captured = opts
				return &conn.Session{GRPCClient: pb.NewXASServerClient(h.grpcConn), Target: "bufnet"}, nil
			},
			OpenCRDClient:    func(conn.Options) (conn.CRDClient, error) { return nil, nil },
			DefaultNamespace: func(conn.Options) string { return "prod" },
			Getenv:           func(k string) string { return env[k] },
			Clock:            h.clk,
			Out:              &out,
			ErrOut:           &errOut,
		}
		cmd := NewRootCommand(f)
		cmd.SetArgs(args)
		err := cmd.ExecuteContext(t.Context())
		return out.String(), err
	}

	env := map[string]string{
		"XAS_ADDR":             "env-grpc:8080",
		"XAS_HTTP_ADDR":        "env-http:9090",
		"XAS_CLUSTER":          "eu-west",
		"XAS_SERVER_NAMESPACE": "custom-xas",
	}

	out, err := runWithEnv(env, "get", "policies")
	if err != nil {
		t.Fatalf("Get policies with env error = %v", err)
	}
	if !strings.Contains(out, "eu-app") {
		t.Errorf("Get policies with XAS_CLUSTER=eu-west output missing eu-app:\n%s", out)
	}
	if captured.Addr != "env-grpc:8080" || captured.HTTPAddr != "env-http:9090" || captured.ServerNamespace != "custom-xas" {
		t.Errorf("Captured conn.Options from env = %+v, want env values", captured)
	}

	// Explicit flags override environment variables.
	_, err = runWithEnv(env, "get", "policies", "--addr", "flag-grpc:8081", "--server-namespace", "flag-ns")
	if err != nil {
		t.Fatalf("Get policies with flag override error = %v", err)
	}
	if captured.Addr != "flag-grpc:8081" || captured.ServerNamespace != "flag-ns" {
		t.Errorf("Captured conn.Options with flag override = %+v, want flag values", captured)
	}
}

func TestVersionAndExamples(t *testing.T) {
	h := newTestHarness(t)

	out, _, err := h.run(t.Context(), "version")
	if err != nil {
		t.Fatalf("Version error = %v", err)
	}
	if !strings.Contains(out, "Client Version:") || !strings.Contains(out, "Go Version:") {
		t.Errorf("Version table output unexpected:\n%s", out)
	}

	jsonOut, _, err := h.run(t.Context(), "version", "-o", "json")
	if err != nil {
		t.Fatalf("Version -o json error = %v", err)
	}
	var vi versionInfo
	if err := json.Unmarshal([]byte(jsonOut), &vi); err != nil {
		t.Fatalf("json.Unmarshal(version) error = %v", err)
	}
	if vi.GoVersion == "" || vi.OS == "" || vi.Arch == "" {
		t.Errorf("VersionInfo = %+v, want non-empty go_version/os/arch", vi)
	}

	root := NewRootCommand(nil)
	if strings.TrimSpace(root.Example) == "" {
		t.Errorf("Root command is missing Example block")
	}
	for _, sub := range root.Commands() {
		if strings.TrimSpace(sub.Example) == "" {
			t.Errorf("Command %q is missing Example block", sub.CommandPath())
		}
		for _, leaf := range sub.Commands() {
			if strings.TrimSpace(leaf.Example) == "" {
				t.Errorf("Subcommand %q is missing Example block", leaf.CommandPath())
			}
		}
	}
}

func TestControlMetricsDeduplicatesMirroredLegacyFields(t *testing.T) {
	h := newTestHarness(t)
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("ppv-app")}.Build()
	// Mirror xas-server's AddControlMetric: both LabelledMetrics and legacy
	// Pod/Container/PodContainer maps contain the same series.
	cm := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(h.clk.Now().Add(-5 * time.Second)),
		ReadyReplicas: new(int32(2)),
		RecommenderControlMetrics: map[string]*pb.ControlMetrics{
			"ppv": pb.ControlMetrics_builder{
				PodContainerMetrics: map[string]*pb.ContainerMetrics{
					"ppv-0": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{Values: map[string]float64{"cpu": 0.05, "memory": 41943040}}.Build(),
						},
					}.Build(),
					"ppv-1": pb.ContainerMetrics_builder{
						ContainerMetrics: map[string]*pb.MetricValues{
							"app": pb.MetricValues_builder{Values: map[string]float64{"cpu": 0.05, "memory": 41943040}}.Build(),
						},
					}.Build(),
				},
				PodMetrics: map[string]*pb.MetricValues{
					"ppv-0": pb.MetricValues_builder{Values: map[string]float64{"pod_cpu": 0.1}}.Build(),
				},
				ContainerMetrics: pb.ContainerMetrics_builder{
					ContainerMetrics: map[string]*pb.MetricValues{
						"app": pb.MetricValues_builder{Values: map[string]float64{"ctr_cpu": 0.2}}.Build(),
					},
				}.Build(),
				LabelledMetrics: []*pb.LabelledControlMetrics{
					pb.LabelledControlMetrics_builder{
						Name:  new("cpu"),
						Value: new(0.05),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("ppv-0")}.Build(),
							pb.MetricLabel_builder{Key: new("xas.dev/container"), Value: new("app")}.Build(),
						},
					}.Build(),
					pb.LabelledControlMetrics_builder{
						Name:  new("cpu"),
						Value: new(0.05),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("ppv-1")}.Build(),
							pb.MetricLabel_builder{Key: new("xas.dev/container"), Value: new("app")}.Build(),
						},
					}.Build(),
					pb.LabelledControlMetrics_builder{
						Name:  new("memory"),
						Value: new(41943040.0),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("ppv-0")}.Build(),
							pb.MetricLabel_builder{Key: new("xas.dev/container"), Value: new("app")}.Build(),
						},
					}.Build(),
					pb.LabelledControlMetrics_builder{
						Name:  new("memory"),
						Value: new(41943040.0),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("ppv-1")}.Build(),
							pb.MetricLabel_builder{Key: new("xas.dev/container"), Value: new("app")}.Build(),
						},
					}.Build(),
					pb.LabelledControlMetrics_builder{
						Name:  new("pod_cpu"),
						Value: new(0.1),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new("xas.dev/pod"), Value: new("ppv-0")}.Build(),
						},
					}.Build(),
					pb.LabelledControlMetrics_builder{
						Name:  new("ctr_cpu"),
						Value: new(0.2),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new("xas.dev/container"), Value: new("app")}.Build(),
						},
					}.Build(),
				},
			}.Build(),
		},
	}.Build()

	h.srv.putPolicy(&fakePolicyEntry{
		policy:         pb.Policy_builder{Id: id}.Build(),
		controlMetrics: cm,
	})

	rows := collectControlMetricRows(cm, "", "", "")
	if len(rows) != 6 {
		t.Fatalf("collectControlMetricRows() returned %d rows, want 6 (no legacy duplicates):\n%+v", len(rows), rows)
	}

	out, _, err := h.run(t.Context(), "get", "metrics", "ppv-app", "-n", "prod", "--no-headers")
	if err != nil {
		t.Fatalf("get metrics error = %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 6 {
		t.Errorf("get metrics printed %d rows, want 6:\n%s", len(lines), out)
	}

	// Watch metrics summary must not duplicate entries or falsely trip the 6-item cap.
	ev := pb.ControlMetricsEvent_builder{
		Id:                        id,
		ReadyReplicas:             new(int32(2)),
		RecommenderControlMetrics: cm.GetRecommenderControlMetrics(),
	}.Build()
	summary := summarizeControlMetricsEvent(ev, false)
	if strings.Contains(summary, "more; use -o wide") {
		t.Errorf("summarizeControlMetricsEvent() falsely truncated 6 unique metrics:\n%s", summary)
	}
	if strings.Count(summary, "ppv/cpu[container=app,pod=ppv-0]=0.05") != 1 {
		t.Errorf("summarizeControlMetricsEvent() duplicated pod-container metric:\n%s", summary)
	}
}
