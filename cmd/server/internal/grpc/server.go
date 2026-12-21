package grpc

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podevent"
)

type Server struct {
	pb.UnimplementedXASServerServer
	store       store.ServerStore
	clock       clock.Clock
	servingDone <-chan struct{}
}

// ServerOption configures optional Server lifecycle behaviors.
type ServerOption func(*Server)

// WithServingContext binds open Watch streams to ctx so canceling ctx on
// shutdown immediately terminates streams with Unavailable.
func WithServingContext(ctx context.Context) ServerOption {
	return func(s *Server) {
		if ctx != nil {
			s.servingDone = ctx.Done()
		}
	}
}

func NewServer(s store.ServerStore, c clock.Clock, opts ...ServerOption) *Server {
	srv := &Server{
		store: s,
		clock: c,
	}
	for _, opt := range opts {
		opt(srv)
	}
	return srv
}

// UnaryReadinessInterceptor rejects all unary RPCs with Unavailable while
// ready is false (e.g. during startup hydration or shutdown).
func UnaryReadinessInterceptor(ready *atomic.Bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !ready.Load() {
			return nil, status.Error(codes.Unavailable, "server is not ready")
		}
		return handler(ctx, req)
	}
}

// StreamReadinessInterceptor rejects all streaming RPCs with Unavailable while
// ready is false.
func StreamReadinessInterceptor(ready *atomic.Bool) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !ready.Load() {
			return status.Error(codes.Unavailable, "server is not ready")
		}
		return handler(srv, ss)
	}
}

// --- Policy Management ---

func (s *Server) CreatePolicy(ctx context.Context, req *pb.CreatePolicyRequest) (*pb.Policy, error) {
	if err := validateCreatePolicyRequest(req); err != nil {
		return nil, err
	}
	created, err := s.store.CreatePolicy(req.GetPolicy().GetId().GetClusterName(), req.GetPolicy())
	if errors.Is(err, store.ErrPolicyAlreadyExists) {
		return nil, status.Error(codes.AlreadyExists, err.Error())
	}
	if errors.Is(err, store.ErrUnknownEtag) {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	if err != nil {
		return nil, err
	}
	s.store.CalculatePolicy(created.GetId())
	return created, nil
}

func (s *Server) UpdatePolicy(ctx context.Context, req *pb.UpdatePolicyRequest) (*pb.Policy, error) {
	if err := validateUpdatePolicyRequest(req); err != nil {
		return nil, err
	}
	updated, err := s.store.UpdatePolicy(req.GetPolicy().GetId().GetClusterName(), req.GetAllowMissing(), req.GetPolicy())
	if errors.Is(err, store.ErrStaleEtag) {
		return nil, status.Error(codes.Aborted, err.Error())
	}
	if errors.Is(err, store.ErrUnknownPolicy) || errors.Is(err, store.ErrUnknownEtag) {
		return nil, status.Error(codes.NotFound, err.Error())
	}

	if err != nil {
		return nil, err
	}
	s.store.CalculatePolicy(updated.GetId())
	return updated, nil
}

func (s *Server) DeletePolicy(ctx context.Context, req *pb.DeletePolicyRequest) (*emptypb.Empty, error) {
	if err := validateDeletePolicyRequest(req); err != nil {
		return nil, err
	}
	if err := s.store.DeletePolicy(req.GetId()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *Server) GetPolicy(ctx context.Context, req *pb.GetPolicyRequest) (*pb.Policy, error) {
	if err := validateGetPolicyRequest(req); err != nil {
		return nil, err
	}
	policy := s.store.GetPolicy(req.GetId())
	if policy == nil {
		return nil, status.Errorf(codes.NotFound, "policy not found")
	}
	return policy, nil
}

func (s *Server) ListPolicies(ctx context.Context, req *pb.ListPoliciesRequest) (*pb.ListPoliciesResponse, error) {
	if err := validateListPoliciesRequest(req); err != nil {
		return nil, err
	}
	cursor, err := decodePageToken(req.GetPageToken(), req.GetClusterName())
	if err != nil {
		return nil, err
	}

	// Sort policies so cursor pagination has a deterministic order across requests.
	policies := slices.Clone(s.store.ListPolicies(req.GetClusterName()))
	slices.SortFunc(policies, comparePolicies)
	policies = policies[startIndex(policies, cursor):]

	size := effectivePageSize(req.GetPageSize())
	if len(policies) <= size {
		// Last page: no next_page_token.
		return pb.ListPoliciesResponse_builder{Policies: policies}.Build(), nil
	}

	page := policies[:size]
	last := page[len(page)-1].GetId()
	token, err := pageCursor{
		Cluster:   req.GetClusterName(),
		Namespace: last.GetNamespace(),
		Name:      last.GetName(),
	}.encode()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encoding page token: %v", err)
	}
	return pb.ListPoliciesResponse_builder{
		Policies:      page,
		NextPageToken: new(token),
	}.Build(), nil
}

func (s *Server) UpdateWorkload(ctx context.Context, req *pb.UpdateWorkloadRequest) (*pb.Workload, error) {
	if err := validateUpdateWorkloadRequest(req); err != nil {
		return nil, err
	}

	if err := s.store.UpdateWorkload(req); err != nil {
		if errors.Is(err, store.ErrUnknownPolicy) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	return req.GetWorkload(), nil
}

// GetControlMetrics returns the policy-wide control metrics of a policy
// together with those owned by each of its recommenders, and the state of the
// workload they were calculated against, so a recommender reads everything it
// needs in a single call.
func (s *Server) GetControlMetrics(ctx context.Context, req *pb.GetControlMetricsRequest) (*pb.GetControlMetricsResponse, error) {
	if err := validateGetControlMetricsRequest(req); err != nil {
		return nil, err
	}
	res, ok := s.store.GetControlMetrics(req.GetId())
	if !ok {
		return nil, status.Errorf(codes.NotFound, "policy not found")
	}
	return res, nil
}

// WatchControlMetrics streams the control metrics of every policy in the
// requested cluster, together with the number of ready replicas they were
// calculated against. The stream stays open until the client cancels it, the
// server shuts down (Unavailable), or the client falls too far behind, in
// which case it is terminated with ResourceExhausted and must be reopened.
func (s *Server) WatchControlMetrics(req *pb.WatchControlMetricsRequest, stream grpc.ServerStreamingServer[pb.ControlMetricsEvent]) error {
	if err := validateWatchControlMetricsRequest(req); err != nil {
		return err
	}
	slog.Debug("WatchControlMetrics: Started", "cluster", req.GetClusterName())
	defer slog.Debug("WatchControlMetrics: Stopped", "cluster", req.GetClusterName())

	events, unwatch := s.store.WatchControlMetrics(req.GetClusterName())
	defer unwatch()

	return serveWatch(s.servingDone, stream, events, func(evt store.ControlMetricEvent) *pb.ControlMetricsEvent {
		return pb.ControlMetricsEvent_builder{
			Id:                        evt.ID,
			ControlMetrics:            evt.ControlMetrics,
			RecommenderControlMetrics: evt.RecommenderControlMetrics,
			ReadyReplicas:             new(evt.ReadyReplicas),
		}.Build()
	})
}

// WatchArbitratedRecommendations streams the arbitrated recommendation of every policy
// in the requested cluster each time it changes, together with its
// explanation and the status of the metrics it was calculated from. The
// stream stays open until the client cancels it, the server shuts down
// (Unavailable), or the client falls too far behind, in which case it is
// terminated with ResourceExhausted and must be reopened.
func (s *Server) WatchArbitratedRecommendations(req *pb.WatchArbitratedRecommendationsRequest, stream grpc.ServerStreamingServer[pb.ArbitratedRecommendationsEvent]) error {
	if err := validateWatchArbitratedRecommendationsRequest(req); err != nil {
		return err
	}
	slog.Debug("WatchArbitratedRecommendations: Started", "cluster", req.GetClusterName())
	defer slog.Debug("WatchArbitratedRecommendations: Stopped", "cluster", req.GetClusterName())

	events, unwatch := s.store.WatchArbitratedRecommendations(req.GetClusterName())
	defer unwatch()

	return serveWatch(s.servingDone, stream, events, func(evt store.RecommendationEvent) *pb.ArbitratedRecommendationsEvent {
		return pb.ArbitratedRecommendationsEvent_builder{
			Id:             evt.ID,
			Recommendation: evt.Recommendation,
			Explanation:    evt.Explanation,
			MetricStatuses: evt.MetricStatuses,
		}.Build()
	})
}

// serveWatch streams the events of a store watch to the client, converting
// each with toResponse, until the client cancels the stream or servingDone
// closes on server shutdown (Unavailable). The headers are sent right away so
// that the client knows the watch is registered. The store closes the events
// channel when the watcher is too slow and events were dropped: the stream is
// then terminated with ResourceExhausted and the client must reopen it.
func serveWatch[E any, R any](servingDone <-chan struct{}, stream grpc.ServerStreamingServer[R], events <-chan E, toResponse func(E) *R) error {
	select {
	case <-servingDone:
		return status.Error(codes.Unavailable, "server shutting down")
	default:
	}

	if err := stream.SendHeader(nil); err != nil {
		return err
	}

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-servingDone:
			return status.Error(codes.Unavailable, "server shutting down")
		case evt, ok := <-events:
			if !ok {
				return status.Errorf(codes.ResourceExhausted, "watcher too slow, events were dropped: reopen the stream")
			}
			if err := stream.Send(toResponse(evt)); err != nil {
				return err
			}
		}
	}
}

func (s *Server) GetWorkload(ctx context.Context, req *pb.GetWorkloadRequest) (*pb.Workload, error) {
	if err := validateGetWorkloadRequest(req); err != nil {
		return nil, err
	}
	workload, ok := s.store.GetWorkload(req.GetId())
	if !ok {
		return nil, status.Errorf(codes.NotFound, "policy not found")
	}
	return workload, nil
}

func (s *Server) UpdateRecommenderState(ctx context.Context, req *pb.UpdateRecommenderStateRequest) (*pb.RecommenderState, error) {
	if err := validateUpdateRecommenderStateRequest(req); err != nil {
		return nil, err
	}
	if req.HasRecommendation() {
		slog.Debug("UpdateRecommenderState", "cluster", req.GetId().GetClusterName(), "policy", req.GetId().GetName(), "recommender", req.GetRecommenderName())
	} else {
		slog.Debug("UpdateRecommenderState: Clearing", "cluster", req.GetId().GetClusterName(), "policy", req.GetId().GetName(), "recommender", req.GetRecommenderName())
	}
	if err := s.store.UpdateRecommenderState(req); err != nil {
		if errors.Is(err, store.ErrUnknownPolicy) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}

	res := pb.RecommenderState_builder{
		Name: new(req.GetRecommenderName()),
	}.Build()
	// Note: We don't necessarily return the full enriched status here unless we fetch it from store
	// For now, let's keep it simple or fetch it if needed by clients.
	// Most clients (recommenders) don't use the response.

	return res, nil
}

func (s *Server) GetArbitratedRecommendation(ctx context.Context, req *pb.GetArbitratedRecommendationRequest) (*pb.ArbitratedRecommendation, error) {
	if err := validateGetArbitratedRecommendationRequest(req); err != nil {
		return nil, err
	}
	rec, ok := s.store.GetArbitratedRecommendation(req.GetId())
	if !ok {
		slog.Debug("GetArbitratedRecommendation: Not Found", "cluster", req.GetId().GetClusterName(), "policy", req.GetId().GetName())
		return nil, status.Errorf(codes.NotFound, "policy not found")
	}
	slog.Debug("GetArbitratedRecommendation: Serving", "cluster", req.GetId().GetClusterName(), "policy", req.GetId().GetName())
	return rec, nil
}

func (s *Server) IngestMetrics(ctx context.Context, req *pb.IngestMetricsRequest) (*pb.IngestMetricsResponse, error) {
	if err := validateIngestMetricsRequest(req); err != nil {
		return nil, err
	}
	slog.Debug("IngestMetrics", "cluster", req.GetClusterName(), "policies", len(req.GetPolicyMetrics()))
	if err := s.store.AddBatch(req); err != nil {
		if errors.Is(err, store.ErrUnknownPolicy) {
			return nil, status.Errorf(codes.NotFound, "%v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	return pb.IngestMetricsResponse_builder{Success: new(true)}.Build(), nil
}

func (s *Server) IngestEvents(ctx context.Context, req *pb.IngestEventsRequest) (*pb.IngestEventsResponse, error) {
	if err := validateIngestEventsRequest(req); err != nil {
		return nil, err
	}
	slog.Debug("IngestEvents", "cluster", req.GetClusterName(), "policies", len(req.GetPolicyEvents()))
	accepted, err := s.store.AddEvents(req)
	if err != nil {
		if errors.Is(err, store.ErrUnknownPolicy) {
			return nil, status.Errorf(codes.NotFound, "%v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	return pb.IngestEventsResponse_builder{Accepted: new(accepted)}.Build(), nil
}

func (s *Server) ListEvents(ctx context.Context, req *pb.ListEventsRequest) (*pb.ListEventsResponse, error) {
	if err := validateListEventsRequest(req); err != nil {
		return nil, err
	}
	cursor, err := decodeEventPageToken(req.GetPageToken(), req.GetId())
	if err != nil {
		return nil, err
	}
	events, retention, ok := s.store.ListEvents(req.GetId())
	if !ok {
		return nil, status.Errorf(codes.NotFound, "policy not found")
	}

	events = events[eventStartIndex(events, cursor):]
	size := effectivePageSize(req.GetPageSize())
	if len(events) <= size {
		return pb.ListEventsResponse_builder{
			Events:         events,
			EventRetention: durationpb.New(retention),
		}.Build(), nil
	}

	page := events[:size]
	last := page[len(page)-1]
	slot := podevent.SlotKeyFor(last)
	token, err := eventPageCursor{
		Cluster:       req.GetId().GetClusterName(),
		Namespace:     req.GetId().GetNamespace(),
		Name:          req.GetId().GetName(),
		Seconds:       last.GetTimestamp().GetSeconds(),
		Nanos:         last.GetTimestamp().GetNanos(),
		EventID:       last.GetId(),
		PodName:       slot.PodName,
		ContainerName: slot.ContainerName,
		Kind:          slot.Kind,
	}.encode()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encoding page token: %v", err)
	}
	return pb.ListEventsResponse_builder{
		Events:         page,
		EventRetention: durationpb.New(retention),
		NextPageToken:  new(token),
	}.Build(), nil
}

func (s *Server) WatchEvents(req *pb.WatchEventsRequest, stream grpc.ServerStreamingServer[pb.WatchEventsResponse]) error {
	if err := validateWatchEventsRequest(req); err != nil {
		return err
	}
	select {
	case <-s.servingDone:
		return status.Error(codes.Unavailable, "server shutting down")
	default:
	}

	slog.Debug("WatchEvents: Started", "cluster", req.GetClusterName())
	defer slog.Debug("WatchEvents: Stopped", "cluster", req.GetClusterName())

	initial, live, unwatch := s.store.WatchEvents(req.GetClusterName())
	defer unwatch()

	if err := stream.SendHeader(nil); err != nil {
		return err
	}

	ctx := stream.Context()
	for _, msg := range initial {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.servingDone:
			return status.Error(codes.Unavailable, "server shutting down")
		default:
		}
		if err := stream.Send(toWatchEventsResponse(msg)); err != nil {
			return err
		}
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.servingDone:
			return status.Error(codes.Unavailable, "server shutting down")
		case msg, ok := <-live:
			if !ok {
				return status.Errorf(codes.ResourceExhausted, "watcher too slow, events were dropped: reopen the stream")
			}
			if err := stream.Send(toWatchEventsResponse(msg)); err != nil {
				return err
			}
		}
	}
}

func toWatchEventsResponse(msg store.PodEventWatchMsg) *pb.WatchEventsResponse {
	b := pb.WatchEventsResponse_builder{}
	if msg.Retention > 0 {
		b.EventRetention = durationpb.New(msg.Retention)
	}
	switch {
	case msg.Synced:
		b.Synced = pb.WatchEventsSynced_builder{}.Build()
	case msg.PolicyDeleted != nil:
		b.PolicyDeleted = msg.PolicyDeleted
	case msg.AddedID != nil:
		b.Added = pb.PolicyEventsAdded_builder{
			Id:     msg.AddedID,
			Events: msg.Added,
		}.Build()
	}
	return b.Build()
}
