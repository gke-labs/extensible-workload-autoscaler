package grpc_test

import (
	stdcmp "cmp"
	"context"
	"fmt"
	"math"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	servergrpc "github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

const bufSizeFunctional = 1024 * 1024

func cmpMetricLabel(a, b *pb.MetricLabel) int {
	if c := stdcmp.Compare(a.GetKey(), b.GetKey()); c != 0 {
		return c
	}
	return stdcmp.Compare(a.GetValue(), b.GetValue())
}

var sortLabelledMetrics = cmp.Options{
	protocmp.SortRepeated(func(a, b *pb.MetricLabel) bool {
		return cmpMetricLabel(a, b) < 0
	}),
	protocmp.SortRepeated(func(a, b *pb.LabelledControlMetrics) bool {
		if a.GetName() != b.GetName() {
			return a.GetName() < b.GetName()
		}
		al := slices.Clone(a.GetLabels())
		bl := slices.Clone(b.GetLabels())
		slices.SortFunc(al, cmpMetricLabel)
		slices.SortFunc(bl, cmpMetricLabel)
		return slices.CompareFunc(al, bl, cmpMetricLabel) < 0
	}),
}

func setupFunctionalGRPCServer(t *testing.T, c clock.Clock) (*store.MemoryStore, pb.XASServerClient, func()) {
	lis := bufconn.Listen(bufSizeFunctional)
	memStore := store.NewMemoryStoreWithClock(c)
	srv := servergrpc.NewServer(memStore, c)

	s := grpc.NewServer()
	pb.RegisterXASServerServer(s, srv)
	go func() {
		if err := s.Serve(lis); err != nil {
			// s.Serve returns error on Stop/Close, which is expected
		}
	}()

	bufDialer := func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}

	ctx := context.Background()
	conn, err := grpc.DialContext(ctx, "bufnet", grpc.WithContextDialer(bufDialer), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial bufnet: %v", err)
	}
	client := pb.NewXASServerClient(conn)

	cleanup := func() {
		conn.Close()
		s.Stop()
	}

	return memStore, client, cleanup
}

// --- UpdatePolicy ---

func TestUpdatePolicy_InvalidID(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	tests := []struct {
		name string
		id   *pb.PolicyId
	}{
		{"Missing Cluster", pb.PolicyId_builder{Namespace: new("ns"), Name: new("name")}.Build()},
		{"Missing Namespace", pb.PolicyId_builder{ClusterName: new("c1"), Name: new("name")}.Build()},
		{"Missing Name", pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns")}.Build()},
		{"Empty ID", &pb.PolicyId{}},
		{"Nil ID", nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.UpdatePolicy(ctx, pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: tc.id}.Build(),
			}.Build())
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("Expected InvalidArgument, got %v", err)
			}
		})
	}
}

func TestUpdatePolicy_Validation(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	req := pb.UpdatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("m1"),
				}.Build(),
			},
		}.Build(),
	}.Build()

	_, err := client.UpdatePolicy(ctx, req)
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument for missing intent, got %v", err)
	}

	for name, eligibility := range map[string]*pb.MetricDefinition_Eligibility{
		"a negative startup grace period":                 pb.MetricDefinition_Eligibility_builder{StartupGracePeriod: durationpb.New(-time.Second)}.Build(),
		"a startup grace period with the startup samples": pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true), StartupGracePeriod: durationpb.New(time.Minute)}.Build(),
	} {
		req = pb.UpdatePolicyRequest_builder{
			Policy: pb.Policy_builder{
				Id: id,
				Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{
					Name: new("m1"), Eligibility: eligibility, Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build(),
				}.Build()},
			}.Build(),
		}.Build()
		_, err = client.UpdatePolicy(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("Expected InvalidArgument for %s, got %v", name, err)
		}
	}
}

func TestUpdatePolicy_CrossCluster(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id1 := pb.PolicyId_builder{ClusterName: new("cluster-1"), Namespace: new("default"), Name: new("policy")}.Build()
	id2 := pb.PolicyId_builder{ClusterName: new("cluster-2"), Namespace: new("default"), Name: new("policy")}.Build()

	p1 := pb.Policy_builder{Id: id1, MinReplicas: new(int32(1))}.Build()
	p2 := pb.Policy_builder{Id: id2, MinReplicas: new(int32(5))}.Build()

	mustUpdatePolicy(t, client, p1)
	mustUpdatePolicy(t, client, p2)

	resp1, _ := client.ListPolicies(ctx, pb.ListPoliciesRequest_builder{ClusterName: new("cluster-1")}.Build())
	if diff := cmp.Diff(pb.ListPoliciesResponse_builder{Policies: []*pb.Policy{p1}}.Build(), resp1, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), ignoreEtag); diff != "" {
		t.Errorf("Cluster 1 mismatch (-want +got):\n%s", diff)
	}

	resp2, _ := client.ListPolicies(ctx, pb.ListPoliciesRequest_builder{ClusterName: new("cluster-2")}.Build())
	if diff := cmp.Diff(pb.ListPoliciesResponse_builder{Policies: []*pb.Policy{p2}}.Build(), resp2, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), ignoreEtag); diff != "" {
		t.Errorf("Cluster 2 mismatch (-want +got):\n%s", diff)
	}
}

func TestUpdatePolicy_FullUpdate(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	p1 := pb.Policy_builder{
		Id:          id,
		MinReplicas: new(int32(1)),
		MaxReplicas: new(int32(10)),
		Workload:    pb.WorkloadRef_builder{Name: new("app1")}.Build(),
		Metrics:     []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("cpu"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build()}.Build()},
	}.Build()

	stored := mustUpdatePolicy(t, client, p1)

	p2 := pb.Policy_builder{
		Id:          id,
		MinReplicas: new(int32(2)),
		MaxReplicas: new(int32(20)),
		Workload:    pb.WorkloadRef_builder{Name: new("app2")}.Build(),
		Metrics:     []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("cpu"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build()}.Build()},
		Etag:        new(stored.GetEtag()),
	}.Build()
	mustUpdatePolicy(t, client, p2)

	resp, _ := client.ListPolicies(ctx, pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build())
	if diff := cmp.Diff(pb.ListPoliciesResponse_builder{Policies: []*pb.Policy{p2}}.Build(), resp, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), ignoreEtag); diff != "" {
		t.Errorf("Policy update mismatch (-want +got):\n%s", diff)
	}
}

// --- GetPolicy & CreatePolicy ---

func TestGetPolicy_GRPC(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.GetPolicy(ctx, pb.GetPolicyRequest_builder{Id: &pb.PolicyId{}}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetPolicy(empty ID) code = %v, want InvalidArgument", status.Code(err))
	}

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	_, err = client.GetPolicy(ctx, pb.GetPolicyRequest_builder{Id: id}.Build())
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetPolicy(missing) code = %v, want NotFound", status.Code(err))
	}

	created, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{Id: id, MinReplicas: new(int32(2)), MaxReplicas: new(int32(8))}.Build(),
	}.Build())
	if err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}

	got, err := client.GetPolicy(ctx, pb.GetPolicyRequest_builder{Id: id}.Build())
	if err != nil {
		t.Fatalf("GetPolicy() error = %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("GetPolicy() mismatch (-want +got):\n%s", diff)
	}
}

func TestCreatePolicy_GRPC(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{Policy: pb.Policy_builder{Id: &pb.PolicyId{}}.Build()}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreatePolicy(empty ID) code = %v, want InvalidArgument", status.Code(err))
	}

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	_, err = client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{Id: id, Etag: new("some-etag")}.Build(),
	}.Build())
	if status.Code(err) != codes.NotFound {
		t.Errorf("CreatePolicy(with etag) code = %v, want NotFound", status.Code(err))
	}

	created, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{Id: id, MaxReplicas: new(int32(10))}.Build(),
	}.Build())
	if err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}
	if created.GetEtag() == "" {
		t.Error("CreatePolicy() returned an empty ETag")
	}

	_, err = client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{Id: id, MaxReplicas: new(int32(20))}.Build(),
	}.Build())
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreatePolicy(duplicate) code = %v, want AlreadyExists", status.Code(err))
	}
}

// --- DeletePolicy ---

func TestDeletePolicy_InvalidID(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.DeletePolicy(ctx, pb.DeletePolicyRequest_builder{Id: &pb.PolicyId{}}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestDeletePolicy_Effective(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{Policy: pb.Policy_builder{Id: id}.Build()}.Build())

	client.DeletePolicy(ctx, pb.DeletePolicyRequest_builder{Id: id}.Build())

	resp, _ := client.ListPolicies(ctx, pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build())
	if diff := cmp.Diff(&pb.ListPoliciesResponse{}, resp, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("Expected empty response after delete (-want +got):\n%s", diff)
	}
}

func TestDeletePolicy_Idempotent(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	_, err := client.DeletePolicy(ctx, pb.DeletePolicyRequest_builder{Id: id}.Build())
	if err != nil {
		t.Errorf("First delete failed: %v", err)
	}
	_, err = client.DeletePolicy(ctx, pb.DeletePolicyRequest_builder{Id: id}.Build())
	if err != nil {
		t.Errorf("Second delete failed: %v", err)
	}
}

// --- ListPolicies ---

func TestListPolicies_InvalidCluster(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.ListPolicies(ctx, pb.ListPoliciesRequest_builder{ClusterName: new("")}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestListPolicies_Filtering(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	p1 := pb.Policy_builder{Id: pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()}.Build()
	p2 := pb.Policy_builder{Id: pb.PolicyId_builder{ClusterName: new("c2"), Namespace: new("ns"), Name: new("p2")}.Build()}.Build()

	mustUpdatePolicy(t, client, p1)
	mustUpdatePolicy(t, client, p2)

	resp, _ := client.ListPolicies(ctx, pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build())
	if diff := cmp.Diff(pb.ListPoliciesResponse_builder{Policies: []*pb.Policy{p1}}.Build(), resp, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), ignoreEtag); diff != "" {
		t.Errorf("ListPolicies filtering mismatch (-want +got):\n%s", diff)
	}
}

func TestListPolicies_Empty(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	resp, _ := client.ListPolicies(ctx, pb.ListPoliciesRequest_builder{ClusterName: new("non-existent")}.Build())
	if diff := cmp.Diff(&pb.ListPoliciesResponse{}, resp, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("Expected empty response for non-existent cluster (-want +got):\n%s", diff)
	}
}

// --- ListPolicies pagination ---

// createPolicies stores policies c1/default/<name> for each name.
func createPolicies(t *testing.T, client pb.XASServerClient, names ...string) {
	t.Helper()
	for _, name := range names {
		mustUpdatePolicy(t, client, pb.Policy_builder{Id: pb.PolicyId_builder{
			ClusterName: new("c1"), Namespace: new("default"), Name: new(name),
		}.Build()}.Build())
	}
}

// listPage calls ListPolicies on c1 and returns the policy names and the next
// page token.
func listPage(t *testing.T, client pb.XASServerClient, size int32, token string) ([]string, string) {
	t.Helper()
	resp, err := client.ListPolicies(context.Background(), pb.ListPoliciesRequest_builder{
		ClusterName: new("c1"), PageSize: new(size), PageToken: new(token),
	}.Build())
	if err != nil {
		t.Fatalf("ListPolicies(size=%d, token=%q) failed: %v", size, token, err)
	}
	var names []string
	for _, p := range resp.GetPolicies() {
		names = append(names, p.GetId().GetName())
	}
	return names, resp.GetNextPageToken()
}

func TestListPolicies_Pagination(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	createPolicies(t, client, "e", "c", "a", "d", "b")

	var pages [][]string
	token := ""
	for {
		names, next := listPage(t, client, 2, token)
		pages = append(pages, names)
		if next == "" {
			break
		}
		token = next
	}
	want := [][]string{{"a", "b"}, {"c", "d"}, {"e"}}
	if diff := cmp.Diff(want, pages); diff != "" {
		t.Errorf("pages mismatch (-want +got):\n%s", diff)
	}
}

func TestListPolicies_PaginationSortsAcrossNamespacesAndNames(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	for _, id := range [][2]string{
		{"prod", "api"},
		{"default", "web"},
		{"prod", "web"},
		{"default", "api"},
	} {
		mustUpdatePolicy(t, client, pb.Policy_builder{Id: pb.PolicyId_builder{
			ClusterName: new("c1"), Namespace: new(id[0]), Name: new(id[1]),
		}.Build()}.Build())
	}

	var pages [][]string
	token := ""
	for {
		resp, err := client.ListPolicies(context.Background(), pb.ListPoliciesRequest_builder{
			ClusterName: new("c1"), PageSize: new(int32(2)), PageToken: new(token),
		}.Build())
		if err != nil {
			t.Fatalf("ListPolicies(token=%q) failed: %v", token, err)
		}
		var page []string
		for _, p := range resp.GetPolicies() {
			page = append(page, p.GetId().GetNamespace()+"/"+p.GetId().GetName())
		}
		pages = append(pages, page)
		if resp.GetNextPageToken() == "" {
			break
		}
		token = resp.GetNextPageToken()
	}

	want := [][]string{
		{"default/api", "default/web"},
		{"prod/api", "prod/web"},
	}
	if diff := cmp.Diff(want, pages); diff != "" {
		t.Errorf("pages mismatch (-want +got):\n%s", diff)
	}
}

func TestListPolicies_PaginationExactFit(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	createPolicies(t, client, "a", "b")

	names, next := listPage(t, client, 2, "")
	if diff := cmp.Diff([]string{"a", "b"}, names); diff != "" {
		t.Errorf("page mismatch (-want +got):\n%s", diff)
	}
	if next != "" {
		t.Errorf("next_page_token = %q, want empty when all policies fit in one page", next)
	}
}

func TestListPolicies_PaginationCursorDeleted(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	createPolicies(t, client, "a", "b", "c", "d")

	names, token := listPage(t, client, 2, "")
	if diff := cmp.Diff([]string{"a", "b"}, names); diff != "" {
		t.Fatalf("page 1 mismatch (-want +got):\n%s", diff)
	}
	// Delete the cursor's policy and one before it between the two pages.
	for _, name := range []string{"a", "b"} {
		if _, err := client.DeletePolicy(context.Background(), pb.DeletePolicyRequest_builder{Id: pb.PolicyId_builder{
			ClusterName: new("c1"), Namespace: new("default"), Name: new(name),
		}.Build()}.Build()); err != nil {
			t.Fatalf("DeletePolicy(%s) failed: %v", name, err)
		}
	}
	names, next := listPage(t, client, 2, token)
	if diff := cmp.Diff([]string{"c", "d"}, names); diff != "" {
		t.Errorf("page 2 mismatch (-want +got):\n%s", diff)
	}
	if next != "" {
		t.Errorf("next_page_token = %q, want empty", next)
	}
}

func TestListPolicies_PaginationDefaultAndMaxPageSize(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	var names []string
	for i := range 1001 {
		names = append(names, fmt.Sprintf("p%04d", i))
	}
	createPolicies(t, client, names...)

	tests := []struct {
		size int32
		want int
	}{
		{size: 0, want: 100},
		{size: 5000, want: 1000},
	}
	for _, tc := range tests {
		got, next := listPage(t, client, tc.size, "")
		if len(got) != tc.want || next == "" {
			t.Errorf("ListPolicies(size=%d) = %d policies, token %q; want %d policies and a token", tc.size, len(got), next, tc.want)
		}
	}
}

func TestListPolicies_PaginationInvalidArgument(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	createPolicies(t, client, "a", "b", "c")
	_, c1Token := listPage(t, client, 1, "")

	tests := []struct {
		name string
		req  *pb.ListPoliciesRequest
	}{
		{
			name: "negative page_size",
			req:  pb.ListPoliciesRequest_builder{ClusterName: new("c1"), PageSize: new(int32(-1))}.Build(),
		},
		{
			name: "garbage page_token",
			req:  pb.ListPoliciesRequest_builder{ClusterName: new("c1"), PageToken: new("%%%")}.Build(),
		},
		{
			name: "page_token from another cluster",
			req:  pb.ListPoliciesRequest_builder{ClusterName: new("c2"), PageToken: new(c1Token)}.Build(),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.ListPolicies(context.Background(), tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("ListPolicies() error = %v, want InvalidArgument", err)
			}
		})
	}
}

// --- UpdateWorkload ---

func TestUpdateWorkload_InvalidID(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id:       pb.PolicyId_builder{ClusterName: new("")}.Build(),
		Workload: &pb.Workload{},
	}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestUpdateWorkload_NotFound(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id:       pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("non-existent")}.Build(),
		Workload: &pb.Workload{},
	}.Build())
	if status.Code(err) != codes.NotFound {
		t.Errorf("Expected NotFound, got %v", err)
	}
}

func TestUpdateWorkload_InvalidPodState(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{Policy: pb.Policy_builder{Id: id}.Build()}.Build())

	_, err := client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("")}.Build()}, // Missing Name
		}.Build(),
	}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument for missing pod name, got %v", err)
	}
}

// --- GetControlMetrics ---

func TestGetControlMetrics_InvalidID(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.GetControlMetrics(ctx, pb.GetControlMetricsRequest_builder{Id: &pb.PolicyId{}}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestGetControlMetrics_NotFound(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.GetControlMetrics(ctx, pb.GetControlMetricsRequest_builder{
		Id: pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("non-existent")}.Build(),
	}.Build())
	if status.Code(err) != codes.NotFound {
		t.Errorf("Expected NotFound, got %v", err)
	}
}

func TestGetControlMetrics_Aggregation(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("g_avg"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("c_sum"), Rate: pb.Rate_builder{Window: durationpb.New(time.Minute), Aggregation: new("Sum")}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("h_p99"), Distribution: pb.Distribution_builder{Percentile: new("p99"), Aggregation: new("Max")}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	// T0 for counter
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("c_sum"), Gauge: new(float64(0))}.Build(), pb.MetricSample_builder{Name: new("h_p99"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 0, "+Inf": 0}}.Build()}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("p2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("c_sum"), Gauge: new(float64(0))}.Build(), pb.MetricSample_builder{Name: new("h_p99"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 0, "+Inf": 0}}.Build()}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	clk.Advance(10 * time.Second)
	ts = clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("g_avg"), Gauge: new(float64(10))}.Build(),
					pb.MetricSample_builder{Name: new("c_sum"), Gauge: new(float64(10))}.Build(), // Diff=10, Rate=1.0
					pb.MetricSample_builder{Name: new("h_p99"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 99, "+Inf": 100}}.Build()}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("p2"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("g_avg"), Gauge: new(float64(30))}.Build(),
					pb.MetricSample_builder{Name: new("c_sum"), Gauge: new(float64(20))}.Build(), // Diff=20, Rate=2.0
					pb.MetricSample_builder{Name: new("h_p99"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 99, "+Inf": 100}}.Build()}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{
				"g_avg": 20.0, // (10+30)/2
				"c_sum": 3.0,  // (1.0+2.0)
				"h_p99": 1.0,  // P99 in [0, 1.0]
			},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestGetControlMetrics_PodScope(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu_global"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(), Scope: new("Global")}.Build(),
				pb.MetricDefinition_builder{Name: new("cpu_pod"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(), Scope: new("Pod")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("pod2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_global"), Gauge: new(float64(10))}.Build(),
					pb.MetricSample_builder{Name: new("cpu_pod"), Gauge: new(float64(10))}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod2"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_global"), Gauge: new(float64(30))}.Build(),
					pb.MetricSample_builder{Name: new("cpu_pod"), Gauge: new(float64(30))}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{
				"cpu_global": 20.0, // Aggregated: (10 + 30) / 2
				// cpu_pod should NOT be in Values
			},
			PodMetrics: map[string]*pb.MetricValues{
				"pod1": pb.MetricValues_builder{Values: map[string]float64{"cpu_pod": 10.0}}.Build(),
				"pod2": pb.MetricValues_builder{Values: map[string]float64{"cpu_pod": 30.0}}.Build(),
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu_pod"),
					Value: new(10.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu_pod"),
					Value: new(30.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod2")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()

	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics with Pod scope mismatch (-want +got):\n%s", diff)
	}
}

func TestGetControlMetrics_PodContainerScope(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(), Scope: new("PodContainer")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("pod2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(2))}.Build()}}.Build(),
				// pod2 reports at the pod level only.
				pb.MetricBatch_builder{PodName: new("pod2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(30))}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{},
			PodMetrics: map[string]*pb.MetricValues{
				// pod1's container samples are only reported per container, not per-pod.
				// pod2's sample has no container, so it stays pod-level.
				"pod2": pb.MetricValues_builder{Values: map[string]float64{"cpu": 30.0}}.Build(),
			},
			PodContainerMetrics: map[string]*pb.ContainerMetrics{
				"pod1": pb.ContainerMetrics_builder{
					ContainerMetrics: map[string]*pb.MetricValues{
						"app":     pb.MetricValues_builder{Values: map[string]float64{"cpu": 10.0}}.Build(),
						"sidecar": pb.MetricValues_builder{Values: map[string]float64{"cpu": 2.0}}.Build(),
					},
				}.Build(),
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu"),
					Value: new(10.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu"),
					Value: new(2.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Container), Value: new("sidecar")}.Build(),
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu"),
					Value: new(30.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod2")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()

	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics with PodContainer scope mismatch (-want +got):\n%s", diff)
	}
}

// TestGetControlMetrics_ContainerScope verifies that a "Container" scoped
// metric reports one value per container name, averaged over the pods, and
// leaves the per-pod views empty.
func TestGetControlMetrics_ContainerScope(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(), Scope: new("Container")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("pod2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(2))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod2"), ContainerName: new("app"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(30))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod2"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(6))}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{},
			ContainerMetrics: pb.ContainerMetrics_builder{
				ContainerMetrics: map[string]*pb.MetricValues{
					// Averaged across both pods: app (10+30)/2, sidecar (2+6)/2.
					"app":     pb.MetricValues_builder{Values: map[string]float64{"cpu": 20.0}}.Build(),
					"sidecar": pb.MetricValues_builder{Values: map[string]float64{"cpu": 4.0}}.Build(),
				},
			}.Build(),
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu"),
					Value: new(20.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu"),
					Value: new(4.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Container), Value: new("sidecar")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()

	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics with Container scope mismatch (-want +got):\n%s", diff)
	}
}

// TestGetControlMetrics_ContainerScopeAveragesOverReportingPodsOnly verifies
// that a container running in only some of the pods is averaged over just
// those pods, rather than being diluted by the pods that do not report it.
func TestGetControlMetrics_ContainerScopeAveragesOverReportingPodsOnly(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(), Scope: new("Container")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("pod2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod2"), ContainerName: new("app"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(30))}.Build()}}.Build(),
				// Only pod1 runs the sidecar.
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(7))}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{},
			ContainerMetrics: pb.ContainerMetrics_builder{
				ContainerMetrics: map[string]*pb.MetricValues{
					"app": pb.MetricValues_builder{Values: map[string]float64{"cpu": 20.0}}.Build(),
					// Averaged over pod1 only, not halved by pod2.
					"sidecar": pb.MetricValues_builder{Values: map[string]float64{"cpu": 7.0}}.Build(),
				},
			}.Build(),
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu"),
					Value: new(20.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu"),
					Value: new(7.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Container), Value: new("sidecar")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()

	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics with Container scope mismatch (-want +got):\n%s", diff)
	}
}

// TestGetControlMetrics_PodScopeOmitsContainerBreakdown verifies that a "Pod"
// scoped metric sums container-tagged samples into the pod value without
// exposing the per-container breakdown. That breakdown is reserved for the
// "PodContainer" scope.
func TestGetControlMetrics_PodScopeOmitsContainerBreakdown(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("cpu"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(), Scope: new("Pod")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build()},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(float64(2))}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{},
			PodMetrics: map[string]*pb.MetricValues{
				// Container samples are summed, but not broken out individually.
				"pod1": pb.MetricValues_builder{Values: map[string]float64{"cpu": 12.0}}.Build(),
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu"),
					Value: new(12.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()

	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics with Pod scope mismatch (-want +got):\n%s", diff)
	}
}

func TestGetControlMetrics_PodEligibility(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(10000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id:      id,
			Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("m1"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build()},
		}.Build(),
	}.Build())

	start := timestamppb.New(time.Unix(1000, 0))
	at := func(offset time.Duration) *timestamppb.Timestamp {
		return timestamppb.New(time.Unix(1000, 0).Add(offset))
	}
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("pod-ready"), Phase: new("Running"), StartTime: start, IsReady: new(true), ReadyLastTransitionTime: at(10 * time.Second)}.Build(),
				// Was ready, and became unready later in its life (e.g. its
				// readiness probe fails under load): still eligible.
				pb.PodState_builder{Name: new("pod-unready-later"), Phase: new("Running"), StartTime: start, IsReady: new(false), ReadyLastTransitionTime: at(time.Hour)}.Build(),
				// Its Ready condition has been false since it started.
				pb.PodState_builder{Name: new("pod-never-ready"), Phase: new("Running"), StartTime: start, IsReady: new(false), ReadyLastTransitionTime: at(time.Second)}.Build(),
				pb.PodState_builder{Name: new("pod-pending"), Phase: new("Pending")}.Build(),
				pb.PodState_builder{Name: new("pod-succeeded"), Phase: new("Succeeded"), StartTime: start, IsReady: new(false), ReadyLastTransitionTime: at(time.Hour)}.Build(),
			},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod-ready"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod-unready-later"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(20))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod-never-ready"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(100))}.Build()}}.Build(), // Should be ignored
				pb.MetricBatch_builder{PodName: new("pod-pending"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(200))}.Build()}}.Build(),     // Should be ignored
				pb.MetricBatch_builder{PodName: new("pod-succeeded"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(300))}.Build()}}.Build(),   // Should be ignored
				pb.MetricBatch_builder{PodName: new("pod-unknown"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(50))}.Build()}}.Build(),      // Should be ignored
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"m1": 30},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

// Terminating pods are not eligible, even while they are still ready.
func TestGetControlMetrics_TerminatingPod(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(10000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id:      id,
			Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("m1"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build()},
		}.Build(),
	}.Build())

	start := timestamppb.New(time.Unix(1000, 0))
	ready := timestamppb.New(time.Unix(1010, 0))
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("pod-ready"), Phase: new("Running"), StartTime: start, IsReady: new(true), ReadyLastTransitionTime: ready}.Build(),
				pb.PodState_builder{Name: new("pod-terminating"), Phase: new("Running"), StartTime: start, IsReady: new(true), ReadyLastTransitionTime: ready, DeletionTimestamp: timestamppb.New(time.Unix(5000, 0))}.Build(),
			},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod-ready"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod-terminating"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(100))}.Build()}}.Build(), // Should be ignored
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"m1": 10},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

// The samples of the pods that aren't eligible are dropped when they are
// ingested. This matters most for the global decaying distributions: all
// their samples feed one workload-wide histogram, where they can't be told
// apart afterwards.
func TestIngestMetrics_GlobalDeprecatedDecayingDistributionIgnoresNonEligiblePods(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(10000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{
				Name: new("m_max"), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{HalfLife: durationpb.New(time.Hour), BucketSize: new("1"), Percentile: new("p100")}.Build(),
			}.Build()},
		}.Build(),
	}.Build())

	start := timestamppb.New(time.Unix(1000, 0))
	at := func(offset time.Duration) *timestamppb.Timestamp {
		return timestamppb.New(time.Unix(1000, 0).Add(offset))
	}
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{
			pb.PodState_builder{Name: new("pod-ready"), Phase: new("Running"), StartTime: start, IsReady: new(true), ReadyLastTransitionTime: at(10 * time.Second)}.Build(),
			// Was ready, became unready later: eligible.
			pb.PodState_builder{Name: new("pod-unready-later"), Phase: new("Running"), StartTime: start, IsReady: new(false), ReadyLastTransitionTime: at(time.Hour)}.Build(),
			// Still starting up: not eligible.
			pb.PodState_builder{Name: new("pod-never-ready"), Phase: new("Running"), StartTime: start, IsReady: new(false), ReadyLastTransitionTime: at(time.Second)}.Build(),
		}}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod-ready"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_max"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod-unready-later"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_max"), Gauge: new(float64(20))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod-never-ready"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_max"), Gauge: new(float64(100))}.Build()}}.Build(), // Should be ignored
				pb.MetricBatch_builder{PodName: new("pod-unknown"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_max"), Gauge: new(float64(200))}.Build()}}.Build(),     // Should be ignored
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	// The p100 is the upper bound of the bucket of the largest eligible
	// sample (20, in a bucket of size 1).
	if got := res.GetControlMetrics().GetValues()["m_max"]; math.Abs(got-21) > 1e-9 {
		t.Errorf("m_max = %v, want 21 (the never-ready and unknown pods' samples must be ignored)", got)
	}
}

// The samples of a pod are dropped until the workload reports it: eligibility
// is decided when they are ingested, for every metric.
func TestIngestMetrics_IgnoresSamplesOfPodsNotReportedYet(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(10000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id:      id,
			Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("m1"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build()},
		}.Build(),
	}.Build())
	ingest := func(value float64) {
		t.Helper()
		if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
			PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
				Namespace: new("ns"), Name: new("p1"),
				Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-new"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(value)}.Build()}}.Build()},
			}.Build()},
		}.Build()); err != nil {
			t.Fatalf("IngestMetrics() = %v", err)
		}
	}

	// Before the workload reports the pod: dropped.
	ingest(10)
	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)
	if _, ok := res.GetControlMetrics().GetValues()["m1"]; ok {
		t.Errorf("m1 = %v, want no value before the workload reports the pod", res.GetControlMetrics().GetValues()["m1"])
	}

	// Once reported: the next samples count.
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id:       id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-new"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())
	ingest(20)
	memStore.CalculateAll()
	res = getControlMetrics(t, ctx, client, id)
	if got := res.GetControlMetrics().GetValues()["m1"]; got != 20 {
		t.Errorf("m1 = %v, want 20", got)
	}
}

// A metric whose startup samples are eligible considers the samples of every
// pod of the workload, whatever its readiness or deletion state, as the VPA
// does. Only the pods the workload doesn't report are ignored.
func TestGetControlMetrics_StartupSamples(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(10000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("m_exclude"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("m_include"), Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
				// The global decaying distributions drop the samples when
				// they are ingested, rather than filtering the series.
				pb.MetricDefinition_builder{Name: new("m_include_max"), Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{HalfLife: durationpb.New(time.Hour), BucketSize: new("1"), Percentile: new("p100")}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	start := timestamppb.New(time.Unix(1000, 0))
	at := func(offset time.Duration) *timestamppb.Timestamp {
		return timestamppb.New(time.Unix(1000, 0).Add(offset))
	}
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{
			pb.PodState_builder{Name: new("pod-ready"), Phase: new("Running"), StartTime: start, IsReady: new(true), ReadyLastTransitionTime: at(10 * time.Second)}.Build(),
			// Still starting up.
			pb.PodState_builder{Name: new("pod-never-ready"), Phase: new("Running"), StartTime: start, IsReady: new(false), ReadyLastTransitionTime: at(time.Second)}.Build(),
			// Shutting down.
			pb.PodState_builder{Name: new("pod-terminating"), Phase: new("Running"), StartTime: start, IsReady: new(true), ReadyLastTransitionTime: at(10 * time.Second), DeletionTimestamp: at(2 * time.Hour)}.Build(),
		}}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	batch := func(pod string, value float64) *pb.MetricBatch {
		return pb.MetricBatch_builder{PodName: new(pod), Samples: []*pb.MetricSample{
			pb.MetricSample_builder{Name: new("m_exclude"), Gauge: new(value)}.Build(),
			pb.MetricSample_builder{Name: new("m_include"), Gauge: new(value)}.Build(),
			pb.MetricSample_builder{Name: new("m_include_max"), Gauge: new(value)}.Build(),
		}}.Build()
	}
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				batch("pod-ready", 1),
				batch("pod-never-ready", 10),
				batch("pod-terminating", 100),
				batch("pod-unknown", 1000), // Always ignored
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantValues := map[string]float64{
		"m_exclude":     1,
		"m_include":     111,
		"m_include_max": 101, // The upper bound of the bucket of 100.
	}
	if diff := cmp.Diff(wantValues, res.GetControlMetrics().GetValues()); diff != "" {
		t.Errorf("ControlMetrics.Values mismatch (-want +got):\n%s", diff)
	}
	// The replica count isn't affected: it is a property of the workload.
	if res.GetReadyReplicas() != 1 {
		t.Errorf("ReadyReplicas = %d, want 1", res.GetReadyReplicas())
	}
}

// With a startup grace period, a metric ignores the samples of a pod until
// the period has elapsed since the pod started, even once it is ready: they
// are dropped when ingested. The other metrics, and the replica count, are not
// affected.
func TestGetControlMetrics_StartupGracePeriod(t *testing.T) {
	// Both pods started at t=1000 and became ready at t=1010. The grace
	// period is 5 minutes.
	start := timestamppb.New(time.Unix(1000, 0))
	ready := timestamppb.New(time.Unix(1010, 0))
	const gracePeriod = 5 * time.Minute

	tests := []struct {
		name    string
		now     int64
		wantNew bool // whether pod-new's samples count for the metric with a grace period
	}{
		{
			name: "within the grace period",
			now:  1000 + 299,
		},
		{
			name:    "at the end of the grace period",
			now:     1000 + 300,
			wantNew: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clk := &clock.FakeClock{CurrentTime: time.Unix(tc.now, 0)}
			memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
			defer cleanup()
			ctx := context.Background()

			id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
			client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
				Policy: pb.Policy_builder{
					Id: id,
					Metrics: []*pb.MetricDefinition{
						pb.MetricDefinition_builder{Name: new("m_grace"), Eligibility: pb.MetricDefinition_Eligibility_builder{StartupGracePeriod: durationpb.New(gracePeriod)}.Build(), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
						pb.MetricDefinition_builder{Name: new("m_default"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
					},
				}.Build(),
			}.Build())
			client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
				Id: id,
				Workload: pb.Workload_builder{Pods: []*pb.PodState{
					// Started long ago: past its grace period.
					pb.PodState_builder{Name: new("pod-old"), Phase: new("Running"), StartTime: timestamppb.New(time.Unix(0, 0)), IsReady: new(true), ReadyLastTransitionTime: timestamppb.New(time.Unix(10, 0))}.Build(),
					pb.PodState_builder{Name: new("pod-new"), Phase: new("Running"), StartTime: start, IsReady: new(true), ReadyLastTransitionTime: ready}.Build(),
				}}.Build(),
			}.Build())

			batch := func(pod string, value float64) *pb.MetricBatch {
				return pb.MetricBatch_builder{PodName: new(pod), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("m_grace"), Gauge: new(value)}.Build(),
					pb.MetricSample_builder{Name: new("m_default"), Gauge: new(value)}.Build(),
				}}.Build()
			}
			if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
				ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
				PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
					Namespace: new("ns"), Name: new("p1"),
					Batches: []*pb.MetricBatch{batch("pod-old", 1), batch("pod-new", 10)},
				}.Build()},
			}.Build()); err != nil {
				t.Fatalf("IngestMetrics() = %v", err)
			}

			memStore.CalculateAll()
			res := getControlMetrics(t, ctx, client, id)

			wantRes := pb.GetControlMetricsResponse_builder{
				Timestamp:      timestamppb.New(clk.Now()),
				ReadyReplicas:  new(int32(2)),
				ControlMetrics: pb.ControlMetrics_builder{Values: map[string]float64{"m_grace": 1, "m_default": 11}}.Build(),
			}.Build()
			if tc.wantNew {
				wantRes.GetControlMetrics().GetValues()["m_grace"] = 11
			}
			if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
				t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// During the CPU initialization period, a pod's CPU sample only counts once it
// was entirely measured after the pod became ready. Other resources, and the
// metrics whose startup samples are eligible, are not affected.
func TestGetControlMetrics_CPUInitializationPeriod(t *testing.T) {
	// The pod started at t=1000 and became ready at t=1060. Each series gets
	// two samples 30s apart: the Server infers from them that the second one
	// was measured over the 30s ending at its timestamp.
	start := timestamppb.New(time.Unix(1000, 0))
	ready := timestamppb.New(time.Unix(1060, 0))
	const window = 30

	tests := []struct {
		name          string
		now           int64 // the evaluation time
		sampleTime    int64 // the timestamp of the last sample
		wantCPU       float64
		wantCPUReport bool
	}{
		{
			name:       "initializing, sample window started before readiness",
			now:        1080,
			sampleTime: 1080, // measured over [1050, 1080]
		},
		{
			name:          "initializing, sample window started after readiness",
			now:           1100,
			sampleTime:    1100, // measured over [1070, 1100]
			wantCPU:       2,
			wantCPUReport: true,
		},
		{
			name:          "past the initialization period",
			now:           1000 + 300,
			sampleTime:    1000 + 300,
			wantCPU:       2,
			wantCPUReport: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clk := &clock.FakeClock{CurrentTime: time.Unix(tc.now, 0)}
			memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
			defer cleanup()
			ctx := context.Background()

			id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
			client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
				Policy: pb.Policy_builder{
					Id: id,
					Metrics: []*pb.MetricDefinition{
						pb.MetricDefinition_builder{Name: new("cpu"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
						pb.MetricDefinition_builder{Name: new("cpu_include"), Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
						pb.MetricDefinition_builder{Name: new("mem"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
					},
				}.Build(),
			}.Build())
			client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
				Id: id,
				Workload: pb.Workload_builder{Pods: []*pb.PodState{
					pb.PodState_builder{
						Name: new("p1"), Phase: new("Running"), StartTime: start, IsReady: new(true), ReadyLastTransitionTime: ready,
						// Resource samples are weighted by the container's request.
						Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("c"), Requests: map[string]string{"cpu": "1", "memory": "1Gi"}}.Build()},
					}.Build(),
				}}.Build(),
			}.Build())

			for _, sampleTime := range []int64{tc.sampleTime - window, tc.sampleTime} {
				sampleTS := timestamppb.New(time.Unix(sampleTime, 0))
				if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
					ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
					PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
						Namespace: new("ns"), Name: new("p1"),
						Batches: []*pb.MetricBatch{pb.MetricBatch_builder{
							PodName: new("p1"), ContainerName: new("c"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("cpu"), ResourceName: new("cpu"), Gauge: new(float64(2)), Timestamp: sampleTS}.Build(),
								pb.MetricSample_builder{Name: new("cpu_include"), ResourceName: new("cpu"), Gauge: new(float64(2)), Timestamp: sampleTS}.Build(),
								pb.MetricSample_builder{Name: new("mem"), ResourceName: new("memory"), Gauge: new(float64(512)), Timestamp: sampleTS}.Build(),
							},
						}.Build()},
					}.Build()},
				}.Build()); err != nil {
					t.Fatalf("IngestMetrics() = %v", err)
				}
			}

			memStore.CalculateAll()
			res := getControlMetrics(t, ctx, client, id)

			wantValues := map[string]float64{"cpu_include": 2, "mem": 512}
			if tc.wantCPUReport {
				wantValues["cpu"] = tc.wantCPU
			}
			if diff := cmp.Diff(wantValues, res.GetControlMetrics().GetValues()); diff != "" {
				t.Errorf("ControlMetrics.Values mismatch (-want +got):\n%s", diff)
			}
			if res.GetReadyReplicas() != 1 {
				t.Errorf("ReadyReplicas = %d, want 1", res.GetReadyReplicas())
			}
		})
	}
}

func TestGetControlMetrics_PolicyUpdate(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	stored := mustUpdatePolicy(t, client, pb.Policy_builder{
		Id:      id,
		Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("m1"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build()}.Build()},
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{Id: id, Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build()}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(10))}.Build()}}.Build()}}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)
	wantRes1 := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"m1": 10},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes1, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("Initial ControlMetrics mismatch (-want +got):\n%s", diff)
	}

	// Update Policy: Remove m1, add m2
	mustUpdatePolicy(t, client, pb.Policy_builder{
		Id:      id,
		Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("m2"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build()}.Build()},
		Etag:    new(stored.GetEtag()),
	}.Build())

	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m2"), Gauge: new(float64(20))}.Build()}}.Build()}}.Build()},
	}.Build())

	memStore.CalculateAll()
	res = getControlMetrics(t, ctx, client, id)

	wantRes2 := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"m2": 20},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes2, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("Updated ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestGetControlMetrics_SlidingWindow(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("m_instant"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(),
				}.Build(),
				pb.MetricDefinition_builder{
					Name: new("c_avg"), Rate: pb.Rate_builder{Window: durationpb.New(time.Minute), Aggregation: new("Avg")}.Build(),
				}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{Id: id, Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build()}.Build())

	// T0
	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{
			pb.MetricSample_builder{Name: new("m_instant"), Gauge: new(float64(10))}.Build(),
			pb.MetricSample_builder{Name: new("c_avg"), Gauge: new(float64(0))}.Build(),
		}}.Build()}}.Build()},
	}.Build())

	// T1 (30s later)
	clk.Advance(30 * time.Second)
	ts = clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{
			pb.MetricSample_builder{Name: new("m_instant"), Gauge: new(float64(20))}.Build(),
			pb.MetricSample_builder{Name: new("c_avg"), Gauge: new(float64(10))}.Build(), // Rate = 10/30 = 0.333
		}}.Build()}}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)
	wantRes1 := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{
				"m_instant": 20.0,
				"c_avg":     0.333,
			},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes1, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01)); diff != "" {
		t.Errorf("ControlMetrics mismatch at T1 (-want +got):\n%s", diff)
	}

	// T2 (90s after T0): the T0 samples are out of the window, but the
	// control metrics are only calculated on ingestion, so they are still
	// those of T1.
	clk.Advance(60 * time.Second)
	memStore.CalculateAll()
	res = getControlMetrics(t, ctx, client, id)
	wantRes2 := wantRes1
	if diff := cmp.Diff(wantRes2, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01)); diff != "" {
		t.Errorf("ControlMetrics mismatch at T2 (-want +got):\n%s", diff)
	}
}

func TestGetControlMetrics_DecayingHistogramWindow(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("m_max"), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{HalfLife: durationpb.New(time.Minute), BucketSize: new("0.1"), Percentile: new("p100")}.Build(),
				}.Build(),
				pb.MetricDefinition_builder{
					Name: new("c_max"), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{HalfLife: durationpb.New(time.Minute), BucketSize: new("0.1"), Percentile: new("p100"), Rate: durationpb.New(time.Minute)}.Build(),
				}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{Id: id, Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build()}.Build())

	// T0
	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{
			pb.MetricSample_builder{Name: new("m_max"), Gauge: new(1.0)}.Build(),
			pb.MetricSample_builder{Name: new("c_max"), Gauge: new(float64(0))}.Build(),
		}}.Build()}}.Build()},
	}.Build())

	// T1 (30s later)
	clk.Advance(30 * time.Second)
	ts = clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{
			pb.MetricSample_builder{Name: new("c_max"), Gauge: new(float64(30))}.Build(), // Rate = 1.0
		}}.Build()}}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{
				"m_max": 1.1,
				"c_max": 1.1,
			},
		}.Build(),
	}.Build()
	// Using EquateApprox for bucket upper bounds (0.1 bucket size)
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.11)); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

// --- UpdateRecommenderState ---

func TestUpdateRecommenderState_InvalidID(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: &pb.PolicyId{},
	}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestUpdateRecommenderState_NotFound(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id:              pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("missing")}.Build(),
		RecommenderName: new("r1"),
		Recommendation:  pb.Recommendation_builder{Replicas: new(int32(1))}.Build(),
	}.Build())
	if status.Code(err) != codes.NotFound {
		t.Errorf("Expected NotFound, got %v", err)
	}
}

func TestUpdateRecommenderState_NotDefined(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{Policy: pb.Policy_builder{Id: id}.Build()}.Build())

	_, err := client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id:              id,
		RecommenderName: new("undefined"),
		Recommendation:  pb.Recommendation_builder{Replicas: new(int32(1))}.Build(),
	}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestUpdateRecommenderState_EmptyClears(t *testing.T) {
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id:      id,
			Scaling: []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("r1"), Recommender: new("Linear"), Type: new("Linear"), Mode: new("Active")}.Build()},
		}.Build(),
	}.Build())

	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("r1"), Recommendation: pb.Recommendation_builder{Replicas: new(int32(5))}.Build(),
	}.Build())

	memStore.CalculateAll()
	resp, _ := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())
	wantResp1 := pb.ArbitratedRecommendation_builder{
		Recommendation: pb.Recommendation_builder{
			Replicas: new(int32(5)),
		}.Build(),
		Explanation:    []*pb.RecommenderStatus{pb.RecommenderStatus_builder{Name: new("r1"), Type: new("Linear"), Mode: new("Active"), Replicas: new(int32(5))}.Build()},
		MetricStatuses: []*pb.MetricStatus{},
	}.Build()
	// Note: Enrichment logic adds LastUpdated, which we might want to ignore or match in cmp.Diff
	opts := []cmp.Option{
		protocmp.Transform(), protocmp.IgnoreDefaultScalars(),
		protocmp.IgnoreFields(&pb.RecommenderStatus{}, "last_updated"),
	}

	if diff := cmp.Diff(wantResp1, resp, opts...); diff != "" {
		t.Errorf("Initial GetArbitratedRecommendation mismatch (-want +got):\n%s", diff)
	}

	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("r1"), Recommendation: nil,
	}.Build())

	memStore.CalculateAll()
	resp, _ = client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())
	if diff := cmp.Diff(&pb.ArbitratedRecommendation{}, resp, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("Expected empty response after clearing state (-want +got):\n%s", diff)
	}
}

func TestUpdateRecommenderState_VerticalResources(t *testing.T) {
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("r1"), Recommender: new("AddonResizer"), Type: new("AddonResizer"), Mode: new("Active")}.Build(),
			},
		}.Build(),
	}.Build())

	recommendation := pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				Requests: map[string]string{"cpu": "100m", "memory": "200Mi"},
			}.Build(),
		},
		PodContainerResources: []*pb.PodContainerResource{
			pb.PodContainerResource_builder{PodName: new("pod1"), ContainerResources: pb.ContainerResource_builder{Requests: map[string]string{"cpu": "200m"}}.Build()}.Build(),
			pb.PodContainerResource_builder{PodName: new("pod2"), ContainerResources: pb.ContainerResource_builder{Limits: map[string]string{"memory": "1Gi"}}.Build()}.Build(),
		},
	}.Build()

	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("r1"), Recommendation: recommendation,
	}.Build())

	memStore.CalculateAll()
	resp, _ := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())

	wantResp := pb.ArbitratedRecommendation_builder{
		Recommendation: pb.Recommendation_builder{
			WorkloadResources:     recommendation.GetWorkloadResources(),
			PodContainerResources: recommendation.GetPodContainerResources(),
		}.Build(),
		Explanation: []*pb.RecommenderStatus{
			pb.RecommenderStatus_builder{
				Name:              new("r1"),
				Type:              new("AddonResizer"),
				Mode:              new("Active"),
				WorkloadResources: recommendation.GetWorkloadResources(),
				PodResources:      recommendation.GetPodContainerResources(),
			}.Build(),
		},
		MetricStatuses: []*pb.MetricStatus{},
	}.Build()

	opts := []cmp.Option{
		protocmp.Transform(), protocmp.IgnoreDefaultScalars(),
		protocmp.IgnoreFields(&pb.RecommenderStatus{}, "last_updated"),
	}

	if diff := cmp.Diff(wantResp, resp, opts...); diff != "" {
		t.Errorf("Vertical resources mismatch (-want +got):\n%s", diff)
	}
}

func TestUpdateRecommenderState_VerticalResources_PerContainer(t *testing.T) {
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("app-sizer"), Recommender: new("AddonResizer"), Type: new("AddonResizer"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("sidecar-sizer"), Recommender: new("AddonResizer"), Type: new("AddonResizer"), Mode: new("Active")}.Build(),
			},
		}.Build(),
	}.Build())

	appVote := pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new("app"),
				Requests:      map[string]string{"cpu": "500m", "memory": "1Gi"},
			}.Build(),
		},
	}.Build()
	sidecarVote := pb.Recommendation_builder{
		WorkloadResources: []*pb.ContainerResource{
			pb.ContainerResource_builder{
				ContainerName: new("sidecar"),
				Requests:      map[string]string{"cpu": "50m"},
				Limits:        map[string]string{"memory": "128Mi"},
			}.Build(),
		},
	}.Build()

	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("app-sizer"), Recommendation: appVote,
	}.Build())
	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("sidecar-sizer"), Recommendation: sidecarVote,
	}.Build())

	memStore.CalculateAll()
	resp, _ := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())

	wantResp := pb.ArbitratedRecommendation_builder{
		Recommendation: pb.Recommendation_builder{
			WorkloadResources: append([]*pb.ContainerResource{}, append(appVote.GetWorkloadResources(), sidecarVote.GetWorkloadResources()...)...),
		}.Build(),
		Explanation: []*pb.RecommenderStatus{
			pb.RecommenderStatus_builder{
				Name:              new("app-sizer"),
				Type:              new("AddonResizer"),
				Mode:              new("Active"),
				WorkloadResources: appVote.GetWorkloadResources(),
			}.Build(),
			pb.RecommenderStatus_builder{
				Name:              new("sidecar-sizer"),
				Type:              new("AddonResizer"),
				Mode:              new("Active"),
				WorkloadResources: sidecarVote.GetWorkloadResources(),
			}.Build(),
		},
		MetricStatuses: []*pb.MetricStatus{},
	}.Build()

	opts := []cmp.Option{
		protocmp.Transform(), protocmp.IgnoreDefaultScalars(),
		protocmp.IgnoreFields(&pb.RecommenderStatus{}, "last_updated"),
	}

	if diff := cmp.Diff(wantResp, resp, opts...); diff != "" {
		t.Errorf("Per-container vertical resources mismatch (-want +got):\n%s", diff)
	}
}

func TestUpdateRecommenderStateLabelledResources(t *testing.T) {
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("cache-vpa")}.Build()
	if _, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("cpu-ppv"), Recommender: new("PerPodVertical"), Type: new("PerPodVertical"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("mem-ppv"), Recommender: new("PerPodVertical"), Type: new("PerPodVertical"), Mode: new("Active")}.Build(),
			},
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}

	cpuVote := pb.Recommendation_builder{
		LabelledContainerResources: []*pb.LabelledContainerResource{
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new(label.Pod), Value: new("cache-0")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("redis"),
					Requests:      map[string]string{"cpu": "500m", "memory": "256Mi"},
				}.Build(),
			}.Build(),
		},
	}.Build()
	memVote := pb.Recommendation_builder{
		LabelledContainerResources: []*pb.LabelledContainerResource{
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new(label.Pod), Value: new("cache-0")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("redis"),
					Requests:      map[string]string{"cpu": "300m", "memory": "512Mi"},
				}.Build(),
			}.Build(),
		},
	}.Build()

	if _, err := client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("cpu-ppv"), Recommendation: cpuVote,
	}.Build()); err != nil {
		t.Fatalf("UpdateRecommenderState(cpu-ppv) error = %v", err)
	}
	if _, err := client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("mem-ppv"), Recommendation: memVote,
	}.Build()); err != nil {
		t.Fatalf("UpdateRecommenderState(mem-ppv) error = %v", err)
	}

	memStore.CalculateAll()
	resp, err := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())
	if err != nil {
		t.Fatalf("GetArbitratedRecommendation() error = %v", err)
	}

	wantResp := pb.ArbitratedRecommendation_builder{
		Recommendation: pb.Recommendation_builder{
			LabelledContainerResources: []*pb.LabelledContainerResource{
				pb.LabelledContainerResource_builder{
					Label: pb.MetricLabel_builder{Key: new(label.Pod), Value: new("cache-0")}.Build(),
					ContainerResources: pb.ContainerResource_builder{
						ContainerName: new("redis"),
						Requests:      map[string]string{"cpu": "500m", "memory": "512Mi"},
					}.Build(),
				}.Build(),
			},
		}.Build(),
		Explanation: []*pb.RecommenderStatus{
			pb.RecommenderStatus_builder{
				Name:                       new("cpu-ppv"),
				Type:                       new("PerPodVertical"),
				Mode:                       new("Active"),
				LabelledContainerResources: cpuVote.GetLabelledContainerResources(),
			}.Build(),
			pb.RecommenderStatus_builder{
				Name:                       new("mem-ppv"),
				Type:                       new("PerPodVertical"),
				Mode:                       new("Active"),
				LabelledContainerResources: memVote.GetLabelledContainerResources(),
			}.Build(),
		},
		MetricStatuses: []*pb.MetricStatus{},
	}.Build()

	opts := []cmp.Option{
		protocmp.Transform(), protocmp.IgnoreDefaultScalars(),
		protocmp.IgnoreFields(&pb.RecommenderStatus{}, "last_updated"),
	}
	if diff := cmp.Diff(wantResp, resp, opts...); diff != "" {
		t.Errorf("Labelled resources arbitration mismatch (-want +got):\n%s", diff)
	}
}

func TestUpdateRecommenderStateLabelledResourcesDryRun(t *testing.T) {
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("cache-vpa")}.Build()
	if _, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("cpu-ppv"), Recommender: new("PerPodVertical"), Type: new("PerPodVertical"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("burst-ppv"), Recommender: new("PerPodVertical"), Type: new("PerPodVertical"), Mode: new("DryRun")}.Build(),
			},
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}

	activeVote := pb.Recommendation_builder{
		LabelledContainerResources: []*pb.LabelledContainerResource{
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new(label.Pod), Value: new("cache-0")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("redis"),
					Requests:      map[string]string{"cpu": "300m"},
				}.Build(),
			}.Build(),
		},
	}.Build()
	dryRunVote := pb.Recommendation_builder{
		LabelledContainerResources: []*pb.LabelledContainerResource{
			pb.LabelledContainerResource_builder{
				Label: pb.MetricLabel_builder{Key: new(label.Pod), Value: new("cache-0")}.Build(),
				ContainerResources: pb.ContainerResource_builder{
					ContainerName: new("redis"),
					Requests:      map[string]string{"cpu": "900m"},
				}.Build(),
			}.Build(),
		},
	}.Build()

	if _, err := client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("cpu-ppv"), Recommendation: activeVote,
	}.Build()); err != nil {
		t.Fatalf("UpdateRecommenderState(cpu-ppv) error = %v", err)
	}
	if _, err := client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("burst-ppv"), Recommendation: dryRunVote,
	}.Build()); err != nil {
		t.Fatalf("UpdateRecommenderState(burst-ppv) error = %v", err)
	}

	memStore.CalculateAll()
	resp, err := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())
	if err != nil {
		t.Fatalf("GetArbitratedRecommendation() error = %v", err)
	}

	wantResp := pb.ArbitratedRecommendation_builder{
		Recommendation: pb.Recommendation_builder{
			LabelledContainerResources: activeVote.GetLabelledContainerResources(),
		}.Build(),
		Explanation: []*pb.RecommenderStatus{
			pb.RecommenderStatus_builder{
				Name:                       new("cpu-ppv"),
				Type:                       new("PerPodVertical"),
				Mode:                       new("Active"),
				LabelledContainerResources: activeVote.GetLabelledContainerResources(),
			}.Build(),
			pb.RecommenderStatus_builder{
				Name:                       new("burst-ppv"),
				Type:                       new("PerPodVertical"),
				Mode:                       new("DryRun"),
				LabelledContainerResources: dryRunVote.GetLabelledContainerResources(),
			}.Build(),
		},
		MetricStatuses: []*pb.MetricStatus{},
	}.Build()

	opts := []cmp.Option{
		protocmp.Transform(), protocmp.IgnoreDefaultScalars(),
		protocmp.IgnoreFields(&pb.RecommenderStatus{}, "last_updated"),
	}
	if diff := cmp.Diff(wantResp, resp, opts...); diff != "" {
		t.Errorf("DryRun labelled resources mismatch (-want +got):\n%s", diff)
	}
}

func TestUpdateRecommenderState_Validation(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("r1"), Recommender: new("Linear"), Type: new("Linear"), Mode: new("Active")}.Build(),
			},
		}.Build(),
	}.Build())

	tests := []struct {
		name           string
		recommendation *pb.Recommendation
	}{
		{"Negative Replicas", pb.Recommendation_builder{Replicas: new(int32(-1))}.Build()},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
				Id:              id,
				RecommenderName: new("r1"),
				Recommendation:  tc.recommendation,
			}.Build())
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("Expected InvalidArgument for %s, got %v", tc.name, err)
			}
		})
	}
}

// --- GetArbitratedRecommendation ---

func TestGetRecommendation_InvalidID(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: &pb.PolicyId{}}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestGetRecommendation_NotFound(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{
		Id: pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("missing")}.Build(),
	}.Build())
	if status.Code(err) != codes.NotFound {
		t.Errorf("Expected NotFound, got %v", err)
	}
}

func TestGetRecommendation_NoRecommenders(t *testing.T) {
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{Policy: pb.Policy_builder{Id: id}.Build()}.Build())

	memStore.CalculateAll()
	resp, _ := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())
	if diff := cmp.Diff(&pb.ArbitratedRecommendation{}, resp, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("Expected empty response for policy with no recommenders (-want +got):\n%s", diff)
	}
}

func TestGetRecommendation_NeverCalled(t *testing.T) {
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id:      id,
			Scaling: []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("r1"), Recommender: new("Linear"), Mode: new("Active")}.Build()},
		}.Build(),
	}.Build())

	memStore.CalculateAll()
	resp, _ := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())
	if diff := cmp.Diff(&pb.ArbitratedRecommendation{}, resp, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("Expected empty response before any recommender state update (-want +got):\n%s", diff)
	}
}

func TestGetRecommendation_Aggregation(t *testing.T) {
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("scale1"), Recommender: new("Linear"), Type: new("Linear"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("scale2"), Recommender: new("Linear"), Type: new("Linear"), Mode: new("Active")}.Build(),
				pb.RecommenderDefinition_builder{Name: new("vpa1"), Recommender: new("vpa"), Type: new("VPA"), Mode: new("Active")}.Build(),
			},
		}.Build(),
	}.Build())

	// Scenario: scale1=10, scale2=20 -> 20 (MAX)
	//           mem=256Mi, cpu=25m
	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("scale1"), Recommendation: pb.Recommendation_builder{Replicas: new(int32(10))}.Build(),
	}.Build())
	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("scale2"), Recommendation: pb.Recommendation_builder{Replicas: new(int32(20))}.Build(),
	}.Build())
	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("vpa1"), Recommendation: pb.Recommendation_builder{
			WorkloadResources: []*pb.ContainerResource{
				pb.ContainerResource_builder{
					Requests: map[string]string{
						"cpu":    "25m",
						"memory": "265Mi",
					},
					Limits: map[string]string{
						"cpu":    "25m",
						"memory": "265Mi",
					},
				}.Build(),
			},
			Message: new("Recommendation generated successfully."),
		}.Build(),
	}.Build())

	memStore.CalculateAll()
	resp, _ := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())

	wantResp := pb.ArbitratedRecommendation_builder{
		Recommendation: pb.Recommendation_builder{
			Replicas: new(int32(20)),
			WorkloadResources: []*pb.ContainerResource{
				pb.ContainerResource_builder{
					Requests: map[string]string{"cpu": "25m", "memory": "265Mi"},
					Limits:   map[string]string{"cpu": "25m", "memory": "265Mi"},
				}.Build(),
			},
		}.Build(),
		Explanation: []*pb.RecommenderStatus{
			pb.RecommenderStatus_builder{Name: new("scale1"), Type: new("Linear"), Mode: new("Active"), Replicas: new(int32(10))}.Build(),
			pb.RecommenderStatus_builder{Name: new("scale2"), Type: new("Linear"), Mode: new("Active"), Replicas: new(int32(20))}.Build(),
			pb.RecommenderStatus_builder{Name: new("vpa1"), Type: new("VPA"), Mode: new("Active"), WorkloadResources: []*pb.ContainerResource{
				pb.ContainerResource_builder{
					Requests: map[string]string{"cpu": "25m", "memory": "265Mi"},
					Limits:   map[string]string{"cpu": "25m", "memory": "265Mi"},
				}.Build(),
			},
				Message: new("Recommendation generated successfully.")}.Build(),
		},
		MetricStatuses: []*pb.MetricStatus{},
	}.Build()
	// Sort for comparison
	opts := []cmp.Option{
		protocmp.Transform(), protocmp.IgnoreDefaultScalars(),
		protocmp.SortRepeated(func(a, b *pb.RecommenderStatus) bool { return a.GetName() < b.GetName() }),
		protocmp.IgnoreFields(&pb.RecommenderStatus{}, "last_updated"),
	}
	if diff := cmp.Diff(wantResp, resp, opts...); diff != "" {
		t.Errorf("GetArbitratedRecommendation aggregation mismatch (-want +got):\n%s", diff)
	}
}

func TestGetRecommendation_MetricStatuses(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("m1"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("m2"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build()}.Build(),
			},
			Scaling: []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("r1"), Recommender: new("Linear"), Type: new("Linear"), Mode: new("Active")}.Build()},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{Id: id, Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build()}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m1"), Gauge: new(float64(10))}.Build()}}.Build()}}.Build()},
	}.Build())
	// m2 has no data

	client.UpdateRecommenderState(ctx, pb.UpdateRecommenderStateRequest_builder{
		Id: id, RecommenderName: new("r1"), Recommendation: pb.Recommendation_builder{Replicas: new(int32(5))}.Build(),
	}.Build())

	memStore.CalculateAll()
	resp, _ := client.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())

	wantResp := pb.ArbitratedRecommendation_builder{
		Recommendation: pb.Recommendation_builder{
			Replicas: new(int32(5)),
		}.Build(),
		Explanation: []*pb.RecommenderStatus{pb.RecommenderStatus_builder{Name: new("r1"), Type: new("Linear"), Mode: new("Active"), Replicas: new(int32(5))}.Build()},
		MetricStatuses: []*pb.MetricStatus{
			pb.MetricStatus_builder{Name: new("m1"), Value: new(float64(10)), Timestamp: timestamppb.New(time.Unix(ts, 0))}.Build(),
			pb.MetricStatus_builder{Name: new("m2"), Error: new("No data available"), Timestamp: timestamppb.New(time.Unix(ts, 0))}.Build(),
		},
	}.Build()
	// Sort for comparison
	opts := []cmp.Option{
		protocmp.Transform(), protocmp.IgnoreDefaultScalars(),
		protocmp.SortRepeated(func(a, b *pb.MetricStatus) bool { return a.GetName() < b.GetName() }),
		protocmp.IgnoreFields(&pb.RecommenderStatus{}, "last_updated"),
	}
	if diff := cmp.Diff(wantResp, resp, opts...); diff != "" {
		t.Errorf("GetArbitratedRecommendation response mismatch (-want +got):\n%s", diff)
	}
}

// --- IngestMetrics ---

func TestIngestMetrics_InvalidCluster(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{ClusterName: new(""), Timestamp: timestamppb.Now()}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestIngestMetrics_MissingTimestamp(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName:   new("c1"),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1")}.Build()},
	}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument, got %v", err)
	}
}

func TestIngestMetrics_NotFound(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	_, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName:   new("c1"),
		Timestamp:     timestamppb.Now(),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("missing")}.Build()},
	}.Build())
	if status.Code(err) != codes.NotFound {
		t.Errorf("Expected NotFound, got %v", err)
	}
}

func TestIngestMetrics_NotDefinedMetric(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{Policy: pb.Policy_builder{Id: id}.Build()}.Build())

	_, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"),
		Timestamp:   timestamppb.Now(),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("undefined"), Gauge: new(float64(1))}.Build()}}.Build()},
		}.Build()},
	}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument for undefined metric, got %v", err)
	}
}

func TestIngestMetrics_SampleWithoutData(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{Policy: pb.Policy_builder{
		Id:      id,
		Metrics: []*pb.MetricDefinition{pb.MetricDefinition_builder{Name: new("queue"), Gauge: pb.Gauge_builder{}.Build()}.Build()},
	}.Build()}.Build())

	// A sample must carry one of gauge, counter or histogram.
	_, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"),
		Timestamp:   timestamppb.Now(),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("queue")}.Build()}}.Build()},
		}.Build()},
	}.Build())
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("Expected InvalidArgument for a sample without data, got %v", err)
	}
}

func TestIngestMetrics_Global(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("g_sum"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("c_sum"), Rate: pb.Rate_builder{Window: durationpb.New(time.Minute), Aggregation: new("Sum")}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("h_p50"), Distribution: pb.Distribution_builder{Percentile: new("p50"), Aggregation: new("Max")}.Build()}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{Id: id, Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build()}.Build())

	ts := clk.Now().Unix()
	// T0 for counter
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new(""), Samples: []*pb.MetricSample{
			pb.MetricSample_builder{Name: new("c_sum"), Gauge: new(float64(0))}.Build(),
			pb.MetricSample_builder{Name: new("h_p50"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 0, "+Inf": 0}}.Build()}.Build(),
		}}.Build()}}.Build()},
	}.Build())

	clk.Advance(10 * time.Second)
	ts = clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new(""), Samples: []*pb.MetricSample{
			pb.MetricSample_builder{Name: new("g_sum"), Gauge: new(float64(100))}.Build(),
			pb.MetricSample_builder{Name: new("c_sum"), Gauge: new(float64(10))}.Build(),                                                                      // Rate = 1.0
			pb.MetricSample_builder{Name: new("h_p50"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 100, "+Inf": 100}}.Build()}.Build(), // P50 = 0.5
		}}.Build()}}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{
				"g_sum": 100,
				"c_sum": 1.0,
				"h_p50": 0.5,
			},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestGetControlMetrics_AggregatedDecayingHistogram(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	stored := mustUpdatePolicy(t, client, pb.Policy_builder{
		Id: id,
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name: new("m_hist"), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{
					HalfLife:   durationpb.New(time.Hour),
					BucketSize: new("1.0"),
					Percentile: new("p50"),
				}.Build(),
			}.Build(),
		},
	}.Build())

	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build())

	// Ingest 10 from p1 and 20 from p2
	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_hist"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("p2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_hist"), Gauge: new(float64(20))}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	// Aggregate samples: [10, 20]. Weight total = 2.0. Target p50 Rank = 1.0.
	// Bucket 10 has weight 1.0. It reaches target.
	// Upper bound of bucket 10 is 11.0.
	if val := res.GetControlMetrics().GetValues()["m_hist"]; val != 11.0 {
		t.Errorf("Aggregated Histogram: Expected 11.0 (upper bound of bucket 10), got %f", val)
	}

	// Now check p95 (should reach bucket 20)
	stored = mustUpdatePolicy(t, client, pb.Policy_builder{
		Id: id,
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name: new("m_hist"), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{
					HalfLife:   durationpb.New(time.Hour),
					BucketSize: new("1.0"),
					Percentile: new("p95"),
				}.Build(),
			}.Build(),
		},
		Etag: new(stored.GetEtag()),
	}.Build())
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"),
		Timestamp:   timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_hist"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("p2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_hist"), Gauge: new(float64(20))}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res = getControlMetrics(t, ctx, client, id)

	// Target p95 Rank = 2.0 * 0.95 = 1.9.
	// Bucket 10 reaches 1.0.
	// Bucket 20 reaches 2.0. (Target met)
	if val := res.GetControlMetrics().GetValues()["m_hist"]; val != 21.0 {
		t.Errorf("Aggregated Histogram (P95): Expected 21.0 (upper bound of bucket 20), got %f", val)
	}

	// Verify time decay on aggregated histogram. The definition is left as is
	// (changing it would reset the state) and both pods keep reporting (a
	// series silent for too long is garbage-collected).
	// Advance by 5 hours (five half-lives): old samples weigh 1/32 each.
	clk.Advance(5 * time.Hour)
	ts = clk.Now().Unix()

	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_hist"), Gauge: new(float64(1))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("p2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("m_hist"), Gauge: new(float64(1))}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res = getControlMetrics(t, ctx, client, id)

	// Weights: bucket 1 = 2.0, bucket 10 = 1/32, bucket 20 = 1/32.
	// Total = 2.0625. Target p95 Rank = 1.959. Bucket 1 reaches 2.0: target
	// met, upper bound 2.0. Without decay the total would be 4.0 and the
	// p95 (rank 3.8) would still land on bucket 20.
	if val := res.GetControlMetrics().GetValues()["m_hist"]; val != 2.0 {
		t.Errorf("Aggregated Histogram (Decay): Expected 2.0, got %f", val)
	}
}

// TestGetControlMetrics_DecayingHistogramPodChurn verifies that the memory of
// a decaying distribution does not outlive the pod that reported it: once a
// pod leaves the workload, its series stops taking part in the result.
func TestGetControlMetrics_DecayingHistogramPodChurn(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("cpu"), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{HalfLife: durationpb.New(time.Minute), BucketSize: new("0.1"), Percentile: new("p100")}.Build(),
				}.Build(),
			},
		}.Build(),
	}.Build())

	// Step 1: Add pod-1 and ingest high value.
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-1"), IsReady: new(true)}.Build()},
		}.Build(),
	}.Build())

	ts0 := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts0, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(1.0)}.Build()}}.Build()},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res1 := getControlMetrics(t, ctx, client, id)

	wantRes1 := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts0, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"cpu": 1.1}, // p100 of bucket 1.0 (size 0.1)
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes1, res1, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01)); diff != "" {
		t.Errorf("Step 1 mismatch (-want +got):\n%s", diff)
	}

	// Step 2: Update workload (delete pod-1, add pod-2) and ingest low value.
	// pod-1 left the workload: its high value is not carried over to pod-2.
	clk.Advance(10 * time.Second)
	ts1 := clk.Now().Unix()
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-2"), IsReady: new(true)}.Build()},
		}.Build(),
	}.Build())

	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts1, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(0.1)}.Build()}}.Build()},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res2 := getControlMetrics(t, ctx, client, id)

	wantRes2 := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts1, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"cpu": 1.1}, // Persistent from pod-1
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes2, res2, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01)); diff != "" {
		t.Errorf("Step 2 mismatch (-want +got):\n%s", diff)
	}

	// Step 3: Advance time significantly to decay pod-1's value.
	// We re-ingest pod-2's value to keep it fresh and prevent it from decaying away.
	clk.Advance(30 * time.Minute)
	ts2 := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts2, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(0.1)}.Build()}}.Build()},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res3 := getControlMetrics(t, ctx, client, id)

	wantRes3 := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts2, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"cpu": 0.2}, // Now pod-1 has decayed, pod-2 is max
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes3, res3, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01)); diff != "" {
		t.Errorf("Step 3 mismatch (-want +got):\n%s", diff)
	}
}

// --- Intent-Based Metrics ---

func TestIntent_GaugeAggregation(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("g_avg"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("g_sum"), Gauge: pb.Gauge_builder{Aggregation: new("Sum")}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("g_max"), Gauge: pb.Gauge_builder{Aggregation: new("Max")}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("p2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("g_avg"), Gauge: new(float64(10))}.Build(),
					pb.MetricSample_builder{Name: new("g_sum"), Gauge: new(float64(10))}.Build(),
					pb.MetricSample_builder{Name: new("g_max"), Gauge: new(float64(10))}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("p2"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("g_avg"), Gauge: new(float64(30))}.Build(),
					pb.MetricSample_builder{Name: new("g_sum"), Gauge: new(float64(20))}.Build(),
					pb.MetricSample_builder{Name: new("g_max"), Gauge: new(float64(40))}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{
				"g_avg": 20.0, // (10+30)/2
				"g_sum": 30.0, // 10+20
				"g_max": 40.0, // max(10, 40)
			},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_RateCalculation(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("rps"), Rate: pb.Rate_builder{Window: durationpb.New(time.Minute), Aggregation: new("Sum")}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	// T0
	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("rps"), Gauge: new(float64(100))}.Build()}}.Build()},
		}.Build()},
	}.Build())

	// T1 (10s later)
	clk.Advance(10 * time.Second)
	ts = clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("rps"), Gauge: new(float64(110))}.Build()}}.Build()},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	// Rate = (110 - 100) / 10s = 1.0
	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"rps": 1.0},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_RateCalculation_CounterReset(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("rps"), Rate: pb.Rate_builder{Window: durationpb.New(time.Minute), Aggregation: new("Sum")}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	ingestCounter := func(value float64) {
		ts := clk.Now().Unix()
		client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
			PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
				Namespace: new("ns"), Name: new("p1"),
				Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("rps"), Counter: new(value)}.Build()}}.Build()},
			}.Build()},
		}.Build())
	}

	// T0
	ingestCounter(100)
	// T1 (10s later): the pod restarted and its counter counts from zero.
	clk.Advance(10 * time.Second)
	ingestCounter(20)
	// T2 (20s later)
	clk.Advance(10 * time.Second)
	ingestCounter(60)

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	// Rate = (20 + 40) / 20s = 3.0, the reset being accounted for.
	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(clk.Now().Unix(), 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"rps": 3.0},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_RateCalculation_Instantaneous(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	// A zero window is valid: the rate is computed between the last two
	// samples.
	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	if _, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("rps"), Rate: pb.Rate_builder{Window: durationpb.New(0), Aggregation: new("Sum")}.Build()}.Build(),
			},
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("CreatePolicy() with a zero rate window: %v", err)
	}

	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	ingestCounter := func(value float64) {
		ts := clk.Now().Unix()
		client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
			PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
				Namespace: new("ns"), Name: new("p1"),
				Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("rps"), Counter: new(value)}.Build()}}.Build()},
			}.Build()},
		}.Build())
	}

	// T0
	ingestCounter(0)
	// T1 (10s later)
	clk.Advance(10 * time.Second)
	ingestCounter(100)
	// T2 (30s later)
	clk.Advance(20 * time.Second)
	ingestCounter(500)

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	// Rate = (500 - 100) / 20s = 20.0, rather than (500 - 0) / 30s.
	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(clk.Now().Unix(), 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"rps": 20.0},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_DistributionPercentile(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("latency"), Distribution: pb.Distribution_builder{Percentile: new("p99"), Aggregation: new("Max")}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("p1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	// T0 for counter-based buckets
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("latency"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 0, "+Inf": 0}}.Build()}.Build()}}.Build()},
		}.Build()},
	}.Build())

	clk.Advance(10 * time.Second)
	ts = clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("p1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("latency"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 99, "+Inf": 100}}.Build()}.Build()}}.Build()},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{"latency": 1.0},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_DeprecatedDecayingDistributionPersistence(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("peak_cpu"), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{HalfLife: durationpb.New(time.Minute), BucketSize: new("0.1"), Percentile: new("p100")}.Build()}.Build(),
			},
		}.Build(),
	}.Build())

	// Step 1: Add pod-1 and ingest high value
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-1"), IsReady: new(true)}.Build()},
		}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("peak_cpu"), Gauge: new(1.5)}.Build()}}.Build()},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res1 := getControlMetrics(t, ctx, client, id)
	if val := res1.GetControlMetrics().GetValues()["peak_cpu"]; val < 1.5 || val > 1.6 {
		t.Errorf("Expected peak_cpu around 1.6 (upper bound), got %f", val)
	}

	// Step 2: Replace pod-1 with pod-2 (lower value)
	// The high value should persist
	clk.Advance(10 * time.Second)
	ts = clk.Now().Unix()
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-2"), IsReady: new(true)}.Build()},
		}.Build(),
	}.Build())
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod-2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("peak_cpu"), Gauge: new(0.5)}.Build()}}.Build()},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res2 := getControlMetrics(t, ctx, client, id)
	if val := res2.GetControlMetrics().GetValues()["peak_cpu"]; val < 1.5 || val > 1.6 {
		t.Errorf("Expected peak_cpu to persist around 1.6, got %f", val)
	}
}

func TestIntent_Validation(t *testing.T) {
	_, client, cleanup := setupFunctionalGRPCServer(t, clock.RealClock{})
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()

	tests := []struct {
		name   string
		metric *pb.MetricDefinition
	}{
		{
			name: "Multiple Intents",
			metric: pb.MetricDefinition_builder{
				Name:  new("m1"),
				Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(),
				Rate:  pb.Rate_builder{Window: durationpb.New(time.Minute)}.Build(),
			}.Build(),
		},
		{
			name: "Rate Missing Window",
			metric: pb.MetricDefinition_builder{
				Name: new("m1"),
				Rate: pb.Rate_builder{Aggregation: new("Sum")}.Build(),
			}.Build(),
		},
		{
			name: "Rate Negative Window",
			metric: pb.MetricDefinition_builder{
				Name: new("m1"),
				Rate: pb.Rate_builder{Window: durationpb.New(-time.Second)}.Build(),
			}.Build(),
		},
		{
			name: "Distribution Missing Percentile",
			metric: pb.MetricDefinition_builder{
				Name:         new("m1"),
				Distribution: pb.Distribution_builder{Aggregation: new("Max")}.Build(),
			}.Build(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
				Policy: pb.Policy_builder{
					Id:      id,
					Metrics: []*pb.MetricDefinition{tc.metric},
				}.Build(),
			}.Build())
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("Expected InvalidArgument for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestIntent_PodScope_Gauge(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("g_avg"), Gauge: pb.Gauge_builder{Aggregation: new("Avg")}.Build(), Scope: new("Pod")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id:       id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build(), pb.PodState_builder{Name: new("pod2"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("g_avg"), Gauge: new(float64(10))}.Build()}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod2"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("g_avg"), Gauge: new(float64(30))}.Build()}}.Build(),
			},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{},
			PodMetrics: map[string]*pb.MetricValues{
				"pod1": pb.MetricValues_builder{Values: map[string]float64{"g_avg": 10.0}}.Build(),
				"pod2": pb.MetricValues_builder{Values: map[string]float64{"g_avg": 30.0}}.Build(),
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("g_avg"),
					Value: new(10.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("g_avg"),
					Value: new(30.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod2")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_PodScope_Rate(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("c_rate"), Rate: pb.Rate_builder{Window: durationpb.New(time.Minute), Aggregation: new("Avg")}.Build(), Scope: new("Pod")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id:       id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("c_rate"), Gauge: new(float64(0))}.Build()}}.Build()}}.Build()},
	}.Build())

	clk.Advance(10 * time.Second)
	ts = clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("c_rate"), Gauge: new(float64(10))}.Build()}}.Build()}}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{},
			PodMetrics: map[string]*pb.MetricValues{
				"pod1": pb.MetricValues_builder{Values: map[string]float64{"c_rate": 1.0}}.Build(), // Rate = 10/10s = 1.0
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("c_rate"),
					Value: new(1.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_PodScope_Distribution(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("h_p99"), Distribution: pb.Distribution_builder{Percentile: new("p99"), Aggregation: new("Max")}.Build(), Scope: new("Pod")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id:       id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("h_p99"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 0, "+Inf": 0}}.Build()}.Build()}}.Build()}}.Build()},
	}.Build())

	clk.Advance(10 * time.Second)
	ts = clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("p1"), Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("h_p99"), Histogram: pb.Histogram_builder{Buckets: map[string]uint64{"1.0": 99, "+Inf": 100}}.Build()}.Build()}}.Build()}}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{},
			PodMetrics: map[string]*pb.MetricValues{
				"pod1": pb.MetricValues_builder{Values: map[string]float64{"h_p99": 1.0}}.Build(),
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("h_p99"),
					Value: new(1.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_PodScope_DeprecatedDecayingDistribution(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("decay_p100"), DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{HalfLife: durationpb.New(time.Minute), BucketSize: new("0.1"), Percentile: new("p100")}.Build(), Scope: new("Pod")}.Build(),
			},
		}.Build(),
	}.Build())
	client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id:       id,
		Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build()}}.Build(),
	}.Build())

	ts := clk.Now().Unix()
	client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("decay_p100"), Gauge: new(1.0)}.Build()}}.Build()},
		}.Build()},
	}.Build())

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(1)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{},
			PodMetrics: map[string]*pb.MetricValues{
				"pod1": pb.MetricValues_builder{Values: map[string]float64{"decay_p100": 1.1}}.Build(), // Upper bound of bucket 1.0 (size 0.1)
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("decay_p100"),
					Value: new(1.1),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()
	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestIntent_Aggregation(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	_, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				// Global: temporal Max over 1m, Sum containers, Avg pods.
				pb.MetricDefinition_builder{
					Name: new("cpu_global"),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("Max"),
							Window: durationpb.New(time.Minute),
						}.Build(),
						Series: []*pb.SeriesAggregation{
							pb.SeriesAggregation_builder{Op: new("Sum"), Label: new(label.Container)}.Build(),
							pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
						},
					}.Build(),
				}.Build(),
				// Per-node labeled metric: temporal Avg over 1m, Sum containers, Max pods; keeps kubernetes.io/hostname.
				pb.MetricDefinition_builder{
					Name: new("cpu_by_node"),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("Avg"),
							Window: durationpb.New(time.Minute),
						}.Build(),
						Series: []*pb.SeriesAggregation{
							pb.SeriesAggregation_builder{Op: new("Sum"), Label: new(label.Container)}.Build(),
							pb.SeriesAggregation_builder{Op: new("Max"), Label: new(label.Pod)}.Build(),
						},
					}.Build(),
				}.Build(),
			},
		}.Build(),
	}.Build())
	if err != nil {
		t.Fatalf("CreatePolicy failed: %v", err)
	}

	if _, err := client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("pod2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("UpdateWorkload failed: %v", err)
	}

	// First scrape at t=1000.
	ts := clk.Now().Unix()
	if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_global"), Gauge: new(10.0)}.Build(),
					pb.MetricSample_builder{Name: new("cpu_by_node"), Gauge: new(10.0), Labels: map[string]string{"kubernetes.io/hostname": "node1"}}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_global"), Gauge: new(6.0)}.Build(),
					pb.MetricSample_builder{Name: new("cpu_by_node"), Gauge: new(4.0), Labels: map[string]string{"kubernetes.io/hostname": "node1"}}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod2"), ContainerName: new("app"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_global"), Gauge: new(14.0)}.Build(),
					pb.MetricSample_builder{Name: new("cpu_by_node"), Gauge: new(30.0), Labels: map[string]string{"kubernetes.io/hostname": "node2"}}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build()); err != nil {
		t.Fatalf("IngestMetrics t0 failed: %v", err)
	}

	// Second scrape at t=1010.
	clk.Advance(10 * time.Second)
	ts = clk.Now().Unix()
	if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(time.Unix(ts, 0)),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_global"), Gauge: new(20.0)}.Build(),
					pb.MetricSample_builder{Name: new("cpu_by_node"), Gauge: new(20.0), Labels: map[string]string{"kubernetes.io/hostname": "node1"}}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_global"), Gauge: new(2.0)}.Build(),
					pb.MetricSample_builder{Name: new("cpu_by_node"), Gauge: new(6.0), Labels: map[string]string{"kubernetes.io/hostname": "node1"}}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build()); err != nil {
		t.Fatalf("IngestMetrics t1 failed: %v", err)
	}

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(time.Unix(ts, 0)),
		ReadyReplicas: new(int32(2)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{
				// pod1: max(10,20) + max(6,2) = 26; pod2: max(14) = 14; avg = 20
				"cpu_global": 20.0,
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				// node1 (pod1): avg(10,20) + avg(4,6) = 15 + 5 = 20
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu_by_node"),
					Value: new(20.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node1")}.Build(),
					},
				}.Build(),
				// node2 (pod2): avg(30) = 30
				pb.LabelledControlMetrics_builder{
					Name:  new("cpu_by_node"),
					Value: new(30.0),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new("kubernetes.io/hostname"), Value: new("node2")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()

	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 0.01), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestValidateMetricDefinition_Aggregation(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	_, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	tests := []struct {
		name    string
		metric  *pb.MetricDefinition
		wantErr bool
	}{
		{
			name: "valid temporal Max and series steps",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{Op: new("Max"), Window: durationpb.New(time.Minute)}.Build(),
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Sum"), Label: new(label.Container)}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
		},
		{
			name: "valid Last without window and empty series",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{Op: new("Last")}.Build(),
				}.Build(),
			}.Build(),
		},
		{
			name: "valid empty aggregation (defaults to Last 1m, no series steps)",
			metric: pb.MetricDefinition_builder{
				Name:        new("m"),
				Aggregation: pb.Aggregation_builder{}.Build(),
			}.Build(),
		},
		{
			name: "mutually exclusive with Gauge",
			metric: pb.MetricDefinition_builder{
				Name:        new("m"),
				Gauge:       pb.Gauge_builder{}.Build(),
				Aggregation: pb.Aggregation_builder{}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "incompatible with Scope",
			metric: pb.MetricDefinition_builder{
				Name:        new("m"),
				Scope:       new("Pod"),
				Aggregation: pb.Aggregation_builder{}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "invalid temporal op",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{Op: new("Median"), Window: durationpb.New(time.Minute)}.Build(),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "Avg missing positive window",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{Op: new("Avg")}.Build(),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "negative window",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{Op: new("Last"), Window: durationpb.New(-time.Second)}.Build(),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "invalid series op",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("P99"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "valid_decaying_distribution",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("DecayingDistribution(10, p99)"),
						Window: durationpb.New(time.Hour),
					}.Build(),
				}.Build(),
			}.Build(),
		},
		{
			name: "valid_decaying_distribution_quantity",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("DecayingDistribution(100Mi, p95)"),
						Window: durationpb.New(24 * time.Hour),
					}.Build(),
				}.Build(),
			}.Build(),
		},
		{
			name: "decaying_distribution_missing_window",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op: new("DecayingDistribution(10, p99)"),
					}.Build(),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "decaying_distribution_invalid_bucket_size",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("DecayingDistribution(invalid, p99)"),
						Window: durationpb.New(time.Hour),
					}.Build(),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "decaying_distribution_invalid_percentile",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("DecayingDistribution(10, p101)"),
						Window: durationpb.New(time.Hour),
					}.Build(),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "decaying_distribution_malformed_op",
			metric: pb.MetricDefinition_builder{
				Name: new("m"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("DecayingDistribution"),
						Window: durationpb.New(time.Hour),
					}.Build(),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "valid_utilization",
			metric: pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
		},
		{
			name: "cpu_utilization_op_unsupported",
			metric: pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("CPUUtilization"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "memory_utilization_op_unsupported",
			metric: pb.MetricDefinition_builder{
				Name: new("mem_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("MemoryUtilization"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "valid_utilization_after_unrelated_label_drop_and_step",
			metric: pb.MetricDefinition_builder{
				Name:  new("cpu_util"),
				Label: pb.LabelFiltering_builder{Drop: []string{"extra"}}.Build(),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Sum"), Label: new("method")}.Build(),
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
		},
		{
			name: "utilization_missing_label",
			metric: pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization")}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "utilization_wrong_label_pod",
			metric: pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "utilization_wrong_label_hostname",
			metric: pb.MetricDefinition_builder{
				Name: new("mem_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Hostname)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "utilization_after_dropping_pod_label",
			metric: pb.MetricDefinition_builder{
				Name:  new("cpu_util"),
				Label: pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build(),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "utilization_after_dropping_container_label",
			metric: pb.MetricDefinition_builder{
				Name:  new("mem_util"),
				Label: pb.LabelFiltering_builder{Drop: []string{label.Container}}.Build(),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "utilization_after_pod_aggregated_away",
			metric: pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "utilization_after_all_labels_aggregated_away",
			metric: pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Sum")}.Build(),
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name: "duplicate_utilization",
			metric: pb.MetricDefinition_builder{
				Name: new("cpu_util"),
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
				Policy: pb.Policy_builder{
					Id:      pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new(fmt.Sprintf("p-%d", i))}.Build(),
					Metrics: []*pb.MetricDefinition{tc.metric},
				}.Build(),
			}.Build())
			if tc.wantErr {
				if status.Code(err) != codes.InvalidArgument {
					t.Errorf("CreatePolicy() error = %v, want InvalidArgument", err)
				}
			} else if err != nil {
				t.Errorf("CreatePolicy() unexpected error: %v", err)
			}
		})
	}
}

func TestAggregationDecayingDistribution(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	_, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("cpu_p90"),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(1, p90)"),
							Window: durationpb.New(10 * time.Second),
						}.Build(),
						Series: []*pb.SeriesAggregation{
							pb.SeriesAggregation_builder{Op: new("Max"), Label: new(label.Pod)}.Build(),
						},
					}.Build(),
				}.Build(),
				pb.MetricDefinition_builder{
					Name: new("counter_ignored"),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(1, p90)"),
							Window: durationpb.New(10 * time.Second),
						}.Build(),
						Series: []*pb.SeriesAggregation{
							pb.SeriesAggregation_builder{Op: new("Max"), Label: new(label.Pod)}.Build(),
						},
					}.Build(),
				}.Build(),
			},
		}.Build(),
	}.Build())
	if err != nil {
		t.Fatalf("CreatePolicy failed: %v", err)
	}

	if _, err := client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("pod1"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("pod2"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("UpdateWorkload failed: %v", err)
	}

	// Counter samples are rejected with InvalidArgument for DecayingDistribution.
	if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("counter_ignored"), Counter: new(50.0)}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build()); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("IngestMetrics counter error = %v, want InvalidArgument", err)
	}

	// First scrape at t=1000: pod1 spikes to 100.5, pod2 is at 20.5.
	if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_p90"), Gauge: new(100.5)}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod2"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_p90"), Gauge: new(20.5)}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build()); err != nil {
		t.Fatalf("IngestMetrics t0 failed: %v", err)
	}

	// Advance 4 half-lives (40s): old pod1 spike weight decays to 0.0625.
	// New pod1 sample of 10.5 has weight 1.0 (total 1.0625; p90 target = 0.95625 <= 1.0 -> bucket [10, 11) => 11).
	// pod2 remains at bucket [20, 21) => 21. Max across pods => 21.
	clk.Advance(40 * time.Second)
	if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_p90"), Gauge: new(10.5)}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build()); err != nil {
		t.Fatalf("IngestMetrics t1 failed: %v", err)
	}

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	want := map[string]float64{
		"cpu_p90": 21.0,
	}
	if diff := cmp.Diff(want, res.GetControlMetrics().GetValues(), cmpopts.EquateApprox(0, 0.01)); diff != "" {
		t.Errorf("ControlMetrics values mismatch (-want +got):\n%s", diff)
	}
}

func TestAggregationResourceUtilization(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Unix(1000, 0)}
	memStore, client, cleanup := setupFunctionalGRPCServer(t, clk)
	defer cleanup()
	ctx := context.Background()

	id := pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new("p1")}.Build()
	_, err := client.CreatePolicy(ctx, pb.CreatePolicyRequest_builder{
		Policy: pb.Policy_builder{
			Id: id,
			Metrics: []*pb.MetricDefinition{
				// Global CPU utilization: container Utilization -> pod Avg.
				pb.MetricDefinition_builder{
					Name:     new("cpu_utilization"),
					Provider: new("kubelet"),
					Params:   map[string]string{"type": "cpu"},
					Aggregation: pb.Aggregation_builder{
						Series: []*pb.SeriesAggregation{
							pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
							pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
						},
					}.Build(),
				}.Build(),
				// Per-node memory utilization: temporal Avg -> Utilization -> pod Avg.
				pb.MetricDefinition_builder{
					Name:     new("mem_utilization_by_node"),
					Provider: new("kubelet"),
					Params:   map[string]string{"type": "memory", "nodeLabel": label.Hostname},
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("Avg"),
							Window: durationpb.New(time.Minute),
						}.Build(),
						Series: []*pb.SeriesAggregation{
							pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
							pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
						},
					}.Build(),
				}.Build(),
				// Per-pod memory utilization: Utilization only (keeps xas.dev/pod).
				pb.MetricDefinition_builder{
					Name:     new("mem_utilization_by_pod"),
					Provider: new("kubelet"),
					Params:   map[string]string{"type": "memory"},
					Aggregation: pb.Aggregation_builder{
						Series: []*pb.SeriesAggregation{
							pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
						},
					}.Build(),
				}.Build(),
			},
		}.Build(),
	}.Build())
	if err != nil {
		t.Fatalf("CreatePolicy failed: %v", err)
	}

	podStart := timestamppb.New(clk.Now().Add(-10 * time.Minute))
	if _, err := client.UpdateWorkload(ctx, pb.UpdateWorkloadRequest_builder{
		Id: id,
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				// pod1: container-level requests on both containers.
				pb.PodState_builder{
					Name:      new("pod1"),
					IsReady:   new(true),
					StartTime: podStart,
					Containers: []*pb.ContainerState{
						pb.ContainerState_builder{Name: new("app"), Requests: map[string]string{"cpu": "100m", "memory": "100Mi"}}.Build(),
						pb.ContainerState_builder{Name: new("sidecar"), Requests: map[string]string{"cpu": "300m", "memory": "300Mi"}}.Build(),
					},
				}.Build(),
				// pod2: pod-level CPU and memory requests (no container requests).
				pb.PodState_builder{
					Name:      new("pod2"),
					IsReady:   new(true),
					StartTime: podStart,
					Requests:  map[string]string{"cpu": "500m", "memory": "1Gi"},
					Containers: []*pb.ContainerState{
						pb.ContainerState_builder{Name: new("app")}.Build(),
						pb.ContainerState_builder{Name: new("sidecar")}.Build(),
					},
				}.Build(),
				// pod3: no resource requests at all (should be dropped by utilization ops).
				pb.PodState_builder{
					Name:      new("pod3"),
					IsReady:   new(true),
					StartTime: podStart,
					Containers: []*pb.ContainerState{
						pb.ContainerState_builder{Name: new("app")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("UpdateWorkload failed: %v", err)
	}

	// Samples without resource_name or with an unsupported resource_name are
	// rejected with InvalidArgument for Utilization metrics.
	for _, invalidResource := range []string{"", "ephemeral-storage"} {
		sample := pb.MetricSample_builder{Name: new("cpu_utilization"), Gauge: new(0.1)}.Build()
		if invalidResource != "" {
			sample.SetResourceName(invalidResource)
		}
		if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
			PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
				Namespace: new("ns"), Name: new("p1"),
				Batches: []*pb.MetricBatch{
					pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{sample}}.Build(),
				},
			}.Build()},
		}.Build()); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("IngestMetrics with resource_name %q error = %v, want InvalidArgument", invalidResource, err)
		}
	}

	mib := float64(1024 * 1024)
	if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				// pod1 on node1:
				//   CPU: (0.1 + 0.1) / (0.1 + 0.3) = 0.5
				//   Mem t0: app 50Mi, sidecar 150Mi
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_utilization"), ResourceName: new("cpu"), Gauge: new(0.1)}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_node"), ResourceName: new("memory"), Gauge: new(50 * mib), Labels: map[string]string{label.Hostname: "node1"}}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_pod"), ResourceName: new("memory"), Gauge: new(50 * mib)}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_utilization"), ResourceName: new("cpu"), Gauge: new(0.1)}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_node"), ResourceName: new("memory"), Gauge: new(150 * mib), Labels: map[string]string{label.Hostname: "node1"}}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_pod"), ResourceName: new("memory"), Gauge: new(150 * mib)}.Build(),
				}}.Build(),
				// pod2 on node2 (pod-level requests: cpu 500m, memory 1Gi):
				//   CPU: (0.35 + 0.10) / 0.5 = 0.9
				//   Mem: (256Mi + 256Mi) / 1024Mi = 0.5
				pb.MetricBatch_builder{PodName: new("pod2"), ContainerName: new("app"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_utilization"), ResourceName: new("cpu"), Gauge: new(0.35)}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_node"), ResourceName: new("memory"), Gauge: new(256 * mib), Labels: map[string]string{label.Hostname: "node2"}}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_pod"), ResourceName: new("memory"), Gauge: new(256 * mib)}.Build(),
				}}.Build(),
				pb.MetricBatch_builder{PodName: new("pod2"), ContainerName: new("sidecar"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_utilization"), ResourceName: new("cpu"), Gauge: new(0.10)}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_node"), ResourceName: new("memory"), Gauge: new(256 * mib), Labels: map[string]string{label.Hostname: "node2"}}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_pod"), ResourceName: new("memory"), Gauge: new(256 * mib)}.Build(),
				}}.Build(),
				// pod3 (no requests): dropped.
				pb.MetricBatch_builder{PodName: new("pod3"), ContainerName: new("app"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("cpu_utilization"), ResourceName: new("cpu"), Gauge: new(1.0)}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_node"), ResourceName: new("memory"), Gauge: new(500 * mib), Labels: map[string]string{label.Hostname: "node1"}}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_pod"), ResourceName: new("memory"), Gauge: new(500 * mib)}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build()); err != nil {
		t.Fatalf("IngestMetrics t0 failed: %v", err)
	}

	// Second scrape for pod1/app memory at t=1010: 150Mi -> temporal Avg(50Mi, 150Mi) = 100Mi.
	// node1 (pod1): (100Mi + 150Mi) / 400Mi = 0.625.
	// pod1 latest mem_utilization_by_pod: (150Mi + 150Mi) / 400Mi = 0.75.
	clk.Advance(10 * time.Second)
	if _, err := client.IngestMetrics(ctx, pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"), Timestamp: timestamppb.New(clk.Now()),
		PolicyMetrics: []*pb.PolicyMetricBatch{pb.PolicyMetricBatch_builder{
			Namespace: new("ns"), Name: new("p1"),
			Batches: []*pb.MetricBatch{
				pb.MetricBatch_builder{PodName: new("pod1"), ContainerName: new("app"), Samples: []*pb.MetricSample{
					pb.MetricSample_builder{Name: new("mem_utilization_by_node"), ResourceName: new("memory"), Gauge: new(150 * mib), Labels: map[string]string{label.Hostname: "node1"}}.Build(),
					pb.MetricSample_builder{Name: new("mem_utilization_by_pod"), ResourceName: new("memory"), Gauge: new(150 * mib)}.Build(),
				}}.Build(),
			},
		}.Build()},
	}.Build()); err != nil {
		t.Fatalf("IngestMetrics t1 failed: %v", err)
	}

	memStore.CalculateAll()
	res := getControlMetrics(t, ctx, client, id)

	wantRes := pb.GetControlMetricsResponse_builder{
		Timestamp:     timestamppb.New(clk.Now()),
		ReadyReplicas: new(int32(3)),
		ControlMetrics: pb.ControlMetrics_builder{
			Values: map[string]float64{
				// Avg(pod1=0.5, pod2=0.9) = 0.7; pod3 dropped.
				"cpu_utilization": 0.7,
			},
			PodMetrics: map[string]*pb.MetricValues{
				"pod1": pb.MetricValues_builder{Values: map[string]float64{"mem_utilization_by_pod": 0.75}}.Build(),
				"pod2": pb.MetricValues_builder{Values: map[string]float64{"mem_utilization_by_pod": 0.5}}.Build(),
			},
			LabelledMetrics: []*pb.LabelledControlMetrics{
				pb.LabelledControlMetrics_builder{
					Name:  new("mem_utilization_by_node"),
					Value: new(0.625),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node1")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("mem_utilization_by_node"),
					Value: new(0.5),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node2")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("mem_utilization_by_pod"),
					Value: new(0.75),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod1")}.Build(),
					},
				}.Build(),
				pb.LabelledControlMetrics_builder{
					Name:  new("mem_utilization_by_pod"),
					Value: new(0.5),
					Labels: []*pb.MetricLabel{
						pb.MetricLabel_builder{Key: new(label.Pod), Value: new("pod2")}.Build(),
					},
				}.Build(),
			},
		}.Build(),
	}.Build()

	if diff := cmp.Diff(wantRes, res, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateApprox(0, 1e-9), sortLabelledMetrics); diff != "" {
		t.Errorf("ControlMetrics mismatch (-want +got):\n%s", diff)
	}
}
