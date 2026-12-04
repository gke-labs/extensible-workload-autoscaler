package grpc_test

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/testing/protocmp"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasgrpc "github.com/gke-labs/extensible-workload-autoscaler/internal/grpc"
)

type recordedCall struct {
	clusterName string
	pageSize    int32
	pageToken   string
	opts        []grpc.CallOption
}

type fakePager struct {
	pages  [][]*pb.Policy
	failAt int
	err    error
	calls  []recordedCall
}

func (f *fakePager) listPolicies(_ context.Context, req *pb.ListPoliciesRequest, opts ...grpc.CallOption) (*pb.ListPoliciesResponse, error) {
	// Snapshot request fields at call time because ListAllPages mutates req.SetPageToken in place.
	f.calls = append(f.calls, recordedCall{
		clusterName: req.GetClusterName(),
		pageSize:    req.GetPageSize(),
		pageToken:   req.GetPageToken(),
		opts:        append([]grpc.CallOption(nil), opts...),
	})
	i := len(f.calls) - 1
	if i == f.failAt {
		return nil, f.err
	}
	resp := pb.ListPoliciesResponse_builder{Policies: f.pages[i]}
	if i+1 < len(f.pages) {
		resp.NextPageToken = new(strconv.Itoa(i + 1))
	}
	return resp.Build(), nil
}

type testCallOption struct {
	grpc.EmptyCallOption
	ID string
}

func newPolicy(name string) *pb.Policy {
	return pb.Policy_builder{
		Id: pb.PolicyId_builder{
			ClusterName: new("c1"),
			Namespace:   new("default"),
			Name:        new(name),
		}.Build(),
	}.Build()
}

func TestListAllPages(t *testing.T) {
	a, b, c, d, e := newPolicy("a"), newPolicy("b"), newPolicy("c"), newPolicy("d"), newPolicy("e")
	anError := errors.New("an error")

	tests := []struct {
		name      string
		pages     [][]*pb.Policy
		failAt    int
		failErr   error
		req       *pb.ListPoliciesRequest
		want      []*pb.Policy
		wantErr   error
		wantCalls []recordedCall
	}{
		{
			name:   "multiple_pages",
			pages:  [][]*pb.Policy{{a, b}, {c}, {d, e}},
			failAt: -1,
			req: pb.ListPoliciesRequest_builder{
				ClusterName: new("c1"),
				PageSize:    new(int32(2)),
				PageToken:   new("stale-initial"),
			}.Build(),
			want: []*pb.Policy{a, b, c, d, e},
			wantCalls: []recordedCall{
				{clusterName: "c1", pageSize: 2, pageToken: ""},
				{clusterName: "c1", pageSize: 2, pageToken: "1"},
				{clusterName: "c1", pageSize: 2, pageToken: "2"},
			},
		},
		{
			name:   "single_page",
			pages:  [][]*pb.Policy{{a}},
			failAt: -1,
			req:    pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build(),
			want:   []*pb.Policy{a},
			wantCalls: []recordedCall{
				{clusterName: "c1", pageToken: ""},
			},
		},
		{
			name:   "empty_response",
			pages:  [][]*pb.Policy{{}},
			failAt: -1,
			req:    pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build(),
			want:   nil,
			wantCalls: []recordedCall{
				{clusterName: "c1", pageToken: ""},
			},
		},
		{
			name:    "error_discards_partial_results",
			pages:   [][]*pb.Policy{{a}, {b}},
			failAt:  1,
			failErr: anError,
			req:     pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build(),
			wantErr: anError,
			wantCalls: []recordedCall{
				{clusterName: "c1", pageToken: ""},
				{clusterName: "c1", pageToken: "1"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakePager{
				pages:  tc.pages,
				failAt: tc.failAt,
				err:    tc.failErr,
			}

			got, err := xasgrpc.ListAllPages(context.Background(), tc.req, f.listPolicies, (*pb.ListPoliciesResponse).GetPolicies)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) || got != nil {
					t.Errorf("ListAllPages() = %v, %v; want nil, %v", got, err, tc.wantErr)
				}
			} else {
				if err != nil {
					t.Fatalf("ListAllPages() failed: %v", err)
				}
				if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
					t.Errorf("ListAllPages() mismatch (-want +got):\n%s", diff)
				}
			}

			if diff := cmp.Diff(tc.wantCalls, f.calls, cmp.AllowUnexported(recordedCall{})); diff != "" {
				t.Errorf("recorded calls mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestListAllPagesForwardsCallOptions(t *testing.T) {
	f := &fakePager{
		pages:  [][]*pb.Policy{{newPolicy("a")}, {newPolicy("b")}},
		failAt: -1,
	}
	opt1 := testCallOption{ID: "first"}
	opt2 := testCallOption{ID: "second"}
	req := pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build()

	_, err := xasgrpc.ListAllPages(context.Background(), req, f.listPolicies, (*pb.ListPoliciesResponse).GetPolicies, opt1, opt2)
	if err != nil {
		t.Fatalf("ListAllPages() failed: %v", err)
	}
	wantOpts := []grpc.CallOption{opt1, opt2}
	for i, call := range f.calls {
		if diff := cmp.Diff(wantOpts, call.opts); diff != "" {
			t.Errorf("call %d options mismatch (-want +got):\n%s", i, diff)
		}
	}
}

// Compile-time check that pb.XASServerClient.ListPolicies works directly with ListAllPages.
func TestListAllPages_XASServerClientSignature(t *testing.T) {
	var client pb.XASServerClient
	if client != nil {
		req := pb.ListPoliciesRequest_builder{ClusterName: new("c1")}.Build()
		_, _ = xasgrpc.ListAllPages(context.Background(), req, client.ListPolicies, (*pb.ListPoliciesResponse).GetPolicies)
	}
}
