package grpc

import (
	"encoding/base64"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

func TestPageToken_RoundTrip(t *testing.T) {
	want := pageCursor{Cluster: "c1", Namespace: "default", Name: "web"}
	token, err := want.encode()
	if err != nil {
		t.Fatalf("encode() failed: %v", err)
	}
	got, err := decodePageToken(token, "c1")
	if err != nil {
		t.Fatalf("decodePageToken() failed: %v", err)
	}
	if diff := cmp.Diff(&want, got); diff != "" {
		t.Errorf("decodePageToken() mismatch (-want +got):\n%s", diff)
	}
}

func TestDecodePageToken(t *testing.T) {
	otherCluster, err := pageCursor{Cluster: "c2", Namespace: "default", Name: "web"}.encode()
	if err != nil {
		t.Fatalf("encode() failed: %v", err)
	}
	tests := []struct {
		name     string
		token    string
		wantCode codes.Code
	}{
		{name: "empty", token: "", wantCode: codes.OK},
		{name: "not_base64", token: "%%%", wantCode: codes.InvalidArgument},
		{name: "not_json", token: base64.URLEncoding.EncodeToString([]byte("not json")), wantCode: codes.InvalidArgument},
		{name: "other_cluster", token: otherCluster, wantCode: codes.InvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := decodePageToken(tc.token, "c1")
			if gotCode := status.Code(err); gotCode != tc.wantCode {
				t.Fatalf("decodePageToken() code = %v, want %v (err: %v)", gotCode, tc.wantCode, err)
			}
			if got != nil {
				t.Errorf("decodePageToken(): want nil, got: %s", got)
			}
		})
	}
}

func TestEffectivePageSize(t *testing.T) {
	tests := []struct {
		requested int32
		want      int
	}{
		{requested: 0, want: defaultPageSize},
		{requested: 1, want: 1},
		{requested: maxPageSize, want: maxPageSize},
		{requested: maxPageSize + 1, want: maxPageSize},
	}
	for _, tc := range tests {
		if got := effectivePageSize(tc.requested); got != tc.want {
			t.Errorf("effectivePageSize(%d) = %d, want %d", tc.requested, got, tc.want)
		}
	}
}

func TestStartIndex(t *testing.T) {
	var policies []*pb.Policy
	for _, name := range []string{"a", "c", "d"} { // "b" was deleted
		policies = append(policies, pb.Policy_builder{
			Id: pb.PolicyId_builder{
				ClusterName: new("c1"),
				Namespace:   new("default"),
				Name:        new(name),
			}.Build(),
		}.Build())
	}
	cursor := func(name string) *pageCursor {
		return &pageCursor{Cluster: "c1", Namespace: "default", Name: name}
	}
	tests := []struct {
		name   string
		cursor *pageCursor
		want   int
	}{
		{name: "first page", cursor: nil, want: 0},
		{name: "cursor exists", cursor: cursor("a"), want: 1},
		{name: "cursor deleted", cursor: cursor("b"), want: 1},
		{name: "cursor is last", cursor: cursor("d"), want: 3},
		{name: "cursor past end", cursor: cursor("z"), want: 3},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := startIndex(policies, tc.cursor); got != tc.want {
				t.Errorf("startIndex() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestComparePolicies(t *testing.T) {
	ids := [][3]string{
		{"cluster-b", "prod", "api"},
		{"cluster-a", "prod", "web"},
		{"cluster-a", "default", "web"},
		{"cluster-b", "default", "api"},
		{"cluster-a", "prod", "api"},
		{"cluster-a", "default", "api"},
	}
	var policies []*pb.Policy
	for _, id := range ids {
		policies = append(policies, pb.Policy_builder{
			Id: pb.PolicyId_builder{
				ClusterName: new(id[0]),
				Namespace:   new(id[1]),
				Name:        new(id[2]),
			}.Build(),
		}.Build())
	}

	slices.SortFunc(policies, comparePolicies)

	var got []string
	for _, p := range policies {
		id := p.GetId()
		got = append(got, id.GetClusterName()+"/"+id.GetNamespace()+"/"+id.GetName())
	}
	want := []string{
		"cluster-a/default/api",
		"cluster-a/default/web",
		"cluster-a/prod/api",
		"cluster-a/prod/web",
		"cluster-b/default/api",
		"cluster-b/prod/api",
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("comparePolicies() order mismatch (-want +got):\n%s", diff)
	}
}
