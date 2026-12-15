package policy

import (
	"encoding/json"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

func TestIDProtoRoundTrip(t *testing.T) {
	want := pb.PolicyId_builder{
		ClusterName: new("c1"),
		Namespace:   new("ns"),
		Name:        new("pol"),
	}.Build()
	id := IDFromProto(want)
	if got := (ID{Cluster: "c1", Namespace: "ns", Name: "pol"}); id != got {
		t.Errorf("IDFromProto() = %v, want %v", id, got)
	}
	if got := id.Proto(); !proto.Equal(got, want) {
		t.Errorf("Proto() = %v, want %v", got, want)
	}
}

func TestIDFromNilProto(t *testing.T) {
	if got := IDFromProto(nil); got != (ID{}) {
		t.Errorf("IDFromProto(nil) = %v, want zero ID", got)
	}
}

func TestIDText(t *testing.T) {
	id := ID{Cluster: "c1", Namespace: "ns", Name: "pol"}
	if got, want := id.String(), "c1/ns/pol"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
	b, err := json.Marshal(map[ID]int{id: 1})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	if got, want := string(b), `{"c1/ns/pol":1}`; got != want {
		t.Errorf("json.Marshal() = %s, want %s", got, want)
	}
}
