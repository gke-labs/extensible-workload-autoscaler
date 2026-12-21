package grpc

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podevent"
)

const (
	defaultPageSize = 100
	maxPageSize     = 1000
)

func effectivePageSize(requested int32) int {
	switch {
	case requested == 0:
		return defaultPageSize
	case requested > maxPageSize:
		return maxPageSize
	default:
		return int(requested)
	}
}

func comparePolicies(p1, p2 *pb.Policy) int {
	id1, id2 := p1.GetId(), p2.GetId()
	return cmp.Or(
		cmp.Compare(id1.GetClusterName(), id2.GetClusterName()),
		cmp.Compare(id1.GetNamespace(), id2.GetNamespace()),
		cmp.Compare(id1.GetName(), id2.GetName()),
	)
}

// startIndex returns the index of the first policy sorted after cursor in
// policies, which must be sorted by cluster, namespace and name. A nil cursor
// (first page) starts at 0. The cursor's policy need not exist anymore: if it
// was deleted, the search lands on its would-be position, which already is
// the next policy.
func startIndex(policies []*pb.Policy, cursor *pageCursor) int {
	if cursor == nil {
		return 0
	}
	i, found := slices.BinarySearchFunc(policies, cursor, func(p *pb.Policy, c *pageCursor) int {
		id := p.GetId()
		return cmp.Or(
			cmp.Compare(id.GetClusterName(), c.Cluster),
			cmp.Compare(id.GetNamespace(), c.Namespace),
			cmp.Compare(id.GetName(), c.Name),
		)
	})
	if found {
		return i + 1
	}
	return i
}

type pageCursor struct {
	Cluster   string `json:"c"`
	Namespace string `json:"ns"`
	Name      string `json:"n"`
}

func (c pageCursor) encode() (string, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return base64.URLEncoding.EncodeToString(b), nil
}

func decodePageToken(token, clusterName string) (*pageCursor, error) {
	if token == "" {
		return nil, nil
	}
	b, err := base64.URLEncoding.DecodeString(token)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid page_token")
	}
	var c pageCursor
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid page_token")
	}
	if c.Cluster != clusterName {
		return nil, status.Errorf(codes.InvalidArgument, "page_token was issued for a different cluster_name")
	}
	return &c, nil
}

type eventPageCursor struct {
	Cluster       string `json:"c"`
	Namespace     string `json:"ns"`
	Name          string `json:"n"`
	Seconds       int64  `json:"s"`
	Nanos         int32  `json:"ns_t"`
	EventID       string `json:"id"`
	PodName       string `json:"p"`
	ContainerName string `json:"cn,omitempty"`
	Kind          uint32 `json:"k"`
}

func (c eventPageCursor) encode() (string, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return base64.URLEncoding.EncodeToString(b), nil
}

func decodeEventPageToken(token string, id *pb.PolicyId) (*eventPageCursor, error) {
	if token == "" {
		return nil, nil
	}
	b, err := base64.URLEncoding.DecodeString(token)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid page_token")
	}
	var c eventPageCursor
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid page_token")
	}
	if c.EventID == "" || c.PodName == "" || c.Nanos < 0 || c.Nanos >= 1_000_000_000 {
		return nil, status.Errorf(codes.InvalidArgument, "invalid page_token")
	}
	if c.Cluster != id.GetClusterName() || c.Namespace != id.GetNamespace() || c.Name != id.GetName() {
		return nil, status.Errorf(codes.InvalidArgument, "page_token was issued for a different policy")
	}
	return &c, nil
}

// eventStartIndex returns the index of the first event sorted after cursor in
// events, which must be sorted by podevent.Compare.
func eventStartIndex(events []*pb.PodEvent, cursor *eventPageCursor) int {
	if cursor == nil {
		return 0
	}
	i, found := slices.BinarySearchFunc(events, cursor, func(e *pb.PodEvent, c *eventPageCursor) int {
		ts := e.GetTimestamp()
		k := podevent.SlotKeyFor(e)
		return cmp.Or(
			cmp.Compare(ts.GetSeconds(), c.Seconds),
			cmp.Compare(ts.GetNanos(), c.Nanos),
			cmp.Compare(e.GetId(), c.EventID),
			cmp.Compare(k.PodName, c.PodName),
			cmp.Compare(k.ContainerName, c.ContainerName),
			cmp.Compare(k.Kind, c.Kind),
		)
	})
	if found {
		return i + 1
	}
	return i
}
