// Package podevent provides shared coalescing, ordering, and retention helpers
// for PodEvent messages used by both xas-server and recommenders.
package podevent

import (
	"cmp"
	"slices"
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

// DefaultRetention is how long pod lifecycle events are retained when not
// overridden by server configuration.
const DefaultRetention = 24 * time.Hour

// SlotKey uniquely identifies the coalescing slot for a PodEvent: only the
// latest active event per (pod_name, container_name, event_type) is retained.
type SlotKey struct {
	PodName       string
	ContainerName string
	Kind          uint32
}

// SlotKeyFor returns the coalescing slot key for evt.
func SlotKeyFor(evt *pb.PodEvent) SlotKey {
	var container string
	switch evt.WhichDetails() {
	case pb.PodEvent_OomKilled_case:
		container = evt.GetOomKilled().GetContainerName()
	}
	return SlotKey{
		PodName:       evt.GetPodName(),
		ContainerName: container,
		Kind:          uint32(evt.WhichDetails()),
	}
}

// IsNewer reports whether incoming supersedes existing within the same
// SlotKey. Duplicate IDs always return false so resyncs cannot overwrite the
// original recorded event. Ties on 1-second Kubernetes timestamps break
// deterministically by higher ID so mutable post-resize pod status fields can
// never supersede an earlier event.
func IsNewer(incoming, existing *pb.PodEvent) bool {
	if incoming == nil {
		return false
	}
	if existing == nil {
		return true
	}
	if incoming.GetId() == existing.GetId() {
		return false
	}
	inTS := incoming.GetTimestamp().AsTime()
	exTS := existing.GetTimestamp().AsTime()
	if inTS.After(exTS) {
		return true
	}
	if inTS.Before(exTS) {
		return false
	}
	return incoming.GetId() > existing.GetId()
}

// IsExpired reports whether evt is older than retention as of now.
func IsExpired(evt *pb.PodEvent, now time.Time, retention time.Duration) bool {
	if retention <= 0 || !evt.HasTimestamp() {
		return false
	}
	return now.Sub(evt.GetTimestamp().AsTime()) > retention
}

// Compare orders two PodEvents deterministically by (timestamp, id), breaking
// ties by SlotKey (pod_name, container_name, kind) so every entry in a
// coalesced store has a strict total order.
func Compare(a, b *pb.PodEvent) int {
	if c := a.GetTimestamp().AsTime().Compare(b.GetTimestamp().AsTime()); c != 0 {
		return c
	}
	if c := cmp.Compare(a.GetId(), b.GetId()); c != 0 {
		return c
	}
	ka, kb := SlotKeyFor(a), SlotKeyFor(b)
	return cmp.Or(
		cmp.Compare(ka.PodName, kb.PodName),
		cmp.Compare(ka.ContainerName, kb.ContainerName),
		cmp.Compare(ka.Kind, kb.Kind),
	)
}

// Sort sorts events in place by Compare.
func Sort(events []*pb.PodEvent) {
	slices.SortFunc(events, Compare)
}
