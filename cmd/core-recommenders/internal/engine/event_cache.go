package engine

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/engine/watchclient"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podevent"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// eventCache maintains active pod lifecycle events per policy from a
// WatchEvents diff stream, coalescing to the latest event per (pod_name,
// container_name, event_type). During initial sync and reconnects, incoming
// snapshot chunks accumulate in staging and swap into active atomically on
// Synced so transient disconnects do not drop active OOM floors.
type eventCache struct {
	retention  time.Duration
	syncing    bool
	syncedOnce bool
	active     map[policy.ID]map[podevent.SlotKey]*pb.PodEvent
	staging    map[policy.ID]map[podevent.SlotKey]*pb.PodEvent
}

func newEventCache() *eventCache {
	return &eventCache{
		retention: podevent.DefaultRetention,
		syncing:   true,
		active:    make(map[policy.ID]map[podevent.SlotKey]*pb.PodEvent),
	}
}

// SyncedOnce reports whether the initial WatchEvents snapshot has completed at
// least once.
func (c *eventCache) SyncedOnce() bool {
	return c.syncedOnce
}

func (c *eventCache) effectiveRetention() time.Duration {
	if c.retention > 0 {
		return c.retention
	}
	return podevent.DefaultRetention
}

// Apply updates the cache from a WatchEvents message and returns the sorted
// policy IDs whose active event set changed and should be re-evaluated.
func (c *eventCache) Apply(clusterName string, msg watchclient.EventWatchMessage, now time.Time) []policy.ID {
	if msg.Reset {
		c.syncing = true
		c.staging = nil
		return nil
	}
	resp := msg.Msg
	if resp == nil {
		return nil
	}
	prevRet := c.effectiveRetention()
	if resp.HasEventRetention() {
		if d := resp.GetEventRetention().AsDuration(); d > 0 {
			c.retention = d
		}
	}
	ret := c.effectiveRetention()

	var changed []policy.ID
	switch resp.WhichEvent() {
	case pb.WatchEventsResponse_Added_case:
		added := resp.GetAdded()
		id := policy.IDFromProto(added.GetId())
		if id.Cluster == clusterName {
			target := c.active
			if c.syncing {
				if c.staging == nil {
					c.staging = make(map[policy.ID]map[podevent.SlotKey]*pb.PodEvent)
				}
				target = c.staging
			}
			addedChanged := false
			for _, evt := range added.GetEvents() {
				if evt == nil || evt.GetId() == "" || evt.GetPodName() == "" {
					continue
				}
				if podevent.IsExpired(evt, now, ret) {
					continue
				}
				bySlot := target[id]
				if bySlot == nil {
					bySlot = make(map[podevent.SlotKey]*pb.PodEvent)
					target[id] = bySlot
				}
				slot := podevent.SlotKeyFor(evt)
				if podevent.IsNewer(evt, bySlot[slot]) {
					bySlot[slot] = evt
					addedChanged = true
				}
			}
			if !c.syncing && addedChanged {
				changed = append(changed, id)
			}
		}

	case pb.WatchEventsResponse_PolicyDeleted_case:
		id := policy.IDFromProto(resp.GetPolicyDeleted())
		if id.Cluster == clusterName {
			if c.syncing {
				delete(c.staging, id)
			} else {
				delete(c.active, id)
			}
		}
		// Never return deleted policies for re-evaluation: the server already
		// dropped PolicyState, and engine.state may still hold stale state
		// until the next Tick.

	case pb.WatchEventsResponse_Synced_case:
		next := c.staging
		if next == nil {
			next = make(map[policy.ID]map[podevent.SlotKey]*pb.PodEvent)
		}
		pruneMap(next, now, ret)
		// Do not prune c.active before diffing: events that expired during
		// disconnect or due to a shorter reloaded retention must surface as
		// changed so the engine re-evaluates those policies.
		changed = diffPolicyEventMaps(c.active, next)
		c.active = next
		c.staging = nil
		c.syncing = false
		c.syncedOnce = true
		return changed
	}

	if !c.syncing && ret < prevRet {
		if expired := c.PruneExpired(now); len(expired) > 0 {
			changed = mergeSortedPolicyIDs(changed, expired)
		}
	}
	return changed
}

func mergeSortedPolicyIDs(a, b []policy.ID) []policy.ID {
	merged := make([]policy.ID, 0, len(a)+len(b))
	merged = append(merged, a...)
	merged = append(merged, b...)
	slices.SortFunc(merged, comparePolicyID)
	return slices.Compact(merged)
}

// ActiveEvents returns the non-expired events for id ordered by (timestamp, id).
func (c *eventCache) ActiveEvents(id policy.ID, now time.Time) []*pb.PodEvent {
	bySlot := c.active[id]
	if len(bySlot) == 0 {
		return nil
	}
	ret := c.effectiveRetention()
	var out []*pb.PodEvent
	for slot, evt := range bySlot {
		if podevent.IsExpired(evt, now, ret) {
			delete(bySlot, slot)
			continue
		}
		out = append(out, evt)
	}
	if len(bySlot) == 0 {
		delete(c.active, id)
		return nil
	}
	podevent.Sort(out)
	return out
}

// HasActive reports whether id currently has at least one non-expired event
// without mutating the cache.
func (c *eventCache) HasActive(id policy.ID, now time.Time) bool {
	ret := c.effectiveRetention()
	for _, evt := range c.active[id] {
		if !podevent.IsExpired(evt, now, ret) {
			return true
		}
	}
	return false
}

// PruneExpired drops expired events across all policies and returns the sorted
// policy IDs that had at least one event expire.
func (c *eventCache) PruneExpired(now time.Time) []policy.ID {
	ret := c.effectiveRetention()
	var changed []policy.ID
	for id, bySlot := range c.active {
		removed := false
		for slot, evt := range bySlot {
			if podevent.IsExpired(evt, now, ret) {
				delete(bySlot, slot)
				removed = true
			}
		}
		if len(bySlot) == 0 {
			delete(c.active, id)
		}
		if removed {
			changed = append(changed, id)
		}
	}
	slices.SortFunc(changed, comparePolicyID)
	return changed
}

func pruneMap(m map[policy.ID]map[podevent.SlotKey]*pb.PodEvent, now time.Time, ret time.Duration) {
	for id, bySlot := range m {
		for slot, evt := range bySlot {
			if podevent.IsExpired(evt, now, ret) {
				delete(bySlot, slot)
			}
		}
		if len(bySlot) == 0 {
			delete(m, id)
		}
	}
}

func diffPolicyEventMaps(prev, next map[policy.ID]map[podevent.SlotKey]*pb.PodEvent) []policy.ID {
	keys := make(map[policy.ID]struct{}, len(prev)+len(next))
	for id := range prev {
		keys[id] = struct{}{}
	}
	for id := range next {
		keys[id] = struct{}{}
	}
	var changed []policy.ID
	for id := range keys {
		if !maps.EqualFunc(prev[id], next[id], func(a, b *pb.PodEvent) bool { return proto.Equal(a, b) }) {
			changed = append(changed, id)
		}
	}
	slices.SortFunc(changed, comparePolicyID)
	return changed
}

func comparePolicyID(a, b policy.ID) int {
	return cmp.Or(
		cmp.Compare(a.Cluster, b.Cluster),
		cmp.Compare(a.Namespace, b.Namespace),
		cmp.Compare(a.Name, b.Name),
	)
}
