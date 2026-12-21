package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podevent"
)

const (
	// DefaultEventRetention is how long pod lifecycle events are retained in
	// memory and durable checkpoints when not overridden by configuration.
	DefaultEventRetention = podevent.DefaultRetention
	// maxEventsPerPolicy bounds per-policy memory and checkpoint size even
	// under extreme pod-recreation storms.
	maxEventsPerPolicy = 5000
	// maxEventLead mirrors maxSampleLead: rejects events timestamped far in the
	// future so bogus clocks cannot pin stale events indefinitely.
	maxEventLead = 5 * time.Minute
)

// ValidatePodEvent validates the structural invariants of a PodEvent across
// gRPC ingestion, in-memory storage, and checkpoint hydration.
func ValidatePodEvent(evt *pb.PodEvent) error {
	if evt == nil {
		return errors.New("event is required")
	}
	if evt.GetId() == "" {
		return errors.New("event id is required")
	}
	if !evt.HasTimestamp() {
		return errors.New("event timestamp is required")
	}
	if err := evt.GetTimestamp().CheckValid(); err != nil {
		return fmt.Errorf("event timestamp is invalid: %w", err)
	}
	if evt.GetTimestamp().AsTime().IsZero() {
		return errors.New("event timestamp must not be zero")
	}
	if evt.GetPodName() == "" {
		return errors.New("event pod_name is required")
	}
	switch evt.WhichDetails() {
	case pb.PodEvent_OomKilled_case:
		oom := evt.GetOomKilled()
		if oom.GetContainerName() == "" {
			return errors.New("oom_killed.container_name is required")
		}
		if oom.GetContainerMemoryLimitBytes() < 0 ||
			oom.GetPodMemoryLimitBytes() < 0 ||
			oom.GetMemoryUsageBytes() < 0 ||
			oom.GetContainerMemoryRequestBytes() < 0 ||
			oom.GetPodMemoryRequestBytes() < 0 {
			return errors.New("oom_killed memory values must not be negative")
		}
	default:
		return errors.New("event details are required")
	}
	return nil
}

// EventStore holds active pod lifecycle events for a single policy, retaining
// only the latest event per (pod_name, container_name, event_type). All
// methods require the caller to hold the owning shard lock.
type EventStore struct {
	bySlot map[podevent.SlotKey]*pb.PodEvent
}

// NewEventStore creates an empty EventStore.
func NewEventStore() *EventStore {
	return &EventStore{
		bySlot: make(map[podevent.SlotKey]*pb.PodEvent),
	}
}

// Len returns the number of stored event slots.
func (es *EventStore) Len() int {
	if es == nil {
		return 0
	}
	return len(es.bySlot)
}

// Add records evt if it is valid, within [now-retention, now+maxEventLead],
// and newer than any existing event in its (pod_name, container_name,
// event_type) slot. It reports whether the stored event set changed.
func (es *EventStore) Add(evt *pb.PodEvent, now time.Time, retention time.Duration) bool {
	if ValidatePodEvent(evt) != nil {
		return false
	}
	ts := evt.GetTimestamp().AsTime()
	if ts.After(now.Add(maxEventLead)) || podevent.IsExpired(evt, now, retention) {
		return false
	}
	slot := podevent.SlotKeyFor(evt)
	if existing, exists := es.bySlot[slot]; exists {
		if !podevent.IsNewer(evt, existing) {
			return false
		}
		es.bySlot[slot] = proto.CloneOf(evt)
		return true
	}
	es.bySlot[slot] = proto.CloneOf(evt)
	if len(es.bySlot) > maxEventsPerPolicy {
		if evictedSlot := es.evictOldest(); evictedSlot == slot {
			return false
		}
	}
	return true
}

func (es *EventStore) evictOldest() podevent.SlotKey {
	var oldestSlot podevent.SlotKey
	var oldestEvt *pb.PodEvent
	for slot, evt := range es.bySlot {
		if oldestEvt == nil || podevent.Compare(evt, oldestEvt) < 0 {
			oldestSlot = slot
			oldestEvt = evt
		}
	}
	delete(es.bySlot, oldestSlot)
	return oldestSlot
}

func (es *EventStore) get(slot podevent.SlotKey) *pb.PodEvent {
	if es == nil {
		return nil
	}
	return es.bySlot[slot]
}

// GC removes events older than retention as of now and reports whether any
// event was deleted.
func (es *EventStore) GC(now time.Time, retention time.Duration) bool {
	if es == nil || len(es.bySlot) == 0 {
		return false
	}
	deleted := false
	for slot, evt := range es.bySlot {
		if podevent.IsExpired(evt, now, retention) {
			delete(es.bySlot, slot)
			deleted = true
		}
	}
	return deleted
}

// HasExpired reports whether es holds at least one expired event as of now.
// It does not mutate es and is safe to call under a read lock.
func (es *EventStore) HasExpired(now time.Time, retention time.Duration) bool {
	if es == nil || len(es.bySlot) == 0 {
		return false
	}
	for _, evt := range es.bySlot {
		if podevent.IsExpired(evt, now, retention) {
			return true
		}
	}
	return false
}

// Snapshot returns deep copies of all non-expired events sorted deterministically
// by (timestamp, id). It does not mutate es and is safe under a read lock.
func (es *EventStore) Snapshot(now time.Time, retention time.Duration) []*pb.PodEvent {
	if es == nil || len(es.bySlot) == 0 {
		return nil
	}
	var out []*pb.PodEvent
	for _, evt := range es.bySlot {
		if podevent.IsExpired(evt, now, retention) {
			continue
		}
		out = append(out, proto.CloneOf(evt))
	}
	podevent.Sort(out)
	return out
}

// Restore imports persisted events into an empty EventStore, returning how
// many were retained and whether any invalid, duplicate, superseded, expired,
// or overflow event was dropped.
func (es *EventStore) Restore(events []*pb.PodEvent, now time.Time, retention time.Duration) (restored int, dropped bool) {
	for _, evt := range events {
		if !es.Add(evt, now, retention) {
			dropped = true
		}
	}
	restored = len(es.bySlot)
	if restored < len(events) {
		dropped = true
	}
	return restored, dropped
}

// MarshalJSON encodes the stored events as a deterministic JSON array for /storez.
func (es *EventStore) MarshalJSON() ([]byte, error) {
	if es == nil || len(es.bySlot) == 0 {
		return []byte("[]"), nil
	}
	events := make([]*pb.PodEvent, 0, len(es.bySlot))
	for _, evt := range es.bySlot {
		events = append(events, evt)
	}
	podevent.Sort(events)
	return json.Marshal(protoJSONSlice(events))
}
