package store

import (
	"sync"
	"time"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

const (
	// watchEventChunkSize bounds the number of PodEvents per WatchEvents
	// message so initial syncs and large bursts stay well below gRPC limits.
	watchEventChunkSize = 500
	// eventWatcherChanCapacity bounds how many live WatchEvents messages a
	// subscriber may lag behind before being closed with ResourceExhausted.
	eventWatcherChanCapacity = 1000
)

// PodEventWatchMsg represents a single message delivered on a WatchEvents stream.
type PodEventWatchMsg struct {
	Retention     time.Duration
	AddedID       *pb.PolicyId
	Added         []*pb.PodEvent
	Synced        bool
	PolicyDeleted *pb.PolicyId
}

type eventWatcher struct {
	ch chan PodEventWatchMsg
}

// EventWatchers manages live WatchEvents diff subscribers for a single cluster.
// It is a leaf lock (never calls back into MemoryStore).
type EventWatchers struct {
	mu       sync.Mutex
	watchers map[*eventWatcher]struct{}
}

// NewEventWatchers creates an EventWatchers registry for one cluster.
func NewEventWatchers() *EventWatchers {
	return &EventWatchers{
		watchers: make(map[*eventWatcher]struct{}),
	}
}

// Subscribe registers a live subscriber and returns its channel and unwatch
// function. If the subscriber does not drain fast enough, Publish closes its
// channel and unregisters it so the caller reconnects and resyncs.
func (w *EventWatchers) Subscribe() (<-chan PodEventWatchMsg, func()) {
	w.mu.Lock()
	defer w.mu.Unlock()

	ew := &eventWatcher{ch: make(chan PodEventWatchMsg, eventWatcherChanCapacity)}
	w.watchers[ew] = struct{}{}

	unwatch := func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if _, ok := w.watchers[ew]; ok {
			delete(w.watchers, ew)
			close(ew.ch)
		}
	}
	return ew.ch, unwatch
}

// Publish delivers msg to every active subscriber without blocking. Any
// subscriber whose buffer is full is closed and dropped.
func (w *EventWatchers) Publish(msg PodEventWatchMsg) {
	w.mu.Lock()
	defer w.mu.Unlock()

	for ew := range w.watchers {
		select {
		case ew.ch <- msg:
		default:
			close(ew.ch)
			delete(w.watchers, ew)
		}
	}
}

func chunkPodEventMsgs(policyID *pb.PolicyId, events []*pb.PodEvent, retention time.Duration) []PodEventWatchMsg {
	if len(events) == 0 {
		return nil
	}
	msgs := make([]PodEventWatchMsg, 0, (len(events)+watchEventChunkSize-1)/watchEventChunkSize)
	for start := 0; start < len(events); start += watchEventChunkSize {
		end := min(start+watchEventChunkSize, len(events))
		msgs = append(msgs, PodEventWatchMsg{
			Retention: retention,
			AddedID:   policyID,
			Added:     events[start:end],
		})
	}
	return msgs
}
