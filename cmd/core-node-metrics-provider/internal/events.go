package internal

import (
	"container/list"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

const (
	// maxNodeDedupKeys bounds the per-node deduplication cache so informer
	// resyncs do not re-emit already reported events while capping memory.
	maxNodeDedupKeys = 10000
	eventQueueSize   = 500
)

type policySelector struct {
	namespace string
	name      string
	selector  labels.Selector
}

// eventDedupCache is a bounded FIFO set of recently reported (policy, eventID)
// keys to suppress duplicate event RPCs across informer resyncs.
type eventDedupCache struct {
	mu    sync.Mutex
	seen  map[string]*list.Element
	order *list.List
	limit int
}

func newEventDedupCache(limit int) *eventDedupCache {
	return &eventDedupCache{
		seen:  make(map[string]*list.Element),
		order: list.New(),
		limit: limit,
	}
}

// markSeen records key and reports true if key was not previously seen.
func (c *eventDedupCache) markSeen(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.seen[key]; ok {
		return false
	}
	if c.limit > 0 && c.order.Len() >= c.limit {
		front := c.order.Front()
		c.order.Remove(front)
		delete(c.seen, front.Value.(string))
	}
	c.seen[key] = c.order.PushBack(key)
	return true
}

// forget removes key from the cache so a failed or dropped event can be
// retried on a subsequent pod update or reconcile sweep.
func (c *eventDedupCache) forget(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.seen[key]
	if !ok {
		return
	}
	c.order.Remove(elem)
	delete(c.seen, key)
}

func eventDedupKey(namespace, name, eventID string) string {
	return namespace + "/" + name + "\x00" + eventID
}

// extractPodEvents inspects pod status and returns any OOMKilled lifecycle
// events across regular and init containers.
func extractPodEvents(pod *corev1.Pod, lastMem func(ns, pod, container string, oomAt time.Time) int64, now time.Time) []*pb.PodEvent {
	if pod == nil {
		return nil
	}
	podKey := string(pod.UID)
	if podKey == "" {
		podKey = pod.Namespace + "/" + pod.Name
	}

	var events []*pb.PodEvent
	var seen map[string]struct{}
	add := func(evt *pb.PodEvent) {
		if seen == nil {
			seen = make(map[string]struct{})
		}
		if _, dup := seen[evt.GetId()]; dup {
			return
		}
		seen[evt.GetId()] = struct{}{}
		events = append(events, evt)
	}

	podMemLimit := podMemoryLimitBytes(pod)
	podMemRequest := podMemoryRequestBytes(pod)
	extractContainerOOMEvents(pod, podKey, pod.Status.ContainerStatuses, pod.Spec.Containers, podMemLimit, podMemRequest, lastMem, now, add)
	extractContainerOOMEvents(pod, podKey, pod.Status.InitContainerStatuses, pod.Spec.InitContainers, podMemLimit, podMemRequest, lastMem, now, add)
	return events
}

func extractContainerOOMEvents(
	pod *corev1.Pod,
	podKey string,
	statuses []corev1.ContainerStatus,
	specs []corev1.Container,
	podMemLimit int64,
	podMemRequest int64,
	lastMem func(ns, pod, container string, oomAt time.Time) int64,
	now time.Time,
	add func(*pb.PodEvent),
) {
	for _, cs := range statuses {
		for _, term := range []*corev1.ContainerStateTerminated{cs.LastTerminationState.Terminated, cs.State.Terminated} {
			if term == nil || term.Reason != "OOMKilled" {
				continue
			}
			finishedAt := term.FinishedAt.Time
			ts := finishedAt
			var id string
			switch {
			case term.ContainerID != "":
				id = fmt.Sprintf("%s/%s/oom/%s", podKey, cs.Name, term.ContainerID)
			case !ts.IsZero():
				id = fmt.Sprintf("%s/%s/oom/%d", podKey, cs.Name, ts.UnixNano())
			default:
				id = fmt.Sprintf("%s/%s/oom/restart-%d", podKey, cs.Name, cs.RestartCount)
			}
			if ts.IsZero() {
				ts = now
			}
			var usage int64
			if lastMem != nil && now.Sub(ts) <= lastMemRetention {
				usage = lastMem(pod.Namespace, pod.Name, cs.Name, finishedAt)
			}
			add(pb.PodEvent_builder{
				Id:        new(id),
				Timestamp: timestamppb.New(ts),
				PodName:   new(pod.Name),
				PodUid:    new(string(pod.UID)),
				NodeName:  new(pod.Spec.NodeName),
				OomKilled: pb.OOMKilledEvent_builder{
					ContainerName:               new(cs.Name),
					ContainerMemoryLimitBytes:   new(containerMemoryLimitBytes(cs, specs)),
					PodMemoryLimitBytes:         new(podMemLimit),
					MemoryUsageBytes:            new(usage),
					ExitCode:                    new(term.ExitCode),
					ContainerMemoryRequestBytes: new(containerMemoryRequestBytes(cs, specs)),
					PodMemoryRequestBytes:       new(podMemRequest),
				}.Build(),
			}.Build())
		}
	}
}

func containerMemoryLimitBytes(cs corev1.ContainerStatus, specs []corev1.Container) int64 {
	if cs.Resources != nil {
		if q, ok := cs.Resources.Limits[corev1.ResourceMemory]; ok && q.Value() > 0 {
			return q.Value()
		}
	}
	for _, spec := range specs {
		if spec.Name == cs.Name {
			if q, ok := spec.Resources.Limits[corev1.ResourceMemory]; ok && q.Value() > 0 {
				return q.Value()
			}
			return 0
		}
	}
	return 0
}

func podMemoryLimitBytes(pod *corev1.Pod) int64 {
	if pod.Status.Resources != nil {
		if q, ok := pod.Status.Resources.Limits[corev1.ResourceMemory]; ok && q.Value() > 0 {
			return q.Value()
		}
	}
	if pod.Spec.Resources != nil {
		if q, ok := pod.Spec.Resources.Limits[corev1.ResourceMemory]; ok && q.Value() > 0 {
			return q.Value()
		}
	}
	return 0
}

func containerMemoryRequestBytes(cs corev1.ContainerStatus, specs []corev1.Container) int64 {
	if cs.Resources != nil {
		if q, ok := cs.Resources.Requests[corev1.ResourceMemory]; ok && q.Value() > 0 {
			return q.Value()
		}
	}
	if q, ok := cs.AllocatedResources[corev1.ResourceMemory]; ok && q.Value() > 0 {
		return q.Value()
	}
	for _, spec := range specs {
		if spec.Name == cs.Name {
			if q, ok := spec.Resources.Requests[corev1.ResourceMemory]; ok && q.Value() > 0 {
				return q.Value()
			}
			return 0
		}
	}
	return 0
}

func podMemoryRequestBytes(pod *corev1.Pod) int64 {
	if pod.Status.Resources != nil {
		if q, ok := pod.Status.Resources.Requests[corev1.ResourceMemory]; ok && q.Value() > 0 {
			return q.Value()
		}
	}
	if pod.Spec.Resources != nil {
		if q, ok := pod.Spec.Resources.Requests[corev1.ResourceMemory]; ok && q.Value() > 0 {
			return q.Value()
		}
	}
	return 0
}
