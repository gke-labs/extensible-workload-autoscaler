package internal

import (
	"context"
	"math"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

func TestExtractPodEvents(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	recent := now.Add(-30 * time.Second)
	stale := now.Add(-15 * time.Minute)

	lastMem := func(ns, pod, container string, _ time.Time) int64 {
		if ns == "prod" && pod == "web-0" && container == "app" {
			return 240 << 20
		}
		return 0
	}

	tests := []struct {
		name string
		pod  *corev1.Pod
		want []*pb.PodEvent
	}{
		{
			name: "oom_killed_container_with_limits_requests_and_recent_usage",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "prod",
					Name:      "web-0",
					UID:       types.UID("uid-1"),
				},
				Spec: corev1.PodSpec{
					NodeName: "node-a",
					Resources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceMemory: resource.MustParse("384Mi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceMemory: resource.MustParse("512Mi"),
						},
					},
					Containers: []corev1.Container{
						{
							Name: "app",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceMemory: resource.MustParse("192Mi"),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceMemory: resource.MustParse("256Mi"),
								},
							},
						},
					},
				},
				Status: corev1.PodStatus{
					ContainerStatuses: []corev1.ContainerStatus{
						{
							Name: "app",
							LastTerminationState: corev1.ContainerState{
								Terminated: &corev1.ContainerStateTerminated{
									Reason:      "OOMKilled",
									ExitCode:    137,
									ContainerID: "containerd://abc",
									FinishedAt:  metav1.NewTime(recent),
								},
							},
						},
					},
				},
			},
			want: []*pb.PodEvent{
				pb.PodEvent_builder{
					Id:        new("uid-1/app/oom/containerd://abc"),
					Timestamp: timestamppb.New(recent),
					PodName:   new("web-0"),
					PodUid:    new("uid-1"),
					NodeName:  new("node-a"),
					OomKilled: pb.OOMKilledEvent_builder{
						ContainerName:               new("app"),
						ContainerMemoryLimitBytes:   new(int64(256 << 20)),
						PodMemoryLimitBytes:         new(int64(512 << 20)),
						ContainerMemoryRequestBytes: new(int64(192 << 20)),
						PodMemoryRequestBytes:       new(int64(384 << 20)),
						MemoryUsageBytes:            new(int64(240 << 20)),
						ExitCode:                    new(int32(137)),
					}.Build(),
				}.Build(),
			},
		},
		{
			name: "oom_killed_limitless_pod_captures_allocated_request",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "nolimit-0", UID: types.UID("uid-nl")},
				Spec: corev1.PodSpec{
					NodeName: "node-a",
					Containers: []corev1.Container{
						{
							Name: "app",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("128Mi")},
							},
						},
					},
				},
				Status: corev1.PodStatus{
					ContainerStatuses: []corev1.ContainerStatus{
						{
							Name: "app",
							AllocatedResources: corev1.ResourceList{
								corev1.ResourceMemory: resource.MustParse("300Mi"),
							},
							LastTerminationState: corev1.ContainerState{
								Terminated: &corev1.ContainerStateTerminated{
									Reason:      "OOMKilled",
									ExitCode:    137,
									ContainerID: "containerd://nl1",
									FinishedAt:  metav1.NewTime(recent),
								},
							},
						},
					},
				},
			},
			want: []*pb.PodEvent{
				pb.PodEvent_builder{
					Id:        new("uid-nl/app/oom/containerd://nl1"),
					Timestamp: timestamppb.New(recent),
					PodName:   new("nolimit-0"),
					PodUid:    new("uid-nl"),
					NodeName:  new("node-a"),
					OomKilled: pb.OOMKilledEvent_builder{
						ContainerName:               new("app"),
						ContainerMemoryLimitBytes:   new(int64(0)),
						PodMemoryLimitBytes:         new(int64(0)),
						ContainerMemoryRequestBytes: new(int64(300 << 20)),
						PodMemoryRequestBytes:       new(int64(0)),
						MemoryUsageBytes:            new(int64(0)),
						ExitCode:                    new(int32(137)),
					}.Build(),
				}.Build(),
			},
		},
		{
			name: "stale_oom_ignores_current_memory_usage",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "web-0", UID: types.UID("uid-1")},
				Spec: corev1.PodSpec{
					NodeName: "node-a",
					Containers: []corev1.Container{
						{
							Name: "app",
							Resources: corev1.ResourceRequirements{
								Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")},
							},
						},
					},
				},
				Status: corev1.PodStatus{
					ContainerStatuses: []corev1.ContainerStatus{
						{
							Name: "app",
							LastTerminationState: corev1.ContainerState{
								Terminated: &corev1.ContainerStateTerminated{
									Reason:      "OOMKilled",
									ExitCode:    137,
									ContainerID: "containerd://old",
									FinishedAt:  metav1.NewTime(stale),
								},
							},
						},
					},
				},
			},
			want: []*pb.PodEvent{
				pb.PodEvent_builder{
					Id:        new("uid-1/app/oom/containerd://old"),
					Timestamp: timestamppb.New(stale),
					PodName:   new("web-0"),
					PodUid:    new("uid-1"),
					NodeName:  new("node-a"),
					OomKilled: pb.OOMKilledEvent_builder{
						ContainerName:               new("app"),
						ContainerMemoryLimitBytes:   new(int64(256 << 20)),
						PodMemoryLimitBytes:         new(int64(0)),
						ContainerMemoryRequestBytes: new(int64(0)),
						PodMemoryRequestBytes:       new(int64(0)),
						MemoryUsageBytes:            new(int64(0)),
						ExitCode:                    new(int32(137)),
					}.Build(),
				}.Build(),
			},
		},
		{
			name: "oom_in_init_container",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "job-0", UID: types.UID("uid-2")},
				Spec: corev1.PodSpec{
					NodeName: "node-b",
					InitContainers: []corev1.Container{
						{
							Name: "migrate",
							Resources: corev1.ResourceRequirements{
								Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("128Mi")},
							},
						},
					},
				},
				Status: corev1.PodStatus{
					InitContainerStatuses: []corev1.ContainerStatus{
						{
							Name: "migrate",
							State: corev1.ContainerState{
								Terminated: &corev1.ContainerStateTerminated{
									Reason:     "OOMKilled",
									ExitCode:   137,
									FinishedAt: metav1.NewTime(recent),
								},
							},
						},
					},
				},
			},
			want: []*pb.PodEvent{
				pb.PodEvent_builder{
					Id:        new("uid-2/migrate/oom/" + strconv.FormatInt(recent.UnixNano(), 10)),
					Timestamp: timestamppb.New(recent),
					PodName:   new("job-0"),
					PodUid:    new("uid-2"),
					NodeName:  new("node-b"),
					OomKilled: pb.OOMKilledEvent_builder{
						ContainerName:               new("migrate"),
						ContainerMemoryLimitBytes:   new(int64(128 << 20)),
						PodMemoryLimitBytes:         new(int64(0)),
						ContainerMemoryRequestBytes: new(int64(0)),
						PodMemoryRequestBytes:       new(int64(0)),
						MemoryUsageBytes:            new(int64(0)),
						ExitCode:                    new(int32(137)),
					}.Build(),
				}.Build(),
			},
		},
		{
			name: "non_oom_terminations_evictions_and_resize_infeasible_ignored",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "worker-0", UID: types.UID("uid-5")},
				Spec:       corev1.PodSpec{NodeName: "node-e"},
				Status: corev1.PodStatus{
					Phase:  corev1.PodFailed,
					Reason: "Evicted",
					Conditions: []corev1.PodCondition{
						{
							Type:               corev1.PodResizePending,
							Status:             corev1.ConditionTrue,
							Reason:             corev1.PodReasonInfeasible,
							Message:            "Insufficient memory",
							LastTransitionTime: metav1.NewTime(recent),
						},
					},
					ContainerStatuses: []corev1.ContainerStatus{
						{
							Name:         "bad",
							RestartCount: 4,
							State: corev1.ContainerState{
								Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
							},
							LastTerminationState: corev1.ContainerState{
								Terminated: &corev1.ContainerStateTerminated{
									Reason:      "Error",
									ExitCode:    1,
									ContainerID: "containerd://crash",
									FinishedAt:  metav1.NewTime(recent),
								},
							},
						},
					},
				},
			},
			want: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := extractPodEvents(tc.pod, lastMem, now)
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("extractPodEvents() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEventDedupCache(t *testing.T) {
	t.Run("dedup_and_fifo_eviction", func(t *testing.T) {
		c := newEventDedupCache(2)
		if !c.markSeen("a") {
			t.Fatalf("markSeen(a) = false, want true")
		}
		if c.markSeen("a") {
			t.Errorf("markSeen(a) second time = true, want false")
		}
		if !c.markSeen("b") {
			t.Fatalf("markSeen(b) = false, want true")
		}
		// Adding c evicts a.
		if !c.markSeen("c") {
			t.Fatalf("markSeen(c) = false, want true")
		}
		if !c.markSeen("a") {
			t.Errorf("markSeen(a) after eviction = false, want true")
		}
	})

	t.Run("forget_and_remark_does_not_prematurely_evict", func(t *testing.T) {
		c := newEventDedupCache(2)
		c.markSeen("a")
		c.markSeen("b")
		c.forget("a")

		// Re-mark "a" (now newest behind "b"), then add "c" (should evict "b", NOT "a").
		if !c.markSeen("a") {
			t.Fatalf("markSeen(a) after forget = false, want true")
		}
		if !c.markSeen("c") {
			t.Fatalf("markSeen(c) = false, want true")
		}
		if c.markSeen("a") {
			t.Errorf("markSeen(a) = true, want false (a should still be retained)")
		}
		if !c.markSeen("b") {
			t.Errorf("markSeen(b) = false, want true (b should have been evicted)")
		}
	})
}

func TestKubeletLastMemoryUsage(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	k := newKubeletExporter("node-a")
	families := map[string]*dto.MetricFamily{
		"container_memory_working_set_bytes": {
			Metric: []*dto.Metric{
				{
					Label: []*dto.LabelPair{
						{Name: new("namespace"), Value: new("prod")},
						{Name: new("pod"), Value: new("web-0")},
						{Name: new("container"), Value: new("app")},
					},
					Gauge: &dto.Gauge{Value: new(float64(150 << 20))},
				},
				{
					Label: []*dto.LabelPair{
						{Name: new("namespace"), Value: new("prod")},
						{Name: new("pod"), Value: new("web-inf")},
						{Name: new("container"), Value: new("app")},
					},
					Gauge: &dto.Gauge{Value: new(math.Inf(1))},
				},
				{
					Label: []*dto.LabelPair{
						{Name: new("namespace"), Value: new("prod")},
						{Name: new("pod"), Value: new("web-nan")},
						{Name: new("container"), Value: new("app")},
					},
					Gauge: &dto.Gauge{Value: new(math.NaN())},
				},
				{
					Label: []*dto.LabelPair{
						{Name: new("namespace"), Value: new("prod")},
						{Name: new("pod"), Value: new("web-huge")},
						{Name: new("container"), Value: new("app")},
					},
					Gauge: &dto.Gauge{Value: new(math.MaxFloat64)},
				},
			},
		},
	}

	k.recordMemoryWorkingSet(families, now)
	if got := k.lastMemoryUsage("prod", "web-0", "app", time.Time{}, now.Add(lastMemRetention)); got != 150<<20 {
		t.Errorf("lastMemoryUsage(at retention boundary) = %d, want %d", got, 150<<20)
	}
	for _, podName := range []string{"web-inf", "web-nan", "web-huge"} {
		if got := k.lastMemoryUsage("prod", podName, "app", time.Time{}, now); got != 0 {
			t.Errorf("lastMemoryUsage(%s) = %d, want 0", podName, got)
		}
	}

	// Pre-OOM sample (at or within the 1s FinishedAt truncation window) is returned,
	// whereas a sample scraped after the container restarted (>= oomAt+1s) must be ignored.
	if got := k.lastMemoryUsage("prod", "web-0", "app", now.Add(5*time.Second), now.Add(10*time.Second)); got != 150<<20 {
		t.Errorf("lastMemoryUsage(pre-OOM sample) = %d, want %d", got, 150<<20)
	}
	if got := k.lastMemoryUsage("prod", "web-0", "app", now.Add(-500*time.Millisecond), now.Add(time.Second)); got != 150<<20 {
		t.Errorf("lastMemoryUsage(within 1s FinishedAt truncation) = %d, want %d", got, 150<<20)
	}
	if got := k.lastMemoryUsage("prod", "web-0", "app", now.Add(-time.Second), now.Add(5*time.Second)); got != 0 {
		t.Errorf("lastMemoryUsage(post-OOM restarted container sample) = %d, want 0", got)
	}
	if got := k.lastMemoryUsage("prod", "web-0", "app", now.Add(-30*time.Second), now.Add(5*time.Second)); got != 0 {
		t.Errorf("lastMemoryUsage(post-resize restarted container sample) = %d, want 0", got)
	}

	// Sample TimestampMs is honored so a cached pre-OOM cAdvisor reading is kept
	// while a post-restart reading is rejected.
	postRestartTS := now.Add(10 * time.Second).UnixMilli()
	k.recordMemoryWorkingSet(map[string]*dto.MetricFamily{
		"container_memory_working_set_bytes": {
			Metric: []*dto.Metric{
				{
					Label: []*dto.LabelPair{
						{Name: new("namespace"), Value: new("prod")},
						{Name: new("pod"), Value: new("web-0")},
						{Name: new("container"), Value: new("app")},
					},
					Gauge:       &dto.Gauge{Value: new(float64(300 << 20))},
					TimestampMs: &postRestartTS,
				},
			},
		},
	}, now.Add(12*time.Second))
	if got := k.lastMemoryUsage("prod", "web-0", "app", now.Add(2*time.Second), now.Add(15*time.Second)); got != 0 {
		t.Errorf("lastMemoryUsage(post-restart TimestampMs sample) = %d, want 0", got)
	}

	// Reading past lastMemRetention returns 0 even without another kubelet scrape.
	if got := k.lastMemoryUsage("prod", "web-0", "app", time.Time{}, now.Add(12*time.Second+lastMemRetention+time.Second)); got != 0 {
		t.Errorf("lastMemoryUsage(past retention without scrape) = %d, want 0", got)
	}

	// Recording a later scrape past lastMemRetention evicts stale entries from the map.
	k.recordMemoryWorkingSet(map[string]*dto.MetricFamily{}, now.Add(12*time.Second+lastMemRetention+time.Second))
	if got := len(k.lastMemBytes); got != 0 {
		t.Errorf("len(lastMemBytes) after prune = %d, want 0", got)
	}
}

type recordingEventClient struct {
	pb.XASServerClient
	failPolicy map[string]error
	reqs       []*pb.IngestEventsRequest
}

func (c *recordingEventClient) IngestEvents(_ context.Context, req *pb.IngestEventsRequest, _ ...grpc.CallOption) (*pb.IngestEventsResponse, error) {
	for _, b := range req.GetPolicyEvents() {
		if err := c.failPolicy[b.GetName()]; err != nil {
			return nil, err
		}
	}
	c.reqs = append(c.reqs, req)
	return pb.IngestEventsResponse_builder{Accepted: new(int32(1))}.Build(), nil
}

func TestCollectAndSweepPodEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		oomPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "prod",
				Name:      "web-0",
				UID:       types.UID("uid-1"),
				Labels:    map[string]string{"app": "web"},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-a",
				Containers: []corev1.Container{
					{
						Name: "app",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")},
						},
					},
				},
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name: "app",
						LastTerminationState: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{
								Reason:      "OOMKilled",
								ExitCode:    137,
								ContainerID: "containerd://oom1",
								FinishedAt:  metav1.NewTime(now),
							},
						},
					},
				},
			},
		}

		sel, err := labels.Parse("app=web")
		if err != nil {
			t.Fatal(err)
		}
		pols := []policySelector{
			{namespace: "prod", name: "pol-a", selector: sel},
			{namespace: "prod", name: "pol-b", selector: sel},
		}

		// pol-a fails with non-retryable NotFound while pol-b is live.
		client := &recordingEventClient{
			failPolicy: map[string]error{
				"pol-a": status.Error(codes.NotFound, "policy not found"),
			},
		}
		p := &CoreNodeMetricsProvider{
			clusterName:       "c1",
			nodeName:          "node-a",
			podLister:         testPodLister(t, oomPod),
			grpcClient:        client,
			eventDedup:        newEventDedupCache(100),
			reconcileRequests: make(chan struct{}, 1),
		}
		p.eventSender = newSender(10, time.Second, p.sendEvents)
		p.eventSender.onDropped = p.forgetEventRequest
		p.eventPolicies.Store(&pols)

		sendCtx, stopSending := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.eventSender.run(sendCtx)
		}()
		t.Cleanup(func() {
			stopSending()
			<-done
		})

		// Delete tombstone enqueues separate per-policy requests: pol-a fails
		// with NotFound (triggering onDropped -> forgetEventRequest), while
		// pol-b still succeeds immediately.
		handler := p.PodEventHandler()
		handler.OnDelete(cache.DeletedFinalStateUnknown{Key: "prod/web-0", Obj: oomPod})
		synctest.Wait()

		if len(client.reqs) != 1 || len(client.reqs[0].GetPolicyEvents()) != 1 || client.reqs[0].GetPolicyEvents()[0].GetName() != "pol-b" {
			t.Fatalf("Received requests = %+v, want 1 request for pol-b only", client.reqs)
		}

		// Once pol-a becomes available again, sweepPolicyEvents retries ONLY
		// pol-a (whose dedup key was forgotten via onDropped), while pol-b stays deduplicated.
		delete(client.failPolicy, "pol-a")
		p.sweepPolicyEvents(pols)
		synctest.Wait()

		if len(client.reqs) != 2 || client.reqs[1].GetPolicyEvents()[0].GetName() != "pol-a" {
			t.Fatalf("Received requests after sweep retry = %+v, want pol-a retried once", client.reqs)
		}

		// Subsequent Update and sweep are fully deduplicated for both policies.
		handler.OnUpdate(oomPod, oomPod)
		p.sweepPolicyEvents(pols)
		synctest.Wait()

		if len(client.reqs) != 2 {
			t.Errorf("Requests after duplicate update and sweep = %d, want 2", len(client.reqs))
		}
	})
}
