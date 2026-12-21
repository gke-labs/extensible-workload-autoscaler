package store

import (
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

func TestVShardDeterminism(t *testing.T) {
	idA := policy.ID{Cluster: "c1", Namespace: "ns1", Name: "pol1"}
	idB := policy.ID{Cluster: "c1", Namespace: "ns1", Name: "pol2"}

	first := VShard(idA, 64)
	for range 10 {
		if got := VShard(idA, 64); got != first {
			t.Fatalf("VShard(%v, 64) = %d, want %d", idA, got, first)
		}
	}
	if first >= 64 {
		t.Errorf("VShard(%v, 64) = %d, want < 64", idA, first)
	}
	if got := VShard(idB, 1); got != 0 {
		t.Errorf("VShard(%v, 1) = %d, want 0", idB, got)
	}

	seen := make(map[uint32]bool)
	for i := range 200 {
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: fmt.Sprintf("pol-%d", i)}
		seen[VShard(id, 16)] = true
	}
	if len(seen) < 12 {
		t.Errorf("VShard spread across 16 shards = %d distinct shards, want >= 12", len(seen))
	}
}

func TestWatchersOverCapacityInitialSnapshot(t *testing.T) {
	w := NewWatchers("c1", ControlMetricEvent.equal)
	const totalPolicies = watcherChanCapacity + 200
	for i := range totalPolicies {
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: fmt.Sprintf("pol-%04d", i)}
		w.Notify(id, ControlMetricEvent{ID: id.Proto(), ReadyReplicas: 1})
	}

	ch, unwatch := w.Watch()
	defer unwatch()

	for i := range totalPolicies {
		if _, ok := <-ch; !ok {
			t.Fatalf("Watch() channel closed early after %d events, want %d", i, totalPolicies)
		}
	}
}

func TestDumpJSONConcurrentRaceFree(t *testing.T) {
	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	s := NewMemoryStoreWithClock(clk)

	for i := range 8 {
		pol := pb.Policy_builder{
			Id: pb.PolicyId_builder{
				ClusterName: new("c1"),
				Namespace:   new("ns"),
				Name:        new(fmt.Sprintf("pol-%d", i)),
			}.Build(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("cpu"),
				}.Build(),
			},
		}.Build()
		if _, err := s.CreatePolicy("c1", pol); err != nil {
			t.Fatalf("CreatePolicy() error = %v", err)
		}
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("pol-%d", idx)
			for j := range 25 {
				if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
					Id: pb.PolicyId_builder{ClusterName: new("c1"), Namespace: new("ns"), Name: new(name)}.Build(),
					Workload: pb.Workload_builder{
						Pods: []*pb.PodState{
							pb.PodState_builder{Name: new(fmt.Sprintf("pod-%d", j%3)), IsReady: new(true)}.Build(),
						},
					}.Build(),
				}.Build()); err != nil {
					t.Errorf("UpdateWorkload() error = %v", err)
				}
				if err := s.AddBatch(pb.IngestMetricsRequest_builder{
					ClusterName: new("c1"),
					Timestamp:   timestamppb.New(clk.Now().Add(time.Duration(j) * time.Second)),
					PolicyMetrics: []*pb.PolicyMetricBatch{
						pb.PolicyMetricBatch_builder{
							Namespace: new("ns"),
							Name:      new(name),
							Batches: []*pb.MetricBatch{
								pb.MetricBatch_builder{
									PodName: new(fmt.Sprintf("pod-%d", j%3)),
									Samples: []*pb.MetricSample{
										pb.MetricSample_builder{Name: new("cpu"), Gauge: new(0.5)}.Build(),
									},
								}.Build(),
							},
						}.Build(),
					},
				}.Build()); err != nil {
					t.Errorf("AddBatch() error = %v", err)
				}
			}
		}(i)
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				data, err := s.DumpJSON()
				if err != nil {
					t.Errorf("DumpJSON() error = %v", err)
				}
				if len(data) == 0 {
					t.Errorf("DumpJSON() returned empty bytes")
				}
			}
		}()
	}
	wg.Wait()
}

func TestDecayAwareGC(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	t.Run("non_pod_decaying_survives_outage_and_expires_at_max_idle", func(t *testing.T) {
		pol := newDecayingTemporalPolicy("cpu", "DecayingDistribution(0.05,p90)", 24*time.Hour, label.Pod)
		wl := map[string]*pb.PodState{
			"agent-1": pb.PodState_builder{Name: new("agent-1"), Phase: new("Running")}.Build(),
		}
		ms := NewMetricStore()
		batch := pb.MetricBatch_builder{
			PodName:       new("agent-1"),
			ContainerName: new("agent"),
			Samples: []*pb.MetricSample{
				gaugeSample("cpu", 0.5, t0, map[string]string{label.Hostname: "node-a"}),
			},
		}.Build()
		if err := ms.IngestMetrics(pol, wl, []*pb.MetricBatch{batch}, t0); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}

		// After 30m (> 10m seriesRetention), non-pod decaying series must survive.
		ms.gcSeriesWithContext(t0.Add(30*time.Minute), nil, true /* workloadSynced */, time.Time{}, 48*time.Hour)
		if len(ms.Series) != 1 {
			t.Fatalf("Metric series count after 30m = %d, want 1", len(ms.Series))
		}

		// After exceeding maxHistogramIdle (48h), series must expire and report durableDeleted.
		if deleted := ms.gcSeriesWithContext(t0.Add(49*time.Hour), nil, true /* workloadSynced */, time.Time{}, 48*time.Hour); !deleted {
			t.Errorf("gcSeriesWithContext() after 49h = false, want true")
		}
		if len(ms.Series) != 0 {
			t.Errorf("Metric series count after 49h = %d, want 0", len(ms.Series))
		}
	})

	t.Run("pod_scoped_decaying_drops_dead_pod_keeps_live_pod", func(t *testing.T) {
		pol := newDecayingTemporalPolicy("cpu", "DecayingDistribution(0.05,p90)", 24*time.Hour)
		wlBoth := map[string]*pb.PodState{
			"live-pod": pb.PodState_builder{Name: new("live-pod"), Phase: new("Running")}.Build(),
			"dead-pod": pb.PodState_builder{Name: new("dead-pod"), Phase: new("Running")}.Build(),
		}
		ms := NewMetricStore()
		for _, pod := range []string{"live-pod", "dead-pod"} {
			batch := pb.MetricBatch_builder{
				PodName:       new(pod),
				ContainerName: new("app"),
				Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.5, t0, nil)},
			}.Build()
			if err := ms.IngestMetrics(pol, wlBoth, []*pb.MetricBatch{batch}, t0); err != nil {
				t.Fatalf("IngestMetrics() error = %v", err)
			}
		}

		wlLiveOnly := map[string]*pb.PodState{
			"live-pod": pb.PodState_builder{Name: new("live-pod"), Phase: new("Running")}.Build(),
		}
		// 15m later (> 10m seriesRetention): dead-pod dropped, live-pod retained.
		if deleted := ms.gcSeriesWithContext(t0.Add(15*time.Minute), wlLiveOnly, true /* workloadSynced */, time.Time{}, 7*24*time.Hour); !deleted {
			t.Errorf("gcSeriesWithContext() dropping dead-pod = false, want true")
		}
		metric := ms.Series[metricID{name: "cpu"}]
		if metric == nil {
			t.Fatalf("Metric \"cpu\" unexpectedly deleted")
		}
		if len(metric.Series) != 1 {
			t.Fatalf("Remaining series = %d, want 1 (live-pod)", len(metric.Series))
		}
		for _, ser := range metric.Series {
			if ser.Labels[label.Pod] != "live-pod" {
				t.Errorf("Remaining pod = %q, want live-pod", ser.Labels[label.Pod])
			}
		}

		// Upper bound: even if live-pod stops emitting past maxHistogramIdle, GC drops it.
		ms.gcSeriesWithContext(t0.Add(8*24*time.Hour), wlLiveOnly, true /* workloadSynced */, time.Time{}, 7*24*time.Hour)
		if len(ms.Series) != 0 {
			t.Errorf("Metric series count after maxHistogramIdle = %d, want 0", len(ms.Series))
		}
	})

	t.Run("pod_scoped_hydration_grace_window", func(t *testing.T) {
		pol := newDecayingTemporalPolicy("cpu", "DecayingDistribution(0.05,p90)", 24*time.Hour)
		wl := map[string]*pb.PodState{
			"p1": pb.PodState_builder{Name: new("p1"), Phase: new("Running")}.Build(),
		}
		ms := NewMetricStore()
		batch := pb.MetricBatch_builder{
			PodName:       new("p1"),
			ContainerName: new("app"),
			Samples:       []*pb.MetricSample{gaugeSample("cpu", 0.5, t0, nil)},
		}.Build()
		if err := ms.IngestMetrics(pol, wl, []*pb.MetricBatch{batch}, t0); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}

		hydratedAt := t0.Add(20 * time.Minute)
		// Within hydration grace window (5m after hydrate, workload not yet synced): kept.
		ms.gcSeriesWithContext(hydratedAt.Add(5*time.Minute), nil, false /* workloadSynced */, hydratedAt, 7*24*time.Hour)
		if len(ms.Series) != 1 {
			t.Fatalf("Series count within hydration grace = %d, want 1", len(ms.Series))
		}
		// Past hydration grace window (15m after hydrate, workload still unsynced): dropped.
		ms.gcSeriesWithContext(hydratedAt.Add(15*time.Minute), nil, false /* workloadSynced */, hydratedAt, 7*24*time.Hour)
		if len(ms.Series) != 0 {
			t.Errorf("Series count past hydration grace = %d, want 0", len(ms.Series))
		}
	})

	t.Run("unlabelled_decaying_series_survives_hydration_and_expires_on_decay", func(t *testing.T) {
		def := pb.MetricDefinition_builder{
			Name:        new("mem"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(10,p90)"),
					Window: durationpb.New(10 * time.Second),
				}.Build(),
			}.Build(),
		}.Build()
		pol := pb.Policy_builder{Metrics: []*pb.MetricDefinition{def}}.Build()
		wl := map[string]*pb.PodState{
			"p1": pb.PodState_builder{Name: new("p1"), Phase: new("Running")}.Build(),
		}
		ms := NewMetricStore()
		batch := pb.MetricBatch_builder{
			Samples: []*pb.MetricSample{gaugeSample("mem", 100, t0, nil)},
		}.Build()
		if err := ms.IngestMetrics(pol, wl, []*pb.MetricBatch{batch}, t0); err != nil {
			t.Fatalf("IngestMetrics() error = %v", err)
		}

		snaps := ms.SnapshotDurable(t0, wl, true /* workloadSynced */, time.Time{}, 7*24*time.Hour)
		if len(snaps) != 1 || len(snaps[0].Series) != 1 {
			t.Fatalf("SnapshotDurable() = %+v, want 1 metric with 1 series", snaps)
		}

		// With short 10s halfLife, after 4m (< 10m seriesRetention) the histogram
		// has decayed below decayMinFactor and must expire immediately.
		if deleted := ms.gcSeriesWithContext(t0.Add(4*time.Minute), wl, true /* workloadSynced */, time.Time{}, 7*24*time.Hour); !deleted {
			t.Errorf("gcSeriesWithContext(decayed) = false, want true")
		}
		if len(ms.Series) != 0 {
			t.Errorf("Series count after decay = %d, want 0", len(ms.Series))
		}

		// Restore into fresh MetricStore before decay.
		ms2 := NewMetricStore()
		restored, err := ms2.RestoreMetric(snaps[0], def, t0.Add(30*time.Second), 7*24*time.Hour)
		if err != nil || restored != 1 {
			t.Fatalf("RestoreMetric() = (%d, %v), want (1, nil)", restored, err)
		}
		ms2.gcSeriesWithContext(t0.Add(30*time.Second), nil, false /* workloadSynced */, t0.Add(30*time.Second), 7*24*time.Hour)
		cm := ms2.calculateMetrics(pol.GetMetrics(), nil, t0.Add(30*time.Second))
		got, ok := cm.GetValues()["mem"]
		if !ok || math.Abs(got-110) > 1e-6 {
			t.Errorf("Global restored p90 = (%v, %v), want (110, true)", got, ok)
		}
	})
}

func TestIncrementalHydrationRecommenderOwnedMetrics(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}

	id := policy.ID{Cluster: "c1", Namespace: "default", Name: "vpa-app"}
	vpaMetricDef := pb.MetricDefinition_builder{
		Name:        new("cpu-target"),
		Owner:       new("vpa"),
		Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
		Aggregation: pb.Aggregation_builder{
			Temporal: pb.TemporalAggregation_builder{
				Op:     new("DecayingDistribution(0.05,p90)"),
				Window: durationpb.New(24 * time.Hour),
			}.Build(),
		}.Build(),
	}.Build()

	polWithOwned := pb.Policy_builder{
		Id: id.Proto(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
		},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{vpaMetricDef}}.Build(),
		},
	}.Build()

	s1 := NewMemoryStoreWithClock(clk)
	if _, err := s1.CreatePolicy("c1", polWithOwned); err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}
	if err := s1.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id: id.Proto(),
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("app-1"), Phase: new("Running")}.Build()},
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("UpdateWorkload() error = %v", err)
	}
	if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"),
		Timestamp:   timestamppb.New(t0),
		PolicyMetrics: []*pb.PolicyMetricBatch{
			pb.PolicyMetricBatch_builder{
				Namespace: new("default"),
				Name:      new("vpa-app"),
				Batches: []*pb.MetricBatch{
					pb.MetricBatch_builder{
						PodName:       new("app-1"),
						ContainerName: new("web"),
						Samples: []*pb.MetricSample{
							pb.MetricSample_builder{
								Name:      new("cpu-target"),
								Owner:     new("vpa"),
								Gauge:     new(0.75),
								Timestamp: timestamppb.New(t0),
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
		},
	}.Build()); err != nil {
		t.Fatalf("AddBatch() error = %v", err)
	}

	vshardID := VShard(id, s1.NumShards())
	snap1 := s1.SnapshotShard(vshardID)

	// Simulate restart #1: xas-controller pushes policy WITHOUT RecommenderMetrics.
	clk.Advance(2 * time.Minute)
	s2 := NewMemoryStoreWithClock(clk)
	stats := s2.RestoreShard(vshardID, snap1.Policies)
	if stats.Policies != 1 || stats.Histograms != 1 {
		t.Fatalf("RestoreShard() = %+v, want {Policies:1 Histograms:1}", stats)
	}

	polControllerOnly := pb.Policy_builder{
		Id: id.Proto(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
		},
	}.Build()
	if _, err := s2.UpdatePolicy("c1", true /* allowMissing */, polControllerOnly); err != nil {
		t.Fatalf("UpdatePolicy(controller-only) error = %v", err)
	}

	// Simulate a double-restart BEFORE core-recommenders reconnects: snapshot
	// must still preserve the staged VPA owned histogram.
	clk.Advance(time.Minute)
	snap2 := s2.SnapshotShard(vshardID)

	s3 := NewMemoryStoreWithClock(clk)
	s3.RestoreShard(vshardID, snap2.Policies)
	if _, err := s3.UpdatePolicy("c1", true /* allowMissing */, polControllerOnly); err != nil {
		t.Fatalf("UpdatePolicy(restart #2 controller-only) error = %v", err)
	}

	// Now core-recommenders registers RecommenderMetrics["vpa"].
	if _, err := s3.UpdatePolicy("c1", false /* allowMissing */, polWithOwned); err != nil {
		t.Fatalf("UpdatePolicy(recommender-owned) error = %v", err)
	}
	if err := s3.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id: id.Proto(),
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("app-1"), Phase: new("Running")}.Build()},
		}.Build(),
	}.Build()); err != nil {
		t.Fatalf("UpdateWorkload() error = %v", err)
	}

	// Trigger calculation via empty batch ingestion and verify VPA p90 survived.
	if err := s3.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"),
		Timestamp:   timestamppb.New(clk.Now()),
		PolicyMetrics: []*pb.PolicyMetricBatch{
			pb.PolicyMetricBatch_builder{Namespace: new("default"), Name: new("vpa-app")}.Build(),
		},
	}.Build()); err != nil {
		t.Fatalf("AddBatch() error = %v", err)
	}
	cmResp, ok := s3.GetControlMetrics(id.Proto())
	if !ok {
		t.Fatalf("GetControlMetrics() = false, want true")
	}
	vpaCM := cmResp.GetRecommenderControlMetrics()["vpa"]
	gotVal := vpaCM.GetPodContainerMetrics()["app-1"].GetContainerMetrics()["web"].GetValues()["cpu-target"]
	if math.Abs(gotVal-0.80) > 1e-6 {
		t.Errorf("Restored VPA cpu-target p90 = %v, want 0.80", gotVal)
	}

	// DeletePolicy must clear both state and any hydrated entries so recreating
	// the policy does not resurrect deleted data.
	if err := s3.DeletePolicy(id.Proto()); err != nil {
		t.Fatalf("DeletePolicy() error = %v", err)
	}
	snapAfterDel := s3.SnapshotShard(vshardID)
	if len(snapAfterDel.Policies) != 0 {
		t.Errorf("SnapshotShard() after DeletePolicy = %d policies, want 0", len(snapAfterDel.Policies))
	}
}

func TestDirtyTrackingAndHydratedEdgeCases(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	t.Run("non_durable_hpa_policy_never_dirties_shard", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "hpa-only"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name: new("cpu"),
				}.Build(),
			},
		}.Build()
		if _, err := s.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("hpa-only"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("cpu"), Gauge: new(0.5)}.Build()},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := s.DeletePolicy(id.Proto()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		if s.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint(hpa-only vshard) = true, want false")
		}
	})

	t.Run("orphan_stamping_bumps_dirty_version_and_survives_failed_checkpoint", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "orphan"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("mem"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(10,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("orphan"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build()},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap1 := s1.SnapshotShard(vshardID)

		// Restore into fresh store; SnapshotShard stamps orphanedSince and bumps
		// dirtyVersion. If MarkCheckpointed is NOT called (simulating a failed
		// Put), ShouldCheckpoint must remain true for retry.
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap1.Policies)
		if !s2.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() before stamping = false, want true")
		}
		snap2 := s2.SnapshotShard(vshardID)
		if snap2.DirtyVersion == 0 {
			t.Errorf("SnapshotShard() DirtyVersion after orphan stamp = 0, want > 0")
		}
		if !s2.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after failed upload = false, want true")
		}
		s2.MarkCheckpointed(vshardID, snap2.DirtyVersion)
		if s2.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after MarkCheckpointed = true, want false")
		}

		// Advancing past orphan_retention must trigger ShouldCheckpoint and prune the orphan.
		clk.CurrentTime = t0.Add(DefaultOrphanRetention + time.Minute)
		if !s2.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() after orphan_retention expiry = false, want true")
		}
		snap3 := s2.SnapshotShard(vshardID)
		if len(snap3.Policies) != 0 {
			t.Errorf("SnapshotShard() after orphan_retention expiry = %d policies, want 0", len(snap3.Policies))
		}
	})

	t.Run("orphan_retention_prunes_staged_recommender_metric_on_live_policy", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "live-vpa"}
		vpaDef := pb.MetricDefinition_builder{
			Name:        new("cpu-target"),
			Owner:       new("vpa"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(0.1,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		polFull := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{vpaDef}}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", polFull); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("live-vpa"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("cpu-target"), Owner: new("vpa"), Gauge: new(0.75), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap1 := s1.SnapshotShard(vshardID)

		// Restore and create controller-only policy (vpa recommender never registers its metric).
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap1.Policies)
		polControllerOnly := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
			},
		}.Build()
		if _, err := s2.CreatePolicy("c1", polControllerOnly); err != nil {
			t.Fatal(err)
		}
		// First snapshot stamps OrphanedSince on the staged recommender metric.
		snapStamped := s2.SnapshotShard(vshardID)
		if len(snapStamped.Policies) != 1 || len(snapStamped.Policies[0].Metrics) != 1 {
			t.Fatalf("SnapshotShard() stamped = %+v, want 1 policy with 1 metric", snapStamped.Policies)
		}
		s2.MarkCheckpointed(vshardID, snapStamped.DirtyVersion)

		// Advance past orphan_retention: staged recommender metric must be pruned.
		clk.CurrentTime = t0.Add(DefaultOrphanRetention + time.Minute)
		if !s2.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() after staged metric orphan expiry = false, want true")
		}
		snapPruned := s2.SnapshotShard(vshardID)
		if len(snapPruned.Policies) != 0 {
			t.Errorf("SnapshotShard() after staged metric expiry = %d policies, want 0", len(snapPruned.Policies))
		}
	})

	t.Run("restore_shard_rejects_wrong_vshard_and_dirties_on_expiry", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol"}
		vshardID := VShard(id, 4)
		wrongShard := (vshardID + 1) % 4

		// Case 1: wrong vshard rejected and dirties shard.
		sWrong := NewMemoryStoreWithClock(clk, WithNumShards(4))
		if stats := sWrong.RestoreShard(wrongShard, []DurablePolicySnapshot{{ID: id}}); stats.Policies != 0 {
			t.Errorf("RestoreShard(wrong vshard) policies = %d, want 0", stats.Policies)
		}
		if !sWrong.ShouldCheckpoint(wrongShard) {
			t.Errorf("ShouldCheckpoint(wrong vshard after drop) = false, want true")
		}

		// Case 2: expired OrphanedSince dropped and dirties shard.
		sOrphan := NewMemoryStoreWithClock(clk, WithNumShards(4))
		liveHist, err := model.NewDecayingHistogram(t0, 24*time.Hour, 10)
		if err != nil {
			t.Fatal(err)
		}
		liveHist.Add(50, t0)
		expiredOrphan := DurablePolicySnapshot{
			ID:            id,
			OrphanedSince: t0.Add(-DefaultOrphanRetention - time.Minute),
			Metrics: []DurableMetricSnapshot{{
				Name:   "mem",
				Series: []DurableSeriesSnapshot{{LastIngested: t0, Histogram: liveHist}},
			}},
		}
		if stats := sOrphan.RestoreShard(vshardID, []DurablePolicySnapshot{expiredOrphan}); stats.Policies != 0 {
			t.Errorf("RestoreShard(expired orphan) policies = %d, want 0", stats.Policies)
		}
		if !sOrphan.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint(expired orphan) = false, want true")
		}

		// Case 3: expired histogram dropped and dirties shard.
		sDecayed := NewMemoryStoreWithClock(clk, WithNumShards(4))
		oldTime := t0.Add(-DefaultHistogramIdleRetention - time.Hour)
		oldHist, err := model.NewDecayingHistogram(oldTime, 24*time.Hour, 10)
		if err != nil {
			t.Fatal(err)
		}
		oldHist.Add(50, oldTime)
		expiredMetric := DurablePolicySnapshot{
			ID: id,
			Metrics: []DurableMetricSnapshot{{
				Name:   "mem",
				Series: []DurableSeriesSnapshot{{LastIngested: oldTime, Histogram: oldHist}},
			}},
		}
		if stats := sDecayed.RestoreShard(vshardID, []DurablePolicySnapshot{expiredMetric}); stats.Policies != 0 {
			t.Errorf("RestoreShard(expired histogram) policies = %d, want 0", stats.Policies)
		}
		if !sDecayed.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint(expired histogram) = false, want true")
		}
	})

	t.Run("definition_mismatch_discards_staged_metric", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol"}
		defV1 := pb.MetricDefinition_builder{
			Name:        new("mem"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(10,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		polV1 := pb.Policy_builder{Id: id.Proto(), Metrics: []*pb.MetricDefinition{defV1}}.Build()
		if _, err := s1.CreatePolicy("c1", polV1); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("pol"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build()},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap := s1.SnapshotShard(vshardID)

		// Restore and create policy with a changed BucketSize: must discard stale histogram.
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap.Policies)
		defV2 := pb.MetricDefinition_builder{
			Name:        new("mem"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(20,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		if _, err := s2.CreatePolicy("c1", pb.Policy_builder{Id: id.Proto(), Metrics: []*pb.MetricDefinition{defV2}}.Build()); err != nil {
			t.Fatal(err)
		}
		if !s2.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after definition mismatch = false, want true")
		}
		if got := len(s2.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after definition mismatch = %d policies, want 0", got)
		}
	})

	t.Run("recommender_removal_and_dropped_metric_discard_staged_state", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "vpa"}
		vpaDefA := pb.MetricDefinition_builder{
			Name:        new("cpu"),
			Owner:       new("vpa"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(0.1,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		vpaDefB := pb.MetricDefinition_builder{
			Name:        new("mem"),
			Owner:       new("vpa"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(10,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		polFull := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{vpaDefA, vpaDefB}}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", polFull); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("vpa"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("cpu"), Owner: new("vpa"), Gauge: new(0.5), Timestamp: timestamppb.New(t0)}.Build(),
								pb.MetricSample_builder{Name: new("mem"), Owner: new("vpa"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap := s1.SnapshotShard(vshardID)

		// Case 1: recommender removed from Policy.Scaling -> all staged metrics discarded.
		sRemoved := NewMemoryStoreWithClock(clk, WithNumShards(4))
		sRemoved.RestoreShard(vshardID, snap.Policies)
		if _, err := sRemoved.CreatePolicy("c1", pb.Policy_builder{Id: id.Proto()}.Build()); err != nil {
			t.Fatal(err)
		}
		if got := len(sRemoved.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after recommender removal = %d policies, want 0", got)
		}

		// Case 2: recommender registers RecommenderMetrics["vpa"] with only "cpu" -> "mem" discarded.
		sDropped := NewMemoryStoreWithClock(clk, WithNumShards(4))
		sDropped.RestoreShard(vshardID, snap.Policies)
		polOnlyCPU := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{vpaDefA}}.Build(),
			},
		}.Build()
		if _, err := sDropped.CreatePolicy("c1", polOnlyCPU); err != nil {
			t.Fatal(err)
		}
		gotSnap := sDropped.SnapshotShard(vshardID)
		if len(gotSnap.Policies) != 1 || len(gotSnap.Policies[0].Metrics) != 1 || gotSnap.Policies[0].Metrics[0].Name != "cpu" {
			t.Errorf("SnapshotShard() after recommender dropped mem = %+v, want only cpu", gotSnap.Policies)
		}
	})

	t.Run("last_raw_window_preserved_for_cpu_startup_filter", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "cpu-startup"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("cpu"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(0.1,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s1.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id: id.Proto(),
			Workload: pb.Workload_builder{
				Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-1"), Phase: new("Running")}.Build()},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		// Ingest two gauge samples 60s apart so LastRawTimestamp and LastRawWindow are populated.
		for _, sample := range []struct {
			at  time.Time
			val float64
		}{
			{t0, 0.5},
			{t0.Add(time.Minute), 0.8},
		} {
			clk.CurrentTime = sample.at
			if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
				ClusterName: new("c1"),
				Timestamp:   timestamppb.New(sample.at),
				PolicyMetrics: []*pb.PolicyMetricBatch{
					pb.PolicyMetricBatch_builder{
						Namespace: new("ns"),
						Name:      new("cpu-startup"),
						Batches: []*pb.MetricBatch{
							pb.MetricBatch_builder{
								PodName:       new("pod-1"),
								ContainerName: new("app"),
								Samples: []*pb.MetricSample{
									pb.MetricSample_builder{Name: new("cpu"), ResourceName: new("cpu"), Gauge: new(sample.val), Timestamp: timestamppb.New(sample.at)}.Build(),
								},
							}.Build(),
						},
					}.Build(),
				},
			}.Build()); err != nil {
				t.Fatal(err)
			}
		}
		vshardID := VShard(id, 4)
		snap := s1.SnapshotShard(vshardID)
		if len(snap.Policies) != 1 || len(snap.Policies[0].Metrics) != 1 || len(snap.Policies[0].Metrics[0].Series) != 1 {
			t.Fatalf("Unexpected snapshot shape: %+v", snap.Policies)
		}
		serSnap := snap.Policies[0].Metrics[0].Series[0]
		if !serSnap.LastRawTimestamp.Equal(t0.Add(time.Minute)) {
			t.Fatalf("Snapshot LastRawTimestamp = %v, want %v", serSnap.LastRawTimestamp, t0.Add(time.Minute))
		}
		if serSnap.LastRawWindow != time.Minute {
			t.Fatalf("Snapshot LastRawWindow = %v, want 1m", serSnap.LastRawWindow)
		}

		// Restore into fresh store and verify LastRawTimestamp and LastRawWindow survive round-trip.
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap.Policies)
		if _, err := s2.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		snap2 := s2.SnapshotShard(vshardID)
		gotSer := snap2.Policies[0].Metrics[0].Series[0]
		if !gotSer.LastRawTimestamp.Equal(t0.Add(time.Minute)) {
			t.Errorf("Restored LastRawTimestamp = %v, want %v", gotSer.LastRawTimestamp, t0.Add(time.Minute))
		}
		if gotSer.LastRawWindow != time.Minute {
			t.Errorf("Restored LastRawWindow = %v, want 1m", gotSer.LastRawWindow)
		}
	})

	t.Run("partial_batch_error_after_durable_sample_marks_shard_dirty", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "partial"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("mem"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(10,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		// Valid durable sample followed by an undefined metric in the same batch.
		err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("partial"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build(),
								pb.MetricSample_builder{Name: new("undefined_metric"), Gauge: new(1.0), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build())
		if err == nil {
			t.Fatalf("AddBatch(partial error) error = nil, want error")
		}
		vshardID := VShard(id, 4)
		if !s.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after partial durable ingestion error = false, want true")
		}
	})

	t.Run("expired_hydrated_histogram_dirties_shard_on_attach", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "short-hl"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("mem"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(10,p90)"),
							Window: durationpb.New(time.Minute),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("short-hl"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap := s1.SnapshotShard(vshardID)

		// Restore while fresh (no orphan stamp yet), then advance past 1m half-life
		// decay (>20m) before CreatePolicy attaches it.
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap.Policies)
		clk.CurrentTime = t0.Add(30 * time.Minute)
		if _, err := s2.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if !s2.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after attaching expired histogram = false, want true")
		}
		if got := len(s2.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after attaching expired histogram = %d policies, want 0", got)
		}
	})

	t.Run("delete_policy_removes_unattached_hydrated_state_and_prevents_resurrection", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "hydrated-only"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("mem"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(10,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("hydrated-only"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap := s1.SnapshotShard(vshardID)

		// Restore into fresh store (policy exists only in sh.hydrated, not sh.state).
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap.Policies)
		if err := s2.DeletePolicy(id.Proto()); err != nil {
			t.Fatalf("DeletePolicy(hydrated-only) error = %v", err)
		}
		if !s2.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after deleting hydrated-only policy = false, want true")
		}
		// Recreating the policy must not resurrect deleted durable history.
		if _, err := s2.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if got := len(s2.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after recreate = %d policies, want 0", got)
		}
	})

	t.Run("decaying_distribution_time_window_round_trip", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "modern-dd"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("node_cpu"),
					Label:       pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build(),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(0.1,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s1.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id: id.Proto(),
			Workload: pb.Workload_builder{
				Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-1"), Phase: new("Running")}.Build()},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("modern-dd"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName:       new("pod-1"),
							ContainerName: new("app"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{
									Name:      new("node_cpu"),
									Gauge:     new(0.75),
									Labels:    map[string]string{label.Hostname: "node-a"},
									Timestamp: timestamppb.New(t0),
								}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}

		vshardID := VShard(id, 4)
		snap := s1.SnapshotShard(vshardID)

		clk.CurrentTime = t0.Add(20 * time.Minute)
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		if stats := s2.RestoreShard(vshardID, snap.Policies); stats.Policies != 1 || stats.Histograms != 1 {
			t.Fatalf("RestoreShard() stats = %+v, want {Policies:1 Histograms:1}", stats)
		}
		if _, err := s2.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s2.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(clk.Now()),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{Namespace: new("ns"), Name: new("modern-dd")}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		cm, ok := s2.GetControlMetrics(id.Proto())
		if !ok {
			t.Fatal("GetControlMetrics() = false, want true")
		}
		found := false
		for _, lm := range cm.GetControlMetrics().GetLabelledMetrics() {
			if lm.GetName() == "node_cpu" {
				found = true
				if math.Abs(lm.GetValue()-0.8) > 1e-6 {
					t.Errorf("Restored DecayingDistributionTimeWindow node_cpu = %v, want 0.8", lm.GetValue())
				}
			}
		}
		if !found {
			t.Errorf("Restored labelled metrics missing node_cpu: %v", cm.GetControlMetrics().GetLabelledMetrics())
		}
	})

	t.Run("attaching_orphan_stamped_policy_and_staged_metric_clears_stamp_and_dirties_shard", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "reattach"}
		vpaDef := pb.MetricDefinition_builder{
			Name:        new("cpu-target"),
			Owner:       new("vpa"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(0.1,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		polFull := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("mem"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(10,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{vpaDef}}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", polFull); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("reattach"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build(),
								pb.MetricSample_builder{Name: new("cpu-target"), Owner: new("vpa"), Gauge: new(0.65), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap1 := s1.SnapshotShard(vshardID)

		// Restore and checkpoint once so both the policy and staged VPA metric
		// receive OrphanedSince stamps, then mark clean.
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap1.Policies)
		snapStamped := s2.SnapshotShard(vshardID)
		if snapStamped.Policies[0].OrphanedSince.IsZero() {
			t.Fatalf("Expected policy OrphanedSince to be stamped")
		}
		s2.MarkCheckpointed(vshardID, snapStamped.DirtyVersion)
		if s2.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() after MarkCheckpointed = true, want false")
		}

		// Step 1: Controller creates policy without RecommenderMetrics. Policy
		// OrphanedSince clears -> shard must become dirty; staged VPA metric
		// keeps its OrphanedSince stamp on the next snapshot.
		polControllerOnly := pb.Policy_builder{
			Id:      id.Proto(),
			Metrics: polFull.GetMetrics(),
			Scaling: polFull.GetScaling(),
		}.Build()
		if _, err := s2.CreatePolicy("c1", polControllerOnly); err != nil {
			t.Fatal(err)
		}
		if !s2.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() after clearing policy OrphanedSince = false, want true")
		}
		snapAfterController := s2.SnapshotShard(vshardID)
		if !snapAfterController.Policies[0].OrphanedSince.IsZero() {
			t.Errorf("Policy OrphanedSince after CreatePolicy = %v, want zero", snapAfterController.Policies[0].OrphanedSince)
		}
		s2.MarkCheckpointed(vshardID, snapAfterController.DirtyVersion)
		if s2.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() after second MarkCheckpointed = true, want false")
		}

		// Step 2: Recommender registers its metrics. Staged VPA metric's
		// OrphanedSince clears -> shard must become dirty again and emit zero
		// OrphanedSince on all metrics.
		if _, err := s2.UpdatePolicy("c1", false /* allowMissing */, polFull); err != nil {
			t.Fatal(err)
		}
		if !s2.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() after clearing staged metric OrphanedSince = false, want true")
		}
		snapFinal := s2.SnapshotShard(vshardID)
		for _, m := range snapFinal.Policies[0].Metrics {
			if !m.OrphanedSince.IsZero() {
				t.Errorf("Metric %q OrphanedSince after attach = %v, want zero", m.Name, m.OrphanedSince)
			}
		}
	})

	t.Run("update_policy_removing_live_durable_metric_dirties_shard", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "live-redef"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("mem"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(10,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("live-redef"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap := s.SnapshotShard(vshardID)
		s.MarkCheckpointed(vshardID, snap.DirtyVersion)
		if s.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() after MarkCheckpointed = true, want false")
		}

		// Remove the durable metric from the live policy -> CleanupOrphaned
		// removes it and must dirty the shard.
		if _, err := s.UpdatePolicy("c1", false /* allowMissing */, pb.Policy_builder{Id: id.Proto()}.Build()); err != nil {
			t.Fatal(err)
		}
		if !s.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after UpdatePolicy dropped live durable metric = false, want true")
		}
		if got := len(s.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after metric removal = %d policies, want 0", got)
		}
	})

	t.Run("update_workload_pruning_dead_pod_durable_histogram_dirties_shard", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pod-gc"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("cpu"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(0.1,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id: id.Proto(),
			Workload: pb.Workload_builder{
				Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-dead"), Phase: new("Running")}.Build()},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("pod-gc"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName:       new("pod-dead"),
							ContainerName: new("app"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("cpu"), Gauge: new(0.5), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap := s.SnapshotShard(vshardID)
		s.MarkCheckpointed(vshardID, snap.DirtyVersion)
		if s.ShouldCheckpoint(vshardID) {
			t.Fatalf("ShouldCheckpoint() after MarkCheckpointed = true, want false")
		}

		// Advance past seriesRetention and remove pod-dead via UpdateWorkload.
		clk.CurrentTime = t0.Add(seriesRetention + time.Minute)
		if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id:       id.Proto(),
			Workload: pb.Workload_builder{}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		if !s.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after UpdateWorkload pruned dead pod = false, want true")
		}
		if got := len(s.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after dead pod prune = %d policies, want 0", got)
		}
	})

	t.Run("zero_timestamps_dropped_and_never_poison_checkpoint", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "zero-ts"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("mem"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(10,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		// Sample with explicit zero timestamp must be dropped.
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("zero-ts"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0), Timestamp: timestamppb.New(time.Time{})}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		// Sample without timestamp when request timestamp is zero must also be dropped.
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(time.Time{}),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("zero-ts"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("mem"), Gauge: new(50.0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		if s.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after zero-timestamp samples = true, want false")
		}
		if got := len(s.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after zero-timestamp samples = %d policies, want 0", got)
		}
	})

	t.Run("invalid_config_and_unmatched_samples_do_not_dirty_shard", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "no-data"}
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{
					Name:        new("bad_hist"),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(10,p90)"),
							Window: durationpb.New(0),
						}.Build(),
					}.Build(),
				}.Build(),
				pb.MetricDefinition_builder{
					Name:        new("filtered_hist"),
					Label:       pb.LabelFiltering_builder{Filter: map[string]string{"env": "prod"}}.Build(),
					Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
					Aggregation: pb.Aggregation_builder{
						Temporal: pb.TemporalAggregation_builder{
							Op:     new("DecayingDistribution(1,p90)"),
							Window: durationpb.New(24 * time.Hour),
						}.Build(),
					}.Build(),
				}.Build(),
			},
		}.Build()
		if _, err := s.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		// Sample filtered out by label filter must not dirty the shard.
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("no-data"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("filtered_hist"), Gauge: new(100.0), Labels: map[string]string{"env": "dev"}, Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		// Invalid histogram config (zero half-life) returns an error and must not dirty the shard.
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("no-data"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("bad_hist"), Gauge: new(50.0), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err == nil {
			t.Fatalf("AddBatch(bad_hist) error = nil, want error")
		}
		vshardID := VShard(id, 4)
		if s.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() with no durable histogram data = true, want false")
		}
	})

	t.Run("late_recommender_attach_after_workload_sync_prunes_dead_pod_and_dirties_shard", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "late-vpa"}
		vpaDef := pb.MetricDefinition_builder{
			Name:        new("cpu-target"),
			Owner:       new("vpa"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(0.1,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		polFull := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{vpaDef}}.Build(),
			},
		}.Build()
		if _, err := s1.CreatePolicy("c1", polFull); err != nil {
			t.Fatal(err)
		}
		if err := s1.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id: id.Proto(),
			Workload: pb.Workload_builder{
				Pods: []*pb.PodState{pb.PodState_builder{Name: new("dead-pod"), Phase: new("Running")}.Build()},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("ns"),
					Name:      new("late-vpa"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName:       new("dead-pod"),
							ContainerName: new("app"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("cpu-target"), Owner: new("vpa"), Gauge: new(0.65), Timestamp: timestamppb.New(t0)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
		vshardID := VShard(id, 4)
		snap := s1.SnapshotShard(vshardID)

		// Restart > seriesRetention later: controller creates policy and syncs
		// empty workload first; then recommender registers RecommenderMetrics.
		clk.CurrentTime = t0.Add(seriesRetention + time.Minute)
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap.Policies)
		polControllerOnly := pb.Policy_builder{
			Id:      id.Proto(),
			Scaling: polFull.GetScaling(),
		}.Build()
		if _, err := s2.CreatePolicy("c1", polControllerOnly); err != nil {
			t.Fatal(err)
		}
		if err := s2.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id:       id.Proto(),
			Workload: pb.Workload_builder{}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		// Now recommender attaches its pod-scoped metric: dead-pod must be pruned
		// immediately against the already-synced workload and dirty the shard.
		if _, err := s2.UpdatePolicy("c1", false /* allowMissing */, polFull); err != nil {
			t.Fatal(err)
		}
		if !s2.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after late attach pruned dead pod = false, want true")
		}
		if got := len(s2.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after late attach pruned dead pod = %d policies, want 0", got)
		}
	})

	t.Run("incompatible_histogram_params_in_hydrated_snapshot_discarded_and_dirties_shard", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "bad-params"}
		def := pb.MetricDefinition_builder{
			Name:        new("mem"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(10,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		pol := pb.Policy_builder{Id: id.Proto(), Metrics: []*pb.MetricDefinition{def}}.Build()

		// Build a hydrated snapshot whose Definition matches pol, but whose
		// Histogram has a mismatched BucketSize (20 vs 10).
		wrongHist, err := model.NewDecayingHistogram(t0, 24*time.Hour, 20)
		if err != nil {
			t.Fatal(err)
		}
		wrongHist.Add(50.0, t0)
		vshardID := VShard(id, 4)

		s := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s.RestoreShard(vshardID, []DurablePolicySnapshot{{
			ID: id,
			Metrics: []DurableMetricSnapshot{{
				Name:       "mem",
				Definition: def,
				Series: []DurableSeriesSnapshot{{
					LastIngested: t0,
					Histogram:    wrongHist,
				}},
			}},
		}})
		if _, err := s.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if !s.ShouldCheckpoint(vshardID) {
			t.Errorf("ShouldCheckpoint() after discarding incompatible histogram = false, want true")
		}
		if got := len(s.SnapshotShard(vshardID).Policies); got != 0 {
			t.Errorf("SnapshotShard() after discarding incompatible histogram = %d policies, want 0", got)
		}
	})
}

func TestHydratedHistogramsImmediatelyPopulateControlMetrics(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 3, 0, 0, 0, time.UTC)

	t.Run("daemonset_owned_histograms_populated_immediately_on_recommender_registration", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "default", Name: "ds-agent"}
		vshardID := VShard(id, 4)

		memOwned := pb.MetricDefinition_builder{
			Name:        new("memory"),
			Owner:       new("agent_sizer"),
			Provider:    new("kubelet"),
			Params:      map[string]string{"type": "memory", "nodeLabel": label.Hostname},
			Label:       pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build(),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(10Mi,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()

		polController := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("agent_sizer"), Type: new("DaemonSet")}.Build(),
			},
		}.Build()
		polWithOwned := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("agent_sizer"), Type: new("DaemonSet")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"agent_sizer": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{memOwned}}.Build(),
			},
		}.Build()

		if _, err := s1.UpdatePolicy("c1", true /* allowMissing */, polWithOwned); err != nil {
			t.Fatalf("UpdatePolicy() error = %v", err)
		}
		if err := s1.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id: id.Proto(),
			Workload: pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("agent-1"), Phase: new("Running")}.Build(),
					pb.PodState_builder{Name: new("agent-2"), Phase: new("Running")}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatalf("UpdateWorkload() error = %v", err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("default"),
					Name:      new("ds-agent"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName:       new("agent-1"),
							ContainerName: new("agent"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{
									Name:         new("memory"),
									Owner:        new("agent_sizer"),
									Gauge:        new(float64(64 * 1024 * 1024)),
									ResourceName: new("memory"),
									Labels:       map[string]string{label.Hostname: "worker-1"},
								}.Build(),
							},
						}.Build(),
						pb.MetricBatch_builder{
							PodName:       new("agent-2"),
							ContainerName: new("agent"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{
									Name:         new("memory"),
									Owner:        new("agent_sizer"),
									Gauge:        new(float64(64 * 1024 * 1024)),
									ResourceName: new("memory"),
									Labels:       map[string]string{label.Hostname: "worker-2"},
								}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatalf("AddBatch() error = %v", err)
		}

		snap := s1.SnapshotShard(vshardID)

		// Restart server and hydrate shard.
		clk.Advance(time.Minute)
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap.Policies)

		// Subscribe to ControlMetrics before recommender registration.
		cmCh, cancelWatch := s2.WatchControlMetrics("c1")
		defer cancelWatch()

		// Controller pushes policy without RecommenderMetrics first.
		if _, err := s2.UpdatePolicy("c1", true /* allowMissing */, polController); err != nil {
			t.Fatalf("UpdatePolicy(controller) error = %v", err)
		}
		if _, ok := s2.GetControlMetrics(id.Proto()); ok {
			t.Fatalf("GetControlMetrics() before recommender registration = true, want false")
		}

		// Recommender registers RecommenderMetrics: ControlMetrics must become
		// available immediately without any fresh AddBatch.
		if _, err := s2.UpdatePolicy("c1", false /* allowMissing */, polWithOwned); err != nil {
			t.Fatalf("UpdatePolicy(recommender) error = %v", err)
		}
		cmResp, ok := s2.GetControlMetrics(id.Proto())
		if !ok {
			t.Fatalf("GetControlMetrics() after hydrated recommender registration = false, want true")
		}
		lms := cmResp.GetRecommenderControlMetrics()["agent_sizer"].GetLabelledMetrics()
		if len(lms) != 2 {
			t.Fatalf("Hydrated labelled metrics count = %d, want 2: %v", len(lms), lms)
		}
		select {
		case evt := <-cmCh:
			if len(evt.RecommenderControlMetrics["agent_sizer"].GetLabelledMetrics()) != 2 {
				t.Errorf("WatchControlMetrics() event labelled metrics = %v, want 2 nodes", evt.RecommenderControlMetrics["agent_sizer"].GetLabelledMetrics())
			}
		default:
			t.Errorf("WatchControlMetrics() did not receive immediate hydrated metrics notification")
		}

		// Updating policy parameters without changing metric definitions must
		// also keep ControlMetrics populated immediately.
		polUpdatedParam := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:   new("agent_sizer"),
					Type:   new("DaemonSet"),
					Params: map[string]string{"maxCpu": "4"},
				}.Build(),
			},
			RecommenderMetrics: polWithOwned.GetRecommenderMetrics(),
		}.Build()
		if _, err := s2.UpdatePolicy("c1", false /* allowMissing */, polUpdatedParam); err != nil {
			t.Fatalf("UpdatePolicy(param update) error = %v", err)
		}
		if _, ok := s2.GetControlMetrics(id.Proto()); !ok {
			t.Errorf("GetControlMetrics() after non-metric policy update = false, want true")
		}
	})

	t.Run("pod_scoped_histograms_populated_immediately_on_first_workload_sync", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		id := policy.ID{Cluster: "c1", Namespace: "default", Name: "vpa-app"}
		vshardID := VShard(id, 4)

		vpaOwned := pb.MetricDefinition_builder{
			Name:        new("cpu-target"),
			Owner:       new("vpa"),
			Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(0.05,p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		pol := pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("vpa"), Type: new("VPA")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{vpaOwned}}.Build(),
			},
		}.Build()
		wl := pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("app-1"), Phase: new("Running")}.Build()},
		}.Build()

		if _, err := s1.UpdatePolicy("c1", true /* allowMissing */, pol); err != nil {
			t.Fatalf("UpdatePolicy() error = %v", err)
		}
		if err := s1.UpdateWorkload(pb.UpdateWorkloadRequest_builder{Id: id.Proto(), Workload: wl}.Build()); err != nil {
			t.Fatalf("UpdateWorkload() error = %v", err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new("default"),
					Name:      new("vpa-app"),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName:       new("app-1"),
							ContainerName: new("web"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("cpu-target"), Owner: new("vpa"), Gauge: new(0.75)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatalf("AddBatch() error = %v", err)
		}

		snap := s1.SnapshotShard(vshardID)
		clk.Advance(time.Minute)

		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
		s2.RestoreShard(vshardID, snap.Policies)
		if _, err := s2.UpdatePolicy("c1", true /* allowMissing */, pol); err != nil {
			t.Fatalf("UpdatePolicy(restart) error = %v", err)
		}
		if err := s2.UpdateWorkload(pb.UpdateWorkloadRequest_builder{Id: id.Proto(), Workload: wl}.Build()); err != nil {
			t.Fatalf("UpdateWorkload(restart) error = %v", err)
		}

		// Without any AddBatch, GetControlMetrics must already expose the hydrated pod histogram.
		cmResp, ok := s2.GetControlMetrics(id.Proto())
		if !ok {
			t.Fatalf("GetControlMetrics() after restart + UpdateWorkload = false, want true")
		}
		got := cmResp.GetRecommenderControlMetrics()["vpa"].GetPodContainerMetrics()["app-1"].GetContainerMetrics()["web"].GetValues()["cpu-target"]
		if math.Abs(got-0.80) > 1e-6 {
			t.Errorf("Hydrated VPA cpu-target = %v, want 0.80", got)
		}
	})
}

type shortIdleRetentionConfig struct {
	histIdle time.Duration
}

func (c shortIdleRetentionConfig) OrphanRetention() time.Duration        { return DefaultOrphanRetention }
func (c shortIdleRetentionConfig) HistogramIdleRetention() time.Duration { return c.histIdle }
func (c shortIdleRetentionConfig) EventRetention() time.Duration         { return DefaultEventRetention }

func TestExpiredHistogramsClearControlMetricsAndNotifyWatchers(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	makeDSPolicy := func(id policy.ID) *pb.Policy {
		ownedMem := pb.MetricDefinition_builder{
			Name:  new("memory"),
			Owner: new("ds"),
			Label: pb.LabelFiltering_builder{Drop: []string{"xas.dev/pod"}}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(1048576, p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		return pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("ds"), Type: new("DaemonSet")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"ds": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{ownedMem}}.Build(),
			},
		}.Build()
	}

	ingestNodeMem := func(t *testing.T, s *MemoryStore, id policy.ID, ts time.Time, node string, bytes float64) {
		t.Helper()
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new(id.Cluster),
			Timestamp:   timestamppb.New(ts),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new(id.Namespace),
					Name:      new(id.Name),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName:       new("agent-" + node),
							ContainerName: new("agent"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{
									Name:         new("memory"),
									Owner:        new("ds"),
									ResourceName: new("memory"),
									Gauge:        new(bytes),
									Labels:       map[string]string{"kubernetes.io/hostname": node},
									Timestamp:    timestamppb.New(ts),
								}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatalf("AddBatch() error = %v", err)
		}
	}

	t.Run("update_workload_expiry_recalculates_and_notifies_watchers", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4), WithRetentionConfig(shortIdleRetentionConfig{histIdle: 15 * time.Second}))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "idle-wl"}
		vshard := VShard(id, 4)

		if _, err := s.CreatePolicy("c1", makeDSPolicy(id)); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id: id.Proto(),
			Workload: pb.Workload_builder{
				Pods: []*pb.PodState{
					pb.PodState_builder{Name: new("agent-node-1"), Phase: new("Running"), IsReady: new(true)}.Build(),
					pb.PodState_builder{Name: new("agent-node-2"), Phase: new("Running"), IsReady: new(true)}.Build(),
				},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}

		watchCh, unwatch := s.WatchControlMetrics("c1")
		defer unwatch()

		ingestNodeMem(t, s, id, t0, "node-1", 100<<20)
		evt1 := <-watchCh
		if len(evt1.RecommenderControlMetrics["ds"].GetLabelledMetrics()) != 1 || evt1.ReadyReplicas != 2 {
			t.Fatalf("Initial WatchControlMetrics labelled=%d ready=%d, want 1 and 2", len(evt1.RecommenderControlMetrics["ds"].GetLabelledMetrics()), evt1.ReadyReplicas)
		}
		s.MarkCheckpointed(vshard, s.SnapshotShard(vshard).DirtyVersion)

		// Scale workload to 0 pods and advance past histogramIdleRetention.
		clk.Advance(20 * time.Second)
		if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id:       id.Proto(),
			Workload: pb.Workload_builder{}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}

		if !s.ShouldCheckpoint(vshard) {
			t.Errorf("ShouldCheckpoint() = false after idle expiry in UpdateWorkload, want true")
		}
		cmResp, ok := s.GetControlMetrics(id.Proto())
		if !ok {
			t.Fatalf("GetControlMetrics() = false, want true with empty metrics")
		}
		if got := len(cmResp.GetRecommenderControlMetrics()["ds"].GetLabelledMetrics()); got != 0 {
			t.Errorf("GetControlMetrics() labelled len after expiry = %d, want 0", got)
		}
		// readyReplicasCount clamps at min 1, so scaling from 2 -> 0 drops ReadyReplicas from 2 -> 1.
		if cmResp.GetReadyReplicas() != 1 {
			t.Errorf("GetControlMetrics() ReadyReplicas = %d, want 1", cmResp.GetReadyReplicas())
		}
		select {
		case evt2 := <-watchCh:
			if got := len(evt2.RecommenderControlMetrics["ds"].GetLabelledMetrics()); got != 0 {
				t.Errorf("WatchControlMetrics labelled len after expiry = %d, want 0", got)
			}
			if evt2.ReadyReplicas != 1 {
				t.Errorf("WatchControlMetrics ReadyReplicas = %d, want 1", evt2.ReadyReplicas)
			}
		default:
			t.Fatalf("Expected WatchControlMetrics update after UpdateWorkload expired histograms")
		}
	})

	t.Run("calculate_all_expiry_without_workload_updates_clears_and_notifies", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		s := NewMemoryStoreWithClock(clk, WithNumShards(4), WithRetentionConfig(shortIdleRetentionConfig{histIdle: 15 * time.Second}))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "idle-calc"}
		vshard := VShard(id, 4)

		if _, err := s.CreatePolicy("c1", makeDSPolicy(id)); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id: id.Proto(),
			Workload: pb.Workload_builder{
				Pods: []*pb.PodState{pb.PodState_builder{Name: new("agent-node-1"), Phase: new("Running"), IsReady: new(true)}.Build()},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}

		watchCh, unwatch := s.WatchControlMetrics("c1")
		defer unwatch()

		ingestNodeMem(t, s, id, t0, "node-1", 100<<20)
		<-watchCh
		s.MarkCheckpointed(vshard, s.SnapshotShard(vshard).DirtyVersion)

		// Advance past histogramIdleRetention with NO UpdateWorkload and NO AddBatch.
		clk.Advance(20 * time.Second)
		s.CalculateAll()

		if !s.ShouldCheckpoint(vshard) {
			t.Errorf("ShouldCheckpoint() = false after idle expiry in CalculateAll, want true")
		}
		cmResp, ok := s.GetControlMetrics(id.Proto())
		if !ok {
			t.Fatalf("GetControlMetrics() = false, want true with empty metrics")
		}
		if got := len(cmResp.GetRecommenderControlMetrics()["ds"].GetLabelledMetrics()); got != 0 {
			t.Errorf("GetControlMetrics() labelled len after CalculateAll expiry = %d, want 0", got)
		}
		select {
		case evt2 := <-watchCh:
			if got := len(evt2.RecommenderControlMetrics["ds"].GetLabelledMetrics()); got != 0 {
				t.Errorf("WatchControlMetrics labelled len after CalculateAll expiry = %d, want 0", got)
			}
		default:
			t.Fatalf("Expected WatchControlMetrics update after CalculateAll expired histograms")
		}
	})

	t.Run("first_unsynced_update_workload_emptying_hydrated_series_clears_control_metrics", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: t0}
		retCfg := shortIdleRetentionConfig{histIdle: 15 * time.Second}
		s1 := NewMemoryStoreWithClock(clk, WithNumShards(4), WithRetentionConfig(retCfg))
		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "ds-expired-on-sync"}
		vshard := VShard(id, 4)
		pol := makeDSPolicy(id)

		if _, err := s1.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		if err := s1.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id:       id.Proto(),
			Workload: pb.Workload_builder{Pods: []*pb.PodState{pb.PodState_builder{Name: new("agent-node-1"), Phase: new("Running"), IsReady: new(true)}.Build()}}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		ingestNodeMem(t, s1, id, t0, "node-1", 100<<20)

		snap := s1.SnapshotShard(vshard)
		// Restart 5s later (still within histogramIdleRetention=15s): CreatePolicy
		// populates ControlMetrics immediately from the hydrated histogram.
		clk.Advance(5 * time.Second)
		s2 := NewMemoryStoreWithClock(clk, WithNumShards(4), WithRetentionConfig(retCfg))
		s2.RestoreShard(vshard, snap.Policies)

		watchCh, unwatch := s2.WatchControlMetrics("c1")
		defer unwatch()

		if _, err := s2.CreatePolicy("c1", pol); err != nil {
			t.Fatal(err)
		}
		evtInit := <-watchCh
		if len(evtInit.RecommenderControlMetrics["ds"].GetLabelledMetrics()) != 1 {
			t.Fatalf("Initial hydrated ControlMetrics len = %d, want 1", len(evtInit.RecommenderControlMetrics["ds"].GetLabelledMetrics()))
		}

		// First UpdateWorkload arrives after histogramIdleRetention elapses:
		// GC empties all hydrated series, so ControlMetrics must be cleared and notified.
		clk.Advance(15 * time.Second)
		if err := s2.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id:       id.Proto(),
			Workload: pb.Workload_builder{}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}

		cmResp, ok := s2.GetControlMetrics(id.Proto())
		if !ok {
			t.Fatalf("GetControlMetrics() = false, want true")
		}
		if got := len(cmResp.GetRecommenderControlMetrics()["ds"].GetLabelledMetrics()); got != 0 {
			t.Errorf("GetControlMetrics() labelled len after first UpdateWorkload GC = %d, want 0", got)
		}
		select {
		case evtCleared := <-watchCh:
			if got := len(evtCleared.RecommenderControlMetrics["ds"].GetLabelledMetrics()); got != 0 {
				t.Errorf("WatchControlMetrics labelled len after first UpdateWorkload GC = %d, want 0", got)
			}
		default:
			t.Fatalf("Expected WatchControlMetrics clear event after first UpdateWorkload GC'd all hydrated series")
		}
	})
}

func TestWatchControlMetricsAndRecommendationsSeedPreExistingState(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}

	makeDSPolicy := func(id policy.ID) *pb.Policy {
		ownedMem := pb.MetricDefinition_builder{
			Name:  new("memory"),
			Owner: new("ds"),
			Label: pb.LabelFiltering_builder{Drop: []string{"xas.dev/pod"}}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(1048576, p90)"),
					Window: durationpb.New(24 * time.Hour),
				}.Build(),
			}.Build(),
		}.Build()
		return pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("ds"), Type: new("DaemonSet"), Mode: new("Active")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"ds": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{ownedMem}}.Build(),
			},
		}.Build()
	}

	idLive := policy.ID{Cluster: "c1", Namespace: "ns", Name: "live-ds"}
	idDeleted := policy.ID{Cluster: "c1", Namespace: "ns", Name: "deleted-ds"}

	s1 := NewMemoryStoreWithClock(clk, WithNumShards(4))
	for _, id := range []policy.ID{idLive, idDeleted} {
		if _, err := s1.CreatePolicy("c1", makeDSPolicy(id)); err != nil {
			t.Fatal(err)
		}
		if err := s1.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
			Id: id.Proto(),
			Workload: pb.Workload_builder{
				Pods: []*pb.PodState{pb.PodState_builder{Name: new("agent-node-1"), Phase: new("Running"), IsReady: new(true)}.Build()},
			}.Build(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := s1.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(t0),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new(id.Namespace),
					Name:      new(id.Name),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName:       new("agent-node-1"),
							ContainerName: new("agent"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{
									Name:         new("memory"),
									Owner:        new("ds"),
									ResourceName: new("memory"),
									Gauge:        new(float64(100 << 20)),
									Labels:       map[string]string{"kubernetes.io/hostname": "node-1"},
									Timestamp:    timestamppb.New(t0),
								}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
	}

	// Simulate cold-start restart: hydrate shards, attach policies (populating ControlMetrics),
	// delete idDeleted, and push an early recommendation for idLive — ALL BEFORE any watcher connects.
	s2 := NewMemoryStoreWithClock(clk, WithNumShards(4))
	for shardID := range uint32(4) {
		if snap := s1.SnapshotShard(shardID); len(snap.Policies) > 0 {
			s2.RestoreShard(shardID, snap.Policies)
		}
	}
	if _, err := s2.CreatePolicy("c1", makeDSPolicy(idLive)); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.CreatePolicy("c1", makeDSPolicy(idDeleted)); err != nil {
		t.Fatal(err)
	}
	if err := s2.DeletePolicy(idDeleted.Proto()); err != nil {
		t.Fatal(err)
	}
	if err := s2.UpdateRecommenderState(pb.UpdateRecommenderStateRequest_builder{
		Id:              idLive.Proto(),
		RecommenderName: new("ds"),
		Recommendation: pb.Recommendation_builder{
			WorkloadResources: []*pb.ContainerResource{
				pb.ContainerResource_builder{ContainerName: new("agent"), Requests: map[string]string{"memory": "128Mi"}}.Build(),
			},
		}.Build(),
	}.Build()); err != nil {
		t.Fatal(err)
	}

	// Connect WatchControlMetrics AFTER hydration/UpdatePolicy (mirrors Engine.Run startup order).
	cmCh, unwatchCM := s2.WatchControlMetrics("c1")
	defer unwatchCM()
	select {
	case evt := <-cmCh:
		if evt.ID.GetName() != idLive.Name {
			t.Fatalf("WatchControlMetrics() seeded policy = %q, want %q", evt.ID.GetName(), idLive.Name)
		}
		if got := len(evt.RecommenderControlMetrics["ds"].GetLabelledMetrics()); got != 1 {
			t.Errorf("WatchControlMetrics() seeded labelled metrics = %d, want 1", got)
		}
	default:
		t.Fatalf("WatchControlMetrics() delivered no initial event for pre-existing hydrated ControlMetrics")
	}
	select {
	case extra := <-cmCh:
		t.Errorf("WatchControlMetrics() delivered unexpected extra event (e.g. deleted policy): %+v", extra.ID)
	default:
	}

	// Connect WatchArbitratedRecommendations AFTER UpdateRecommenderState.
	recCh, unwatchRec := s2.WatchArbitratedRecommendations("c1")
	defer unwatchRec()
	select {
	case evt := <-recCh:
		if evt.ID.GetName() != idLive.Name {
			t.Fatalf("WatchArbitratedRecommendations() seeded policy = %q, want %q", evt.ID.GetName(), idLive.Name)
		}
		if len(evt.Recommendation.GetWorkloadResources()) != 1 {
			t.Errorf("WatchArbitratedRecommendations() WorkloadResources = %v, want 1 entry", evt.Recommendation.GetWorkloadResources())
		}
	default:
		t.Fatalf("WatchArbitratedRecommendations() delivered no initial event for pre-existing recommendation")
	}
	select {
	case extra := <-recCh:
		t.Errorf("WatchArbitratedRecommendations() delivered unexpected extra event: %+v", extra.ID)
	default:
	}
}

func TestUpdatePolicyClearsControlMetricsWatcherWhenMetricsWiped(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4))

	makeDSPolicy := func(id policy.ID, halfLife time.Duration) *pb.Policy {
		ownedMem := pb.MetricDefinition_builder{
			Name:  new("memory"),
			Owner: new("ds"),
			Label: pb.LabelFiltering_builder{Drop: []string{"xas.dev/pod"}}.Build(),
			Aggregation: pb.Aggregation_builder{
				Temporal: pb.TemporalAggregation_builder{
					Op:     new("DecayingDistribution(1048576, p90)"),
					Window: durationpb.New(halfLife),
				}.Build(),
			}.Build(),
		}.Build()
		return pb.Policy_builder{
			Id: id.Proto(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{Name: new("ds"), Type: new("DaemonSet"), Mode: new("Active")}.Build(),
			},
			RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"ds": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{ownedMem}}.Build(),
			},
		}.Build()
	}

	id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "ds-edit"}
	if _, err := s.CreatePolicy("c1", makeDSPolicy(id, 24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id: id.Proto(),
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{pb.PodState_builder{Name: new("agent-1"), Phase: new("Running"), IsReady: new(true)}.Build()},
		}.Build(),
	}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := s.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"),
		Timestamp:   timestamppb.New(t0),
		PolicyMetrics: []*pb.PolicyMetricBatch{
			pb.PolicyMetricBatch_builder{
				Namespace: new(id.Namespace),
				Name:      new(id.Name),
				Batches: []*pb.MetricBatch{
					pb.MetricBatch_builder{
						PodName:       new("agent-1"),
						ContainerName: new("agent"),
						Samples: []*pb.MetricSample{
							pb.MetricSample_builder{
								Name:         new("memory"),
								Owner:        new("ds"),
								ResourceName: new("memory"),
								Gauge:        new(float64(100 << 20)),
								Labels:       map[string]string{"kubernetes.io/hostname": "node-1"},
								Timestamp:    timestamppb.New(t0),
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
		},
	}.Build()); err != nil {
		t.Fatal(err)
	}

	// Open a watcher so cmWatchers["c1"].lastEvt[id] is populated.
	ch1, unwatch1 := s.WatchControlMetrics("c1")
	select {
	case evt := <-ch1:
		if got := len(evt.RecommenderControlMetrics["ds"].GetLabelledMetrics()); got != 1 {
			t.Fatalf("Initial watched metrics = %d, want 1", got)
		}
	default:
		t.Fatal("Expected initial WatchControlMetrics event")
	}
	unwatch1()

	// Edit the metric half-life (simulating changing memoryHalfLife on an idle
	// DaemonSet): CleanupOrphaned wipes the old series and ControlMetrics becomes nil.
	if _, err := s.UpdatePolicy("c1", false, makeDSPolicy(id, 12*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.GetControlMetrics(id.Proto()); ok {
		t.Fatalf("GetControlMetrics() after wiping metrics = ok, want false")
	}

	// A new watcher must NOT receive the stale pre-edit metrics from lastEvt.
	ch2, unwatch2 := s.WatchControlMetrics("c1")
	defer unwatch2()
	select {
	case stale := <-ch2:
		t.Fatalf("WatchControlMetrics() replayed stale pre-edit metrics after UpdatePolicy wiped ControlMetrics: %+v", stale)
	default:
	}

	// Also verify the expired-histogram GC path inside setPolicyStateLocked:
	// ingest with 12h half-life, populate lastEvt, advance past histogram idle
	// retention, and run a no-op UpdatePolicy that leaves ControlMetrics == nil.
	if err := s.AddBatch(pb.IngestMetricsRequest_builder{
		ClusterName: new("c1"),
		Timestamp:   timestamppb.New(t0),
		PolicyMetrics: []*pb.PolicyMetricBatch{
			pb.PolicyMetricBatch_builder{
				Namespace: new(id.Namespace),
				Name:      new(id.Name),
				Batches: []*pb.MetricBatch{
					pb.MetricBatch_builder{
						PodName:       new("agent-1"),
						ContainerName: new("agent"),
						Samples: []*pb.MetricSample{
							pb.MetricSample_builder{
								Name:         new("memory"),
								Owner:        new("ds"),
								ResourceName: new("memory"),
								Gauge:        new(float64(200 << 20)),
								Labels:       map[string]string{"kubernetes.io/hostname": "node-1"},
								Timestamp:    timestamppb.New(t0),
							}.Build(),
						},
					}.Build(),
				},
			}.Build(),
		},
	}.Build()); err != nil {
		t.Fatal(err)
	}
	clk.Advance(DefaultHistogramIdleRetention + time.Hour)
	if _, err := s.UpdatePolicy("c1", false, makeDSPolicy(id, 12*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.GetControlMetrics(id.Proto()); ok {
		t.Fatalf("GetControlMetrics() after UpdatePolicy GC'd expired metrics = ok, want false")
	}
	ch3, unwatch3 := s.WatchControlMetrics("c1")
	defer unwatch3()
	select {
	case stale := <-ch3:
		t.Fatalf("WatchControlMetrics() replayed stale expired metrics after UpdatePolicy GC: %+v", stale)
	default:
	}
}

func TestWatchControlMetricsDeduplicatesUnchangedLabelledMetrics(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &clock.FakeClock{CurrentTime: t0}
	s := NewMemoryStoreWithClock(clk, WithNumShards(4))

	ownedCPU := pb.MetricDefinition_builder{
		Name:  new("cpu"),
		Owner: new("ds"),
		Label: pb.LabelFiltering_builder{Drop: []string{"xas.dev/pod"}}.Build(),
		Aggregation: pb.Aggregation_builder{
			Temporal: pb.TemporalAggregation_builder{
				Op:     new("DecayingDistribution(0.05, p90)"),
				Window: durationpb.New(24 * time.Hour),
			}.Build(),
		}.Build(),
	}.Build()
	ownedMem := pb.MetricDefinition_builder{
		Name:  new("memory"),
		Owner: new("ds"),
		Label: pb.LabelFiltering_builder{Drop: []string{"xas.dev/pod"}}.Build(),
		Aggregation: pb.Aggregation_builder{
			Temporal: pb.TemporalAggregation_builder{
				Op:     new("DecayingDistribution(1048576, p90)"),
				Window: durationpb.New(24 * time.Hour),
			}.Build(),
		}.Build(),
	}.Build()

	id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "dedup-ds"}
	pol := pb.Policy_builder{
		Id: id.Proto(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("ds"), Type: new("DaemonSet"), Mode: new("Active")}.Build(),
		},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"ds": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{ownedCPU, ownedMem}}.Build(),
		},
	}.Build()
	if _, err := s.CreatePolicy("c1", pol); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
		Id: id.Proto(),
		Workload: pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{Name: new("agent-1"), Phase: new("Running"), IsReady: new(true)}.Build(),
				pb.PodState_builder{Name: new("agent-2"), Phase: new("Running"), IsReady: new(true)}.Build(),
			},
		}.Build(),
	}.Build()); err != nil {
		t.Fatal(err)
	}

	ch, unwatch := s.WatchControlMetrics("c1")
	defer unwatch()

	ingestAll := func(ts time.Time) {
		t.Helper()
		if err := s.AddBatch(pb.IngestMetricsRequest_builder{
			ClusterName: new("c1"),
			Timestamp:   timestamppb.New(ts),
			PolicyMetrics: []*pb.PolicyMetricBatch{
				pb.PolicyMetricBatch_builder{
					Namespace: new(id.Namespace),
					Name:      new(id.Name),
					Batches: []*pb.MetricBatch{
						pb.MetricBatch_builder{
							PodName:       new("agent-1"),
							ContainerName: new("app"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("cpu"), Owner: new("ds"), ResourceName: new("cpu"), Gauge: new(0.25), Labels: map[string]string{"kubernetes.io/hostname": "node-1"}, Timestamp: timestamppb.New(ts)}.Build(),
								pb.MetricSample_builder{Name: new("memory"), Owner: new("ds"), ResourceName: new("memory"), Gauge: new(float64(100 << 20)), Labels: map[string]string{"kubernetes.io/hostname": "node-1"}, Timestamp: timestamppb.New(ts)}.Build(),
							},
						}.Build(),
						pb.MetricBatch_builder{
							PodName:       new("agent-2"),
							ContainerName: new("app"),
							Samples: []*pb.MetricSample{
								pb.MetricSample_builder{Name: new("cpu"), Owner: new("ds"), ResourceName: new("cpu"), Gauge: new(0.75), Labels: map[string]string{"kubernetes.io/hostname": "node-2"}, Timestamp: timestamppb.New(ts)}.Build(),
								pb.MetricSample_builder{Name: new("memory"), Owner: new("ds"), ResourceName: new("memory"), Gauge: new(float64(200 << 20)), Labels: map[string]string{"kubernetes.io/hostname": "node-2"}, Timestamp: timestamppb.New(ts)}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()); err != nil {
			t.Fatal(err)
		}
	}

	// First batch emits 1 initial event.
	ingestAll(t0)
	select {
	case evt := <-ch:
		if got := len(evt.RecommenderControlMetrics["ds"].GetLabelledMetrics()); got != 4 {
			t.Fatalf("Initial labelled metrics count = %d, want 4", got)
		}
	default:
		t.Fatal("Expected initial WatchControlMetrics event")
	}

	// Repeated identical scrapes across 20 iterations must emit ZERO duplicate
	// events even though map iteration order varies across calls.
	for i := 1; i <= 20; i++ {
		clk.Advance(5 * time.Second)
		ingestAll(clk.Now())
	}
	select {
	case dup := <-ch:
		t.Fatalf("WatchControlMetrics emitted spurious duplicate event for unchanged labelled metrics: %+v", dup)
	default:
	}
}
