package persistence

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/persistence/checkpointpb"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

type dynamicInterval struct {
	mu       sync.Mutex
	interval time.Duration
}

func newDynamicInterval(d time.Duration) *dynamicInterval { return &dynamicInterval{interval: d} }

func (d *dynamicInterval) CheckpointInterval() time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.interval
}

func (d *dynamicInterval) Set(v time.Duration) {
	d.mu.Lock()
	d.interval = v
	d.mu.Unlock()
}

type testRetention struct {
	orphanRetention  time.Duration
	histogramMaxIdle time.Duration
	eventRetention   time.Duration
}

func (r testRetention) OrphanRetention() time.Duration        { return r.orphanRetention }
func (r testRetention) HistogramIdleRetention() time.Duration { return r.histogramMaxIdle }
func (r testRetention) EventRetention() time.Duration         { return r.eventRetention }

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock(t time.Time) *testClock { return &testClock{now: t} }
func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}
func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

var _ clock.Clock = (*testClock)(nil)

func newTestVPAPolicy(id policy.ID) *pb.Policy {
	return pb.Policy_builder{
		Id: id.Proto(),
		Metrics: []*pb.MetricDefinition{
			// Modern DecayingDistributionTimeWindow (DaemonSet node-sliced).
			pb.MetricDefinition_builder{
				Name:        new("node_cpu"),
				Label:       pb.LabelFiltering_builder{Drop: []string{label.Pod}}.Build(),
				Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{
						Op:     new("DecayingDistribution(0.05,p90)"),
						Window: durationpb.New(24 * time.Hour),
					}.Build(),
				}.Build(),
			}.Build(),
			// Unlabelled (global) decaying distribution.
			pb.MetricDefinition_builder{
				Name:        new("global_mem"),
				Label:       pb.LabelFiltering_builder{Drop: []string{label.Pod, label.Container}}.Build(),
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
			"vpa": pb.MetricDefinitionList_builder{
				Definitions: []*pb.MetricDefinition{
					pb.MetricDefinition_builder{
						Name:        new("cpu-target"),
						Owner:       new("vpa"),
						Eligibility: pb.MetricDefinition_Eligibility_builder{StartupSamples: new(true)}.Build(),
						Aggregation: pb.Aggregation_builder{
							Temporal: pb.TemporalAggregation_builder{
								Op:     new("DecayingDistribution(0.05,p90)"),
								Window: durationpb.New(24 * time.Hour),
							}.Build(),
						}.Build(),
					}.Build(),
				},
			}.Build(),
		},
	}.Build()
}

func newSimpleDurablePolicy(id policy.ID) *pb.Policy {
	return pb.Policy_builder{
		Id: id.Proto(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:        new("global_mem"),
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
}

func ingestGlobalMem(t *testing.T, s *store.MemoryStore, id policy.ID, val float64, ts time.Time) {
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
						Samples: []*pb.MetricSample{
							pb.MetricSample_builder{Name: new("global_mem"), Gauge: new(val), Timestamp: timestamppb.New(ts)}.Build(),
						},
					}.Build(),
				},
			}.Build(),
		},
	}.Build()); err != nil {
		t.Fatalf("AddBatch() error = %v", err)
	}
}

func listStoredKeys(t *testing.T, b BlobStore, prefix string) []string {
	t.Helper()
	switch st := b.(type) {
	case *MemoryBlobStore:
		return st.Keys(prefix)
	case *FileStore:
		var keys []string
		err := filepath.WalkDir(st.dataDir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(st.dataDir, path)
			if err != nil {
				return err
			}
			key := filepath.ToSlash(rel)
			if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
				keys = append(keys, key)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("WalkDir() error = %v", err)
		}
		slices.Sort(keys)
		return keys
	default:
		t.Fatalf("Unsupported BlobStore type %T", b)
		return nil
	}
}

func TestEnsureMetadataValidation(t *testing.T) {
	t.Run("creates_and_validates_matching_metadata", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		s1 := store.NewMemoryStore(store.WithNumShards(16))
		m1 := NewManager(blob, s1, newDynamicInterval(time.Minute), clock.RealClock{})
		if err := m1.EnsureMetadata(t.Context()); err != nil {
			t.Fatalf("EnsureMetadata(16) error = %v", err)
		}
		if err := m1.EnsureMetadata(t.Context()); err != nil {
			t.Fatalf("Second EnsureMetadata(16) error = %v", err)
		}

		s2 := store.NewMemoryStore(store.WithNumShards(32))
		m2 := NewManager(blob, s2, newDynamicInterval(time.Minute), clock.RealClock{})
		if err := m2.EnsureMetadata(t.Context()); err == nil {
			t.Errorf("EnsureMetadata(32) error = nil, want num_shards mismatch error")
		}
	})

	t.Run("rejects_schema_version_mismatch", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		raw, err := proto.Marshal(checkpointpb.StoreMetadata_builder{
			SchemaVersion: new(SchemaVersion + 1),
			NumShards:     new(uint32(4)),
			HashVersion:   new(HashVersion),
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if err := blob.Put(t.Context(), metadataKey, raw); err != nil {
			t.Fatal(err)
		}
		m := NewManager(blob, store.NewMemoryStore(store.WithNumShards(4)), newDynamicInterval(time.Minute), clock.RealClock{})
		if err := m.EnsureMetadata(t.Context()); err == nil {
			t.Errorf("EnsureMetadata(bad schema_version) error = nil, want error")
		}
	})

	t.Run("rejects_hash_version_mismatch", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		raw, err := proto.Marshal(checkpointpb.StoreMetadata_builder{
			SchemaVersion: new(SchemaVersion),
			NumShards:     new(uint32(4)),
			HashVersion:   new(HashVersion + 1),
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if err := blob.Put(t.Context(), metadataKey, raw); err != nil {
			t.Fatal(err)
		}
		m := NewManager(blob, store.NewMemoryStore(store.WithNumShards(4)), newDynamicInterval(time.Minute), clock.RealClock{})
		if err := m.EnsureMetadata(t.Context()); err == nil {
			t.Errorf("EnsureMetadata(bad hash_version) error = nil, want error")
		}
	})

	t.Run("rejects_corrupt_metadata", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		if err := blob.Put(t.Context(), metadataKey, []byte{0xff, 0xff, 0xff}); err != nil {
			t.Fatal(err)
		}
		m := NewManager(blob, store.NewMemoryStore(store.WithNumShards(4)), newDynamicInterval(time.Minute), clock.RealClock{})
		if err := m.EnsureMetadata(t.Context()); err == nil {
			t.Errorf("EnsureMetadata(corrupt) error = nil, want error")
		}
	})

	t.Run("retries_on_concurrent_create_race", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		metaRaw, err := proto.Marshal(checkpointpb.StoreMetadata_builder{
			SchemaVersion: new(SchemaVersion),
			NumShards:     new(uint32(4)),
			HashVersion:   new(HashVersion),
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		var raced atomic.Bool
		blob.OnPut = func(_ context.Context, key string, _ []byte, createOnly bool) error {
			if key == metadataKey && createOnly && raced.CompareAndSwap(false, true) {
				// Simulate another startup writer creating metadata first.
				blob.mu.Lock()
				blob.objects[metadataKey] = slices.Clone(metaRaw)
				blob.mu.Unlock()
				return ErrPreconditionFailed
			}
			return nil
		}
		m := NewManager(blob, store.NewMemoryStore(store.WithNumShards(4)), newDynamicInterval(time.Minute), clock.RealClock{})
		if err := m.EnsureMetadata(t.Context()); err != nil {
			t.Errorf("EnsureMetadata(concurrent race) error = %v, want nil", err)
		}
	})

	t.Run("retries_transient_get_error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			blob := NewMemoryBlobStore()
			var attempts atomic.Int32
			blob.OnGet = func(_ context.Context, key string) error {
				if key == metadataKey && attempts.Add(1) == 1 {
					return errors.New("transient metadata blip")
				}
				return nil
			}
			m := NewManager(blob, store.NewMemoryStore(store.WithNumShards(4)), newDynamicInterval(time.Minute), clock.RealClock{})
			if err := m.EnsureMetadata(t.Context()); err != nil {
				t.Fatalf("EnsureMetadata(transient blip) error = %v, want nil", err)
			}
			if got := attempts.Load(); got != 2 {
				t.Errorf("EnsureMetadata Get attempts = %d, want 2", got)
			}
		})
	})
}

func TestEndToEndRestartHistograms(t *testing.T) {
	for _, backend := range []struct {
		name    string
		newBlob func(t *testing.T) BlobStore
	}{
		{name: "memory", newBlob: func(t *testing.T) BlobStore { return NewMemoryBlobStore() }},
		{name: "filesystem", newBlob: func(t *testing.T) BlobStore {
			fs, err := NewFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return fs
		}},
	} {
		t.Run(backend.name, func(t *testing.T) {
			blob := backend.newBlob(t)
			t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			clk := newTestClock(t0)
			ret := testRetention{
				orphanRetention:  time.Hour,
				histogramMaxIdle: 7 * 24 * time.Hour,
			}
			cfg := newDynamicInterval(time.Minute)

			id := policy.ID{Cluster: "c1", Namespace: "default", Name: "web"}
			pol := newTestVPAPolicy(id)

			// Session 1: ingest all 3 histogram shapes, checkpoint twice to verify
			// single-object overwrite.
			s1 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4), store.WithRetentionConfig(ret))
			m1 := NewManager(blob, s1, cfg, clk)
			if err := m1.EnsureMetadata(t.Context()); err != nil {
				t.Fatal(err)
			}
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
						Namespace: new("default"),
						Name:      new("web"),
						Batches: []*pb.MetricBatch{
							pb.MetricBatch_builder{
								PodName:       new("pod-1"),
								ContainerName: new("app"),
								Samples: []*pb.MetricSample{
									pb.MetricSample_builder{Name: new("node_cpu"), Gauge: new(0.62), Labels: map[string]string{label.Hostname: "node-1"}, Timestamp: timestamppb.New(t0)}.Build(),
									pb.MetricSample_builder{Name: new("global_mem"), Gauge: new(150.0), Timestamp: timestamppb.New(t0)}.Build(),
									pb.MetricSample_builder{Name: new("cpu-target"), Owner: new("vpa"), Gauge: new(0.85), Timestamp: timestamppb.New(t0)}.Build(),
								},
							}.Build(),
						},
					}.Build(),
				},
			}.Build()); err != nil {
				t.Fatal(err)
			}
			if err := m1.CheckpointAll(t.Context()); err != nil {
				t.Fatalf("First CheckpointAll() error = %v", err)
			}

			clk.Advance(time.Minute)
			ingestGlobalMem(t, s1, id, 200.0, clk.Now())
			if err := m1.CheckpointAll(t.Context()); err != nil {
				t.Fatalf("Second CheckpointAll() error = %v", err)
			}

			// Exactly one state object exists under vshards/ (in-place overwrite).
			shardKeys := listStoredKeys(t, blob, "vshards/")
			wantKey := vshardKey(store.VShard(id, 4))
			if len(shardKeys) != 1 || shardKeys[0] != wantKey {
				t.Fatalf("Stored keys under vshards/ = %v, want [%q]", shardKeys, wantKey)
			}

			// Session 2: fresh MemoryStore + Manager hydrates single state object.
			clk.Advance(20 * time.Minute) // > 10m seriesRetention!
			s2 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4), store.WithRetentionConfig(ret))
			m2 := NewManager(blob, s2, cfg, clk)
			if err := m2.EnsureMetadata(t.Context()); err != nil {
				t.Fatal(err)
			}
			stats, err := m2.Hydrate(t.Context())
			if err != nil {
				t.Fatalf("Hydrate() error = %v", err)
			}
			if stats.Policies != 1 || stats.Histograms != 3 {
				t.Fatalf("Hydrate() stats = %+v, want {Policies:1 Histograms:3}", stats)
			}

			// Controller pushes policy without RecommenderMetrics first, then recommender adds them.
			polNoOwned := pb.Policy_builder{
				Id:      id.Proto(),
				Metrics: pol.GetMetrics(),
				Scaling: pol.GetScaling(),
			}.Build()
			if _, err := s2.UpdatePolicy("c1", true /* allowMissing */, polNoOwned); err != nil {
				t.Fatal(err)
			}
			if _, err := s2.UpdatePolicy("c1", false /* allowMissing */, pol); err != nil {
				t.Fatal(err)
			}
			if err := s2.UpdateWorkload(pb.UpdateWorkloadRequest_builder{
				Id: id.Proto(),
				Workload: pb.Workload_builder{
					Pods: []*pb.PodState{pb.PodState_builder{Name: new("pod-1"), Phase: new("Running")}.Build()},
				}.Build(),
			}.Build()); err != nil {
				t.Fatal(err)
			}

			if err := s2.AddBatch(pb.IngestMetricsRequest_builder{
				ClusterName: new("c1"),
				Timestamp:   timestamppb.New(clk.Now()),
				PolicyMetrics: []*pb.PolicyMetricBatch{
					pb.PolicyMetricBatch_builder{Namespace: new("default"), Name: new("web")}.Build(),
				},
			}.Build()); err != nil {
				t.Fatal(err)
			}
			cm, ok := s2.GetControlMetrics(id.Proto())
			if !ok {
				t.Fatal("GetControlMetrics() = false, want true")
			}
			if got := cm.GetControlMetrics().GetValues()["global_mem"]; math.Abs(got-210) > 1e-6 {
				t.Errorf("Restored global_mem = %v, want 210", got)
			}
			foundNodeCPU := false
			for _, lm := range cm.GetControlMetrics().GetLabelledMetrics() {
				if lm.GetName() == "node_cpu" {
					foundNodeCPU = true
					if math.Abs(lm.GetValue()-0.65) > 1e-6 {
						t.Errorf("Restored node_cpu = %v, want 0.65", lm.GetValue())
					}
				}
			}
			if !foundNodeCPU {
				t.Errorf("Restored labelled metrics missing node_cpu: %v", cm.GetControlMetrics().GetLabelledMetrics())
			}
			vpaVal := cm.GetRecommenderControlMetrics()["vpa"].GetPodContainerMetrics()["pod-1"].GetContainerMetrics()["app"].GetValues()["cpu-target"]
			if math.Abs(vpaVal-0.90) > 1e-6 {
				t.Errorf("Restored vpa cpu-target = %v, want 0.90", vpaVal)
			}
		})
	}
}

func TestCheckpointOnlyDirtyShardsAndEmptyShardCleanup(t *testing.T) {
	blob := NewMemoryBlobStore()
	var putCalls, deleteCalls atomic.Int64
	blob.OnPut = func(_ context.Context, _ string, _ []byte, _ bool) error {
		putCalls.Add(1)
		return nil
	}
	blob.OnDelete = func(_ context.Context, _ string) error {
		deleteCalls.Add(1)
		return nil
	}

	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newTestClock(t0)
	s := store.NewMemoryStoreWithClock(clk, store.WithNumShards(8))
	m := NewManager(blob, s, newDynamicInterval(time.Minute), clk)

	id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol"}
	if _, err := s.CreatePolicy("c1", newSimpleDurablePolicy(id)); err != nil {
		t.Fatal(err)
	}
	ingestGlobalMem(t, s, id, 100, t0)

	// First checkpoint writes exactly 1 Put (only the dirty shard).
	if err := m.CheckpointAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := putCalls.Load(); got != 1 {
		t.Errorf("PutCalls after first checkpoint = %d, want 1", got)
	}

	// Second checkpoint with no new mutations is a complete no-op.
	if err := m.CheckpointAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := putCalls.Load(); got != 1 {
		t.Errorf("PutCalls after clean checkpoint = %d, want 1", got)
	}

	// Deleting the last policy in the shard removes its stored state object.
	if err := s.DeletePolicy(id.Proto()); err != nil {
		t.Fatal(err)
	}
	if err := m.CheckpointAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := deleteCalls.Load(); got != 1 {
		t.Errorf("DeleteCalls after deleting last policy = %d, want 1", got)
	}
	if _, err := blob.Get(t.Context(), vshardKey(store.VShard(id, 8))); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get(deleted shard) error = %v, want ErrNotFound", err)
	}
}

func TestHydrateRetriesAndValidation(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newTestClock(t0)
	id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol"}
	vshardID := store.VShard(id, 4)

	t.Run("transient_get_error_recovers_on_retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			blob := NewMemoryBlobStore()
			s1 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
			m1 := NewManager(blob, s1, newDynamicInterval(time.Minute), clk)
			if _, err := s1.CreatePolicy("c1", newSimpleDurablePolicy(id)); err != nil {
				t.Fatal(err)
			}
			ingestGlobalMem(t, s1, id, 100, t0)
			if err := m1.CheckpointShard(t.Context(), vshardID); err != nil {
				t.Fatal(err)
			}

			targetKey := vshardKey(vshardID)
			var attempts atomic.Int32
			blob.OnGet = func(_ context.Context, key string) error {
				if key == targetKey && attempts.Add(1) == 1 {
					return errors.New("transient storage blip")
				}
				return nil
			}
			s2 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
			m2 := NewManager(blob, s2, newDynamicInterval(time.Minute), clk)
			stats, err := m2.Hydrate(t.Context())
			if err != nil {
				t.Fatalf("Hydrate() after transient blip error = %v, want nil", err)
			}
			if stats.Policies != 1 {
				t.Errorf("Hydrate() policies = %d, want 1", stats.Policies)
			}
			if got := attempts.Load(); got != 2 {
				t.Errorf("Get attempts = %d, want 2", got)
			}
		})
	})

	t.Run("persistent_get_error_exhausts_retries", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			blob := NewMemoryBlobStore()
			s1 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
			m1 := NewManager(blob, s1, newDynamicInterval(time.Minute), clk)
			if _, err := s1.CreatePolicy("c1", newSimpleDurablePolicy(id)); err != nil {
				t.Fatal(err)
			}
			ingestGlobalMem(t, s1, id, 100, t0)
			if err := m1.CheckpointShard(t.Context(), vshardID); err != nil {
				t.Fatal(err)
			}

			targetKey := vshardKey(vshardID)
			var attempts atomic.Int32
			sentinel := errors.New("persistent storage timeout")
			blob.OnGet = func(_ context.Context, key string) error {
				if key == targetKey {
					attempts.Add(1)
					return sentinel
				}
				return nil
			}
			s2 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
			m2 := NewManager(blob, s2, newDynamicInterval(time.Minute), clk)
			if _, err := m2.Hydrate(t.Context()); !errors.Is(err, sentinel) {
				t.Errorf("Hydrate() error = %v, want %v", err, sentinel)
			}
			if got := attempts.Load(); got != hydrateTransientRetries {
				t.Errorf("Get attempts = %d, want %d", got, hydrateTransientRetries)
			}
		})
	})

	t.Run("corrupt_state_object_fails_hydration", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		if err := blob.Put(t.Context(), vshardKey(vshardID), []byte("not-gzip-data")); err != nil {
			t.Fatal(err)
		}
		s := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
		m := NewManager(blob, s, newDynamicInterval(time.Minute), clk)
		_, err := m.Hydrate(t.Context())
		if !errors.Is(err, ErrCorruptBlob) {
			t.Errorf("Hydrate(corrupt) error = %v, want ErrCorruptBlob", err)
		}
	})

	t.Run("schema_version_mismatch_fails_hydration", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		payload, err := encodeGzipProto(checkpointpb.VShardCheckpoint_builder{
			SchemaVersion: new(SchemaVersion + 1),
			VshardId:      new(vshardID),
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if err := blob.Put(t.Context(), vshardKey(vshardID), payload); err != nil {
			t.Fatal(err)
		}
		s := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
		m := NewManager(blob, s, newDynamicInterval(time.Minute), clk)
		if _, err := m.Hydrate(t.Context()); !errors.Is(err, ErrCorruptBlob) {
			t.Errorf("Hydrate(schema mismatch) error = %v, want ErrCorruptBlob", err)
		}
	})

	t.Run("vshard_id_mismatch_fails_hydration", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		payload, err := encodeGzipProto(checkpointpb.VShardCheckpoint_builder{
			SchemaVersion: new(SchemaVersion),
			VshardId:      new((vshardID + 1) % 4),
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if err := blob.Put(t.Context(), vshardKey(vshardID), payload); err != nil {
			t.Fatal(err)
		}
		s := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
		m := NewManager(blob, s, newDynamicInterval(time.Minute), clk)
		if _, err := m.Hydrate(t.Context()); !errors.Is(err, ErrCorruptBlob) {
			t.Errorf("Hydrate(vshard_id mismatch) error = %v, want ErrCorruptBlob", err)
		}
	})

	t.Run("missing_series_histogram_fails_hydration", func(t *testing.T) {
		blob := NewMemoryBlobStore()
		payload, err := encodeGzipProto(checkpointpb.VShardCheckpoint_builder{
			SchemaVersion: new(SchemaVersion),
			VshardId:      new(vshardID),
			Policies: []*checkpointpb.PolicyCheckpoint{
				checkpointpb.PolicyCheckpoint_builder{
					Id: id.Proto(),
					Metrics: []*checkpointpb.MetricCheckpoint{
						checkpointpb.MetricCheckpoint_builder{
							Name: new("cpu"),
							Series: []*checkpointpb.SeriesCheckpoint{
								checkpointpb.SeriesCheckpoint_builder{
									Labels: map[string]string{label.Pod: "pod-1"},
								}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if err := blob.Put(t.Context(), vshardKey(vshardID), payload); err != nil {
			t.Fatal(err)
		}
		s := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
		m := NewManager(blob, s, newDynamicInterval(time.Minute), clk)
		if _, err := m.Hydrate(t.Context()); !errors.Is(err, ErrCorruptBlob) {
			t.Errorf("Hydrate(missing series histogram) error = %v, want ErrCorruptBlob", err)
		}
	})
}

func TestDoubleRestartOrphanRetentionNotReset(t *testing.T) {
	blob := NewMemoryBlobStore()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newTestClock(t0)
	ret := testRetention{
		orphanRetention:  time.Hour,
		histogramMaxIdle: 7 * 24 * time.Hour,
	}
	id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "deleted-while-down"}
	vshardID := store.VShard(id, 4)

	// Session 1: create policy, ingest durable histogram, checkpoint.
	s1 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4), store.WithRetentionConfig(ret))
	m1 := NewManager(blob, s1, newDynamicInterval(time.Minute), clk)
	if _, err := s1.CreatePolicy("c1", newSimpleDurablePolicy(id)); err != nil {
		t.Fatal(err)
	}
	ingestGlobalMem(t, s1, id, 100, t0)
	if err := m1.CheckpointShard(t.Context(), vshardID); err != nil {
		t.Fatal(err)
	}

	// Session 2 (+30m): hydrates without policy pushed. Simulate first Put
	// failing after orphan stamping; retry must still see the shard as dirty
	// and persist orphaned_since = t0+30m.
	clk.Advance(30 * time.Minute)
	s2 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4), store.WithRetentionConfig(ret))
	m2 := NewManager(blob, s2, newDynamicInterval(time.Minute), clk)
	if _, err := m2.Hydrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	var failOnce atomic.Bool
	blob.OnPut = func(_ context.Context, _ string, _ []byte, _ bool) error {
		if failOnce.CompareAndSwap(false, true) {
			return errors.New("transient upload failure")
		}
		return nil
	}
	if err := m2.CheckpointAll(t.Context()); err == nil {
		t.Fatalf("First CheckpointAll() with injected Put error = nil, want error")
	}
	if !s2.ShouldCheckpoint(vshardID) {
		t.Fatalf("ShouldCheckpoint() after failed orphan-stamp upload = false, want true")
	}
	if err := m2.CheckpointAll(t.Context()); err != nil {
		t.Fatalf("Retry CheckpointAll() error = %v", err)
	}
	blob.OnPut = nil

	// Session 3 (+40m more = t0+70m, 40m since orphaned_since < 1h): still preserved.
	clk.Advance(40 * time.Minute)
	s3 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4), store.WithRetentionConfig(ret))
	m3 := NewManager(blob, s3, newDynamicInterval(time.Minute), clk)
	stats3, err := m3.Hydrate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stats3.Policies != 1 {
		t.Fatalf("Session 3 hydrated policies = %d, want 1", stats3.Policies)
	}
	if err := m3.CheckpointAll(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Session 4 (+30m more = t0+100m, 70m since orphaned_since > 1h): expired & pruned.
	clk.Advance(30 * time.Minute)
	s4 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4), store.WithRetentionConfig(ret))
	m4 := NewManager(blob, s4, newDynamicInterval(time.Minute), clk)
	stats4, err := m4.Hydrate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stats4.Policies != 0 {
		t.Errorf("Session 4 hydrated policies after orphan_retention = %d, want 0", stats4.Policies)
	}
}

func TestRunCheckpointerReloadsInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		blob := NewMemoryBlobStore()
		var puts atomic.Int64
		blob.OnPut = func(_ context.Context, _ string, _ []byte, _ bool) error {
			puts.Add(1)
			return nil
		}

		s := store.NewMemoryStoreWithClock(clock.RealClock{}, store.WithNumShards(4))
		cfg := newDynamicInterval(time.Minute)
		m := NewManager(blob, s, cfg, clock.RealClock{})

		id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "pol"}
		if _, err := s.CreatePolicy("c1", newSimpleDurablePolicy(id)); err != nil {
			t.Fatal(err)
		}
		ingestGlobalMem(t, s, id, 100, time.Now())

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			m.RunCheckpointer(ctx)
		}()

		// Initial 1m interval triggers first flush.
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := puts.Load(); got != 1 {
			t.Fatalf("Puts after 1m = %d, want 1", got)
		}

		// Reload interval to 15s and dirty the shard again.
		cfg.Set(15 * time.Second)
		ingestGlobalMem(t, s, id, 120, time.Now())
		// Advance past previous 1m timer so the next cycle arms at 15s.
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := puts.Load(); got != 2 {
			t.Fatalf("Puts after second tick = %d, want 2", got)
		}

		ingestGlobalMem(t, s, id, 140, time.Now())
		time.Sleep(15 * time.Second)
		synctest.Wait()
		if got := puts.Load(); got != 3 {
			t.Fatalf("Puts after reloaded 15s interval = %d, want 3", got)
		}

		cancel()
		<-done
	})
}

func TestRestartHydratesEventsAndRejectsCorruptEvents(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := newTestClock(t0)
	blob := NewMemoryBlobStore()

	s1 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
	m1 := NewManager(blob, s1, newDynamicInterval(time.Minute), clk)
	if _, err := m1.Hydrate(t.Context()); err != nil {
		t.Fatalf("Hydrate(empty) error = %v", err)
	}

	id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "crashloop-app"}
	pol := newSimpleDurablePolicy(id)
	if _, err := s1.CreatePolicy("c1", pol); err != nil {
		t.Fatalf("CreatePolicy() error = %v", err)
	}

	oomEvt := pb.PodEvent_builder{
		Id:        new("uid-1/app/oom/1"),
		Timestamp: timestamppb.New(t0.Add(-time.Minute)),
		PodName:   new("crashloop-0"),
		PodUid:    new("uid-1"),
		NodeName:  new("node-1"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new("app"),
			ContainerMemoryLimitBytes: new(int64(256 << 20)),
			ExitCode:                  new(int32(137)),
		}.Build(),
	}.Build()
	if _, err := s1.AddEvents(pb.IngestEventsRequest_builder{
		ClusterName: new("c1"),
		PolicyEvents: []*pb.PolicyEventBatch{
			pb.PolicyEventBatch_builder{
				Namespace: new("ns"),
				Name:      new("crashloop-app"),
				Events:    []*pb.PodEvent{oomEvt},
			}.Build(),
		},
	}.Build()); err != nil {
		t.Fatalf("AddEvents() error = %v", err)
	}
	if err := m1.CheckpointAll(t.Context()); err != nil {
		t.Fatalf("CheckpointAll() error = %v", err)
	}

	// Simulate restart: hydrate into fresh store and verify event recovers.
	s2 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
	m2 := NewManager(blob, s2, newDynamicInterval(time.Minute), clk)
	stats, err := m2.Hydrate(t.Context())
	if err != nil {
		t.Fatalf("Hydrate() error = %v", err)
	}
	if stats.Events != 1 || stats.Policies != 1 {
		t.Fatalf("Hydrate() stats = %+v, want {Policies:1 Events:1}", stats)
	}
	if _, err := s2.CreatePolicy("c1", pol); err != nil {
		t.Fatalf("CreatePolicy(s2) error = %v", err)
	}
	events, _, ok := s2.ListEvents(id.Proto())
	if !ok || len(events) != 1 || events[0].GetId() != oomEvt.GetId() {
		t.Fatalf("ListEvents(s2) = (%v, ok=%v), want [%s]", events, ok, oomEvt.GetId())
	}

	// Corrupt persisted event must fail Hydrate with ErrCorruptBlob.
	corruptBlob := NewMemoryBlobStore()
	vshard := store.VShard(id, 4)
	cp := checkpointpb.VShardCheckpoint_builder{
		SchemaVersion: new(SchemaVersion),
		VshardId:      new(vshard),
		Policies: []*checkpointpb.PolicyCheckpoint{
			checkpointpb.PolicyCheckpoint_builder{
				Id: id.Proto(),
				Events: []*pb.PodEvent{
					pb.PodEvent_builder{Id: new("bad-event")}.Build(),
				},
			}.Build(),
		},
	}.Build()
	gz, err := encodeGzipProto(cp)
	if err != nil {
		t.Fatal(err)
	}
	if err := corruptBlob.Put(t.Context(), vshardKey(vshard), gz); err != nil {
		t.Fatal(err)
	}
	metaRaw, err := proto.Marshal(checkpointpb.StoreMetadata_builder{
		SchemaVersion: new(SchemaVersion),
		HashVersion:   new(HashVersion),
		NumShards:     new(uint32(4)),
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if err := corruptBlob.Put(t.Context(), metadataKey, metaRaw); err != nil {
		t.Fatal(err)
	}

	s3 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4))
	m3 := NewManager(corruptBlob, s3, newDynamicInterval(time.Minute), clk)
	if _, err := m3.Hydrate(t.Context()); !errors.Is(err, ErrCorruptBlob) {
		t.Errorf("Hydrate(corrupt event) error = %v, want ErrCorruptBlob", err)
	}
}

func TestHydratedEventOnlyOrphanAndEventExpiryDeletesShardBlob(t *testing.T) {
	for _, tc := range []struct {
		name           string
		orphanRet      time.Duration
		eventRet       time.Duration
		advanceFirst   time.Duration
		advancePruning time.Duration
	}{
		{
			name:           "pruned_by_orphan_retention",
			orphanRet:      time.Hour,
			eventRet:       24 * time.Hour,
			advanceFirst:   time.Minute,
			advancePruning: time.Hour + time.Minute,
		},
		{
			name:           "pruned_by_event_retention",
			orphanRet:      24 * time.Hour,
			eventRet:       time.Hour,
			advanceFirst:   time.Minute,
			advancePruning: time.Hour + time.Minute,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
			clk := newTestClock(t0)
			blob := NewMemoryBlobStore()
			ret := testRetention{
				orphanRetention:  tc.orphanRet,
				histogramMaxIdle: 7 * 24 * time.Hour,
				eventRetention:   tc.eventRet,
			}

			s1 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4), store.WithRetentionConfig(ret))
			m1 := NewManager(blob, s1, newDynamicInterval(time.Minute), clk)
			if _, err := m1.Hydrate(t.Context()); err != nil {
				t.Fatal(err)
			}

			id := policy.ID{Cluster: "c1", Namespace: "ns", Name: "event-only"}
			if _, err := s1.CreatePolicy("c1", pb.Policy_builder{Id: id.Proto()}.Build()); err != nil {
				t.Fatal(err)
			}
			oomEvt := pb.PodEvent_builder{
				Id:        new("uid-1/app/oom/1"),
				Timestamp: timestamppb.New(t0),
				PodName:   new("p-0"),
				OomKilled: pb.OOMKilledEvent_builder{
					ContainerName:             new("app"),
					ContainerMemoryLimitBytes: new(int64(256 << 20)),
				}.Build(),
			}.Build()
			if _, err := s1.AddEvents(pb.IngestEventsRequest_builder{
				ClusterName: new("c1"),
				PolicyEvents: []*pb.PolicyEventBatch{
					pb.PolicyEventBatch_builder{Namespace: new("ns"), Name: new("event-only"), Events: []*pb.PodEvent{oomEvt}}.Build(),
				},
			}.Build()); err != nil {
				t.Fatal(err)
			}
			if err := m1.CheckpointAll(t.Context()); err != nil {
				t.Fatal(err)
			}

			// Restart without recreating the policy: first checkpoint stamps orphaned_since.
			s2 := store.NewMemoryStoreWithClock(clk, store.WithNumShards(4), store.WithRetentionConfig(ret))
			m2 := NewManager(blob, s2, newDynamicInterval(time.Minute), clk)
			if stats, err := m2.Hydrate(t.Context()); err != nil || stats.Events != 1 {
				t.Fatalf("Hydrate() = (%+v, %v), want Events=1", stats, err)
			}
			clk.Advance(tc.advanceFirst)
			if err := m2.CheckpointAll(t.Context()); err != nil {
				t.Fatal(err)
			}
			vshard := store.VShard(id, 4)
			if _, err := blob.Get(t.Context(), vshardKey(vshard)); err != nil {
				t.Fatalf("Blob after first checkpoint error = %v, want present", err)
			}

			// Advance past expiry: next checkpoint prunes the unattached event-only policy and deletes the empty vshard blob.
			clk.Advance(tc.advancePruning)
			if err := m2.CheckpointAll(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := blob.Get(t.Context(), vshardKey(vshard)); !errors.Is(err, ErrNotFound) {
				t.Errorf("Blob after expiry pruning error = %v, want ErrNotFound", err)
			}
		})
	}
}
