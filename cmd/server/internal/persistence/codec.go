package persistence

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"maps"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/persistence/checkpointpb"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

const (
	// SchemaVersion is the persisted checkpoint format version.
	SchemaVersion uint32 = 1
	// HashVersion identifies the policy-to-vshard hash algorithm (FNV-1a 64-bit).
	HashVersion uint32 = 1

	metadataKey = "metadata.pb"
)

// ErrCorruptBlob indicates a persisted blob failed gzip or protobuf decoding
// (as opposed to a transient storage I/O error).
var ErrCorruptBlob = errors.New("corrupt persisted blob")

func vshardKey(vshardID uint32) string {
	return fmt.Sprintf("vshards/%04d/state.pb.gz", vshardID)
}

func encodeGzipProto(msg proto.Message) ([]byte, error) {
	raw, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("marshaling proto: %w", err)
	}
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(raw); err != nil {
		_ = gw.Close()
		return nil, fmt.Errorf("gzip writing: %w", err)
	}
	if err := gw.Close(); err != nil {
		return nil, fmt.Errorf("gzip closing: %w", err)
	}
	return buf.Bytes(), nil
}

func decodeGzipProto(data []byte, msg proto.Message) error {
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("%w: gzip header: %v", ErrCorruptBlob, err)
	}
	raw, readErr := io.ReadAll(gr)
	closeErr := gr.Close()
	if readErr != nil {
		return fmt.Errorf("%w: gzip read: %v", ErrCorruptBlob, readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("%w: gzip close: %v", ErrCorruptBlob, closeErr)
	}
	if err := proto.Unmarshal(raw, msg); err != nil {
		return fmt.Errorf("%w: proto unmarshal: %v", ErrCorruptBlob, err)
	}
	return nil
}

func snapshotToProto(snap *store.DurableVShardSnapshot) *checkpointpb.VShardCheckpoint {
	policies := make([]*checkpointpb.PolicyCheckpoint, 0, len(snap.Policies))
	for _, pol := range snap.Policies {
		metrics := make([]*checkpointpb.MetricCheckpoint, 0, len(pol.Metrics))
		for _, m := range pol.Metrics {
			mc := checkpointpb.MetricCheckpoint_builder{
				Name:         new(m.Name),
				Owner:        new(m.Owner),
				Definition:   proto.CloneOf(m.Definition),
				ResourceName: new(m.ResourceName),
				SampleType:   new(string(m.SampleType)),
			}.Build()
			if !m.OrphanedSince.IsZero() {
				mc.SetOrphanedSince(timestamppb.New(m.OrphanedSince))
			}
			if len(m.Series) > 0 {
				series := make([]*checkpointpb.SeriesCheckpoint, 0, len(m.Series))
				for _, ss := range m.Series {
					sc := checkpointpb.SeriesCheckpoint_builder{
						Labels:    maps.Clone(ss.Labels),
						Histogram: histogramToProto(ss.Histogram),
					}.Build()
					if !ss.LastRawTimestamp.IsZero() {
						sc.SetLastRawTimestamp(timestamppb.New(ss.LastRawTimestamp))
					}
					if ss.LastRawWindow != 0 {
						sc.SetLastRawWindow(durationpb.New(ss.LastRawWindow))
					}
					if !ss.LastIngested.IsZero() {
						sc.SetLastIngested(timestamppb.New(ss.LastIngested))
					}
					series = append(series, sc)
				}
				mc.SetSeries(series)
			}
			metrics = append(metrics, mc)
		}

		var events []*pb.PodEvent
		if len(pol.Events) > 0 {
			events = make([]*pb.PodEvent, 0, len(pol.Events))
			for _, evt := range pol.Events {
				events = append(events, proto.CloneOf(evt))
			}
		}

		pc := checkpointpb.PolicyCheckpoint_builder{
			Id:      pol.ID.Proto(),
			Metrics: metrics,
			Events:  events,
		}.Build()
		if !pol.OrphanedSince.IsZero() {
			pc.SetOrphanedSince(timestamppb.New(pol.OrphanedSince))
		}
		policies = append(policies, pc)
	}

	cp := checkpointpb.VShardCheckpoint_builder{
		SchemaVersion: new(SchemaVersion),
		VshardId:      new(snap.VShardID),
		Policies:      policies,
	}.Build()
	if !snap.CreatedAt.IsZero() {
		cp.SetCreatedAt(timestamppb.New(snap.CreatedAt))
	}
	return cp
}

func protoToPolicies(cp *checkpointpb.VShardCheckpoint, wantVShard uint32) ([]store.DurablePolicySnapshot, error) {
	if cp.GetSchemaVersion() != SchemaVersion {
		return nil, fmt.Errorf("%w: unsupported checkpoint schema version %d", ErrCorruptBlob, cp.GetSchemaVersion())
	}
	if cp.GetVshardId() != wantVShard {
		return nil, fmt.Errorf("%w: checkpoint vshard_id %d does not match expected %d", ErrCorruptBlob, cp.GetVshardId(), wantVShard)
	}
	out := make([]store.DurablePolicySnapshot, 0, len(cp.GetPolicies()))
	for _, pc := range cp.GetPolicies() {
		pol := store.DurablePolicySnapshot{
			ID: policy.IDFromProto(pc.GetId()),
		}
		if pc.HasOrphanedSince() {
			pol.OrphanedSince = pc.GetOrphanedSince().AsTime()
		}
		for _, mc := range pc.GetMetrics() {
			m := store.DurableMetricSnapshot{
				Name:         mc.GetName(),
				Owner:        mc.GetOwner(),
				Definition:   proto.CloneOf(mc.GetDefinition()),
				ResourceName: mc.GetResourceName(),
				SampleType:   model.SampleType(mc.GetSampleType()),
			}
			if mc.HasOrphanedSince() {
				m.OrphanedSince = mc.GetOrphanedSince().AsTime()
			}
			for _, sc := range mc.GetSeries() {
				h, err := protoToHistogram(sc.GetHistogram())
				if err != nil {
					return nil, fmt.Errorf("%w: metric %q series histogram: %v", ErrCorruptBlob, m.Name, err)
				}
				ss := store.DurableSeriesSnapshot{
					Labels:    maps.Clone(sc.GetLabels()),
					Histogram: h,
				}
				if sc.HasLastRawTimestamp() {
					ss.LastRawTimestamp = sc.GetLastRawTimestamp().AsTime()
				}
				if sc.HasLastRawWindow() {
					ss.LastRawWindow = sc.GetLastRawWindow().AsDuration()
				}
				if sc.HasLastIngested() {
					ss.LastIngested = sc.GetLastIngested().AsTime()
				}
				m.Series = append(m.Series, ss)
			}
			pol.Metrics = append(pol.Metrics, m)
		}
		for _, evt := range pc.GetEvents() {
			if err := store.ValidatePodEvent(evt); err != nil {
				return nil, fmt.Errorf("%w: policy %v event: %v", ErrCorruptBlob, pol.ID, err)
			}
			pol.Events = append(pol.Events, proto.CloneOf(evt))
		}
		out = append(out, pol)
	}
	return out, nil
}

func histogramToProto(h *model.DecayingHistogram) *checkpointpb.HistogramCheckpoint {
	if h == nil {
		return nil
	}
	pbBuckets := make(map[int64]float64, len(h.Buckets))
	for k, v := range h.Buckets {
		pbBuckets[int64(k)] = v
	}
	hc := checkpointpb.HistogramCheckpoint_builder{
		HalfLife:    durationpb.New(h.HalfLife),
		BucketSize:  new(h.BucketSize),
		TotalWeight: new(h.TotalWeight),
		Buckets:     pbBuckets,
	}.Build()
	if !h.ReferenceTime.IsZero() {
		hc.SetReferenceTime(timestamppb.New(h.ReferenceTime))
	}
	return hc
}

func protoToHistogram(hc *checkpointpb.HistogramCheckpoint) (*model.DecayingHistogram, error) {
	if hc == nil {
		return nil, errors.New("missing histogram")
	}
	buckets := make(map[int]float64, len(hc.GetBuckets()))
	for k, v := range hc.GetBuckets() {
		buckets[int(k)] = v
	}
	var refTime time.Time
	if hc.HasReferenceTime() {
		refTime = hc.GetReferenceTime().AsTime()
	}
	return model.RestoreDecayingHistogram(hc.GetHalfLife().AsDuration(), hc.GetBucketSize(), refTime, hc.GetTotalWeight(), buckets)
}
