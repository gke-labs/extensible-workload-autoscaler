package policy

import (
	"strings"

	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
)

// SplitAPIVersion splits a Kubernetes apiVersion ("apps/v1" or "v1") into
// its group and version components.
func SplitAPIVersion(apiVersion string) (group, version string) {
	if g, v, ok := strings.Cut(apiVersion, "/"); ok {
		return g, v
	}
	return "", apiVersion
}

// MetricsToProto converts ScalingPolicy CRD metric definitions into xas-server
// protobuf MetricDefinitions.
func MetricsToProto(in []xasv1.MetricDefinition) []*pb.MetricDefinition {
	if len(in) == 0 {
		return nil
	}
	out := make([]*pb.MetricDefinition, 0, len(in))
	for _, m := range in {
		pm := pb.MetricDefinition_builder{
			Name:     new(m.Name),
			Provider: new(m.Provider),
			Params:   m.Params,
			Scope:    new(m.Scope),
		}.Build()
		if m.Label != nil {
			pm.SetLabel(pb.LabelFiltering_builder{
				Filter: m.Label.Filter,
				Drop:   m.Label.Drop,
			}.Build())
		}
		if m.Eligibility != nil {
			e := pb.MetricDefinition_Eligibility_builder{
				StartupSamples: new(m.Eligibility.StartupSamples),
			}.Build()
			if m.Eligibility.StartupGracePeriod != nil {
				e.SetStartupGracePeriod(durationpb.New(m.Eligibility.StartupGracePeriod.Duration))
			}
			pm.SetEligibility(e)
		}
		if m.Aggregation != nil {
			agg := pb.Aggregation_builder{}.Build()
			if m.Aggregation.Temporal != nil {
				t := pb.TemporalAggregation_builder{
					Op: new(m.Aggregation.Temporal.Op),
				}.Build()
				if m.Aggregation.Temporal.Window.Duration != 0 {
					t.SetWindow(durationpb.New(m.Aggregation.Temporal.Window.Duration))
				}
				agg.SetTemporal(t)
			}
			if len(m.Aggregation.Series) > 0 {
				series := make([]*pb.SeriesAggregation, 0, len(m.Aggregation.Series))
				for _, s := range m.Aggregation.Series {
					series = append(series, pb.SeriesAggregation_builder{
						Op:    new(s.Op),
						Label: new(s.Label),
					}.Build())
				}
				agg.SetSeries(series)
			}
			pm.SetAggregation(agg)
		}
		out = append(out, pm)
	}
	return out
}
