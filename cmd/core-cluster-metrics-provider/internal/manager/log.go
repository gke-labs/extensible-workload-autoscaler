package manager

import (
	"context"
	"log/slog"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/scraper/scraperlog"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// ctxWithLogAttrs attaches policy, metric, and optional owner attributes to ctx
// so scraper and fetcher logs include full context.
func ctxWithLogAttrs(ctx context.Context, policyID policy.ID, metricName, owner string) context.Context {
	return scraperlog.WithAttrs(ctx, scraperLogAttrs(policyID, metricName, owner)...)
}

func scraperLogAttrs(policyID policy.ID, metricName, owner string) []slog.Attr {
	attrs := []slog.Attr{
		policyLogAttr(policyID),
		metricLogAttr(metricName),
	}
	if owner != "" {
		attrs = append(attrs, slog.String("owner", owner))
	}
	return attrs
}

func logArgs(policyID policy.ID, metricName, owner string, extra ...any) []any {
	attrs := scraperLogAttrs(policyID, metricName, owner)
	args := make([]any, 0, len(attrs)+len(extra))
	for _, a := range attrs {
		args = append(args, a)
	}
	return append(args, extra...)
}

func policyLogAttr(policyID policy.ID) slog.Attr {
	return slog.Group("policy",
		slog.String("cluster", policyID.Cluster),
		slog.String("namespace", policyID.Namespace),
		slog.String("name", policyID.Name),
	)
}

func metricLogAttr(name string) slog.Attr {
	return slog.String("metricName", name)
}
