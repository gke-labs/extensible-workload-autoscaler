package cli

import (
	"fmt"
	"io"
	"maps"

	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/conn"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/format"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// SyncStatus summarizes how a Kubernetes ScalingPolicy CRD compares with the
// Policy held in xas-server.
type SyncStatus string

const (
	SyncSynced          SyncStatus = "Synced"
	SyncOutOfSync       SyncStatus = "OutOfSync"
	SyncMissingOnServer SyncStatus = "MissingOnServer"
	SyncServerOnly      SyncStatus = "ServerOnly"
	SyncUnknown         SyncStatus = "Unknown"
)

// PolicyView consolidates a Kubernetes ScalingPolicy CRD and xas-server Policy
// proto along with their computed sync status for JSON/YAML output.
type PolicyView struct {
	SyncStatus   SyncStatus           `json:"sync_status,omitempty"`
	SyncDiffs    []string             `json:"sync_diffs,omitempty"`
	CRD          *xasv1.ScalingPolicy `json:"crd,omitempty"`
	ServerPolicy *format.ProtoJSON    `json:"server_policy,omitempty"`
}

func isServerOnly(opts *rootOptions, serverOnly bool) bool {
	return serverOnly || opts.connOpts.Addr != ""
}

func openOptionalCRDClient(opts *rootOptions, serverOnly bool, errOut io.Writer) conn.CRDClient {
	if isServerOnly(opts, serverOnly) {
		return nil
	}
	client, err := opts.factory.OpenCRDClient(opts.connOpts)
	if err != nil {
		fmt.Fprintf(errOut, "Warning: unable to read ScalingPolicy CRDs (%v); showing xas-server state only\n", err)
		return nil
	}
	return client
}

// ComparePolicySync compares a Kubernetes ScalingPolicy CRD against the Policy
// held in xas-server, mirroring xas-controller's pushPolicy translation while
// ignoring downstream-enriched fields (selector, etag, recommender_metrics, and
// RecommenderDefinition.type).
func ComparePolicySync(crd *xasv1.ScalingPolicy, server *pb.Policy) (SyncStatus, []string) {
	switch {
	case crd == nil && server == nil:
		return SyncUnknown, nil
	case crd != nil && server == nil:
		return SyncMissingOnServer, []string{"policy present in Kubernetes but absent from xas-server"}
	case crd == nil && server != nil:
		return SyncServerOnly, []string{"policy present in xas-server but ScalingPolicy CRD not found in Kubernetes"}
	}

	var diffs []string

	// 1. ScaleTargetRef (matches controller pushPolicy split of apiVersion).
	crdGroup, crdVersion := policy.SplitAPIVersion(crd.Spec.ScaleTargetRef.APIVersion)
	wl := server.GetWorkload()
	if wl.GetGroup() != crdGroup || wl.GetVersion() != crdVersion ||
		wl.GetKind() != crd.Spec.ScaleTargetRef.Kind || wl.GetName() != crd.Spec.ScaleTargetRef.Name {
		diffs = append(diffs, fmt.Sprintf("scaleTargetRef: crd=%s server=%s",
			formatTargetRef(crdGroup, crdVersion, crd.Spec.ScaleTargetRef.Kind, crd.Spec.ScaleTargetRef.Name),
			formatTargetRef(wl.GetGroup(), wl.GetVersion(), wl.GetKind(), wl.GetName())))
	}

	// 2. Horizontal replica bounds (nil MinReplicas defaults to 1 when Horizontal is set).
	var wantMin, wantMax int32
	if crd.Spec.Horizontal != nil {
		if crd.Spec.Horizontal.MinReplicas != nil {
			wantMin = *crd.Spec.Horizontal.MinReplicas
		} else {
			wantMin = 1
		}
		wantMax = crd.Spec.Horizontal.MaxReplicas
	}
	if server.GetMinReplicas() != wantMin {
		diffs = append(diffs, fmt.Sprintf("minReplicas: crd=%d server=%d", wantMin, server.GetMinReplicas()))
	}
	if server.GetMaxReplicas() != wantMax {
		diffs = append(diffs, fmt.Sprintf("maxReplicas: crd=%d server=%d", wantMax, server.GetMaxReplicas()))
	}

	// 3. Scaling recommenders (ignore server-enriched Type).
	crdScaling := crd.Spec.Scaling
	srvScaling := server.GetScaling()
	if len(crdScaling) != len(srvScaling) {
		diffs = append(diffs, fmt.Sprintf("scaling: crd has %d recommenders, server has %d", len(crdScaling), len(srvScaling)))
	} else {
		for i, cs := range crdScaling {
			ss := srvScaling[i]
			if cs.Name != ss.GetName() || cs.Recommender != ss.GetRecommender() ||
				cs.Mode != ss.GetMode() || !maps.Equal(cs.Params, ss.GetParams()) {
				diffs = append(diffs, fmt.Sprintf("scaling[%d] (%s): spec differs between CRD and server", i, cs.Name))
			}
		}
	}

	// 4. Policy-wide metric definitions (ignore recommender_metrics).
	wantMetrics := policy.MetricsToProto(crd.Spec.Metrics)
	srvMetrics := server.GetMetrics()
	if len(wantMetrics) != len(srvMetrics) {
		diffs = append(diffs, fmt.Sprintf("metrics: crd has %d metrics, server has %d", len(wantMetrics), len(srvMetrics)))
	} else {
		for i, wm := range wantMetrics {
			if !proto.Equal(wm, srvMetrics[i]) {
				diffs = append(diffs, fmt.Sprintf("metrics[%d] (%s): definition differs between CRD and server", i, wm.GetName()))
			}
		}
	}

	if len(diffs) > 0 {
		return SyncOutOfSync, diffs
	}
	return SyncSynced, nil
}

func formatTargetRef(group, version, kind, name string) string {
	apiVer := version
	if group != "" {
		apiVer = group + "/" + version
	}
	ref := fmt.Sprintf("%s/%s", kind, name)
	if apiVer != "" {
		return fmt.Sprintf("%s (%s)", ref, apiVer)
	}
	return ref
}
