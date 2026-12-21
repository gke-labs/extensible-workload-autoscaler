package cli

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/format"
)

const defaultDescribePodLimit = 20

type describeEnvelope struct {
	SyncStatus     SyncStatus           `json:"sync_status,omitempty"`
	SyncDiffs      []string             `json:"sync_diffs,omitempty"`
	CRD            *xasv1.ScalingPolicy `json:"crd,omitempty"`
	Policy         *format.ProtoJSON    `json:"policy,omitempty"`
	Workload       *format.ProtoJSON    `json:"workload,omitempty"`
	ControlMetrics *format.ProtoJSON    `json:"control_metrics,omitempty"`
	Recommendation *format.ProtoJSON    `json:"recommendation,omitempty"`
	EventRetention string               `json:"event_retention,omitempty"`
	Events         []format.ProtoJSON   `json:"events"`
}

func newDescribeCmd(opts *rootOptions) *cobra.Command {
	descCmd := &cobra.Command{
		Use:   "describe",
		Short: "Show detailed consolidated state for an xAS resource",
		Example: `  # Full diagnosis of a ScalingPolicy (CRD + xas-server)
  kubectl xas describe policy web -n prod

  # Namespace/name shorthand showing all pods without truncation
  kubectl xas describe policy prod/web --all-pods`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}

	descCmd.AddCommand(newDescribePolicyCmd(opts))
	return descCmd
}

func newDescribePolicyCmd(opts *rootOptions) *cobra.Command {
	var (
		allPods    bool
		serverOnly bool
	)

	cmd := &cobra.Command{
		Use:     "policy <name>",
		Aliases: []string{"policies", "pol", "sp"},
		Short:   "Show full consolidated CRD and xas-server state for a ScalingPolicy",
		Long:    "Fetches the Kubernetes ScalingPolicy CRD (unless --server-only or --addr) alongside xas-server Policy, Workload, ControlMetrics, active Lifecycle Events, and ArbitratedRecommendation.",
		Example: `  # Diagnose a policy in namespace prod
  kubectl xas describe policy web -n prod

  # Namespace/name shorthand showing all pods without truncation
  kubectl xas describe policy prod/web --all-pods

  # Emit the combined snapshot as JSON for scripting
  kubectl xas describe policy prod/web -o json`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := opts.resolvePolicyID(args[0])
			if err != nil {
				return err
			}

			ctx, cancel := opts.unaryContext(cmd.Context())
			defer cancel()

			sess, err := opts.factory.DialGRPC(ctx, opts.connOpts)
			if err != nil {
				return err
			}
			defer func() { _ = sess.Close() }()

			crdClient := openOptionalCRDClient(opts, serverOnly, cmd.ErrOrStderr())

			var (
				crdPol    *xasv1.ScalingPolicy
				crdErr    error
				pol       *pb.Policy
				polErr    error
				wl        *pb.Workload
				wlErr     error
				cm        *pb.GetControlMetricsResponse
				cmErr     error
				rec       *pb.ArbitratedRecommendation
				recErr    error
				events    []*pb.PodEvent
				retention time.Duration
				evErr     error
			)

			var wg sync.WaitGroup
			wg.Add(5)
			go func() {
				defer wg.Done()
				pol, polErr = sess.GRPCClient.GetPolicy(ctx, pb.GetPolicyRequest_builder{Id: id}.Build())
			}()
			go func() {
				defer wg.Done()
				wl, wlErr = sess.GRPCClient.GetWorkload(ctx, pb.GetWorkloadRequest_builder{Id: id}.Build())
			}()
			go func() {
				defer wg.Done()
				cm, cmErr = sess.GRPCClient.GetControlMetrics(ctx, pb.GetControlMetricsRequest_builder{Id: id}.Build())
			}()
			go func() {
				defer wg.Done()
				rec, recErr = sess.GRPCClient.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())
			}()
			go func() {
				defer wg.Done()
				events, retention, evErr = listAllEvents(ctx, sess.GRPCClient, id, 0)
			}()
			if crdClient != nil {
				wg.Add(1)
				go func() {
					defer wg.Done()
					crdPol, crdErr = crdClient.GetScalingPolicy(ctx, id.GetNamespace(), id.GetName())
				}()
			}
			wg.Wait()
			if err := cmd.Context().Err(); err != nil {
				return err
			}

			if polErr != nil && status.Code(polErr) != codes.NotFound {
				return wrapGRPCError(polErr, id)
			}
			if status.Code(polErr) == codes.NotFound {
				pol = nil
			}
			for _, optErr := range []error{wlErr, cmErr, recErr, evErr} {
				if optErr != nil && status.Code(optErr) != codes.NotFound {
					return wrapGRPCError(optErr, id)
				}
			}

			crdChecked := crdClient != nil
			if crdErr != nil {
				if apierrors.IsNotFound(crdErr) {
					crdPol = nil
				} else {
					fmt.Fprintf(cmd.ErrOrStderr(), "Warning: unable to read ScalingPolicy CRD %s/%s (%v); showing xas-server state only\n",
						id.GetNamespace(), id.GetName(), crdErr)
					crdPol = nil
					crdChecked = false
				}
			}

			if pol == nil && crdPol == nil {
				return wrapGRPCError(status.Error(codes.NotFound, "policy not found"), id)
			}

			var syncStatus SyncStatus
			var syncDiffs []string
			if crdChecked {
				syncStatus, syncDiffs = ComparePolicySync(crdPol, pol)
			} else if !isServerOnly(opts, serverOnly) {
				syncStatus = SyncUnknown
			}

			if opts.output == format.JSON || opts.output == format.YAML {
				env := describeEnvelope{
					SyncStatus: syncStatus,
					SyncDiffs:  syncDiffs,
					CRD:        crdPol,
					Events:     format.ProtoSlice(events),
				}
				if pol != nil {
					env.Policy = &format.ProtoJSON{Msg: pol}
				}
				if wlErr == nil && wl != nil {
					env.Workload = &format.ProtoJSON{Msg: wl}
				}
				if cmErr == nil && cm != nil {
					env.ControlMetrics = &format.ProtoJSON{Msg: cm}
				}
				if recErr == nil && rec != nil {
					env.Recommendation = &format.ProtoJSON{Msg: rec}
				}
				if retention > 0 {
					env.EventRetention = retention.String()
				}
				return format.WriteStructured(cmd.OutOrStdout(), opts.output, env)
			}

			now := opts.factory.Clock.Now()
			out := cmd.OutOrStdout()
			if crdChecked {
				if err := renderSyncAndCRDSection(out, crdPol, rec, syncStatus, syncDiffs, now); err != nil {
					return err
				}
			}
			if err := renderPolicySection(out, pol, crdChecked); err != nil {
				return err
			}
			if err := renderWorkloadSection(out, wl, allPods); err != nil {
				return err
			}
			if err := renderControlMetricsSection(out, cm, now); err != nil {
				return err
			}
			if err := renderEventsSection(out, events, retention, now, opts.output == format.Wide); err != nil {
				return err
			}
			return renderRecommendationSection(out, rec, now)
		},
	}

	cmd.Flags().BoolVar(&allPods, "all-pods", false, "Show all pods in the Workload section without truncation")
	cmd.Flags().BoolVar(&serverOnly, "server-only", false, "Read from xas-server only and skip Kubernetes ScalingPolicy CRD lookup")
	return cmd
}

func renderSyncAndCRDSection(
	w io.Writer,
	crd *xasv1.ScalingPolicy,
	rec *pb.ArbitratedRecommendation,
	syncStatus SyncStatus,
	syncDiffs []string,
	now time.Time,
) error {
	if _, err := fmt.Fprintln(w, "=== Kubernetes CRD & Sync ==="); err != nil {
		return err
	}
	tw := format.NewTabWriter(w)
	fmt.Fprintf(tw, "Sync Status:\t%s\n", syncStatus)
	for _, d := range syncDiffs {
		fmt.Fprintf(tw, "  Diff:\t%s\n", d)
	}
	if crd != nil {
		fmt.Fprintf(tw, "Generation:\t%d\n", crd.Generation)
		if !crd.CreationTimestamp.IsZero() {
			fmt.Fprintf(tw, "Age:\t%s\n", format.Age(now, crd.CreationTimestamp.Time))
		}
		if crd.Spec.Vertical != nil && crd.Spec.Vertical.ActuationPolicy != nil && crd.Spec.Vertical.ActuationPolicy.InPlaceFallback != "" {
			fmt.Fprintf(tw, "In-Place Fallback:\t%s\n", crd.Spec.Vertical.ActuationPolicy.InPlaceFallback)
		}
		fmt.Fprintf(tw, "Status Replicas:\tcurrent=%d desired=%d\n", crd.Status.CurrentReplicas, crd.Status.DesiredReplicas)
		if crd.Status.LastUpdated != "" {
			fmt.Fprintf(tw, "Status Updated:\t%s\n", crd.Status.LastUpdated)
		}
		if arbRec := rec.GetRecommendation(); arbRec != nil && arbRec.HasReplicas() && arbRec.GetReplicas() != crd.Status.CurrentReplicas {
			fmt.Fprintf(tw, "Actuation Note:\tserver recommends %d replicas, CRD status currentReplicas=%d\n",
				arbRec.GetReplicas(), crd.Status.CurrentReplicas)
		}
	}
	return tw.Flush()
}

func renderPolicySection(w io.Writer, pol *pb.Policy, leadingNewline bool) error {
	if leadingNewline {
		if _, err := fmt.Fprintln(w, "\n=== xAS Server Policy ==="); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(w, "=== Policy ==="); err != nil {
			return err
		}
	}
	if pol == nil {
		_, err := fmt.Fprintln(w, "<not present on xas-server>")
		return err
	}

	id := pol.GetId()
	tw := format.NewTabWriter(w)
	fmt.Fprintf(tw, "ID:\t%s\n", formatPolicyRef(id))
	if pol.GetEtag() != "" {
		fmt.Fprintf(tw, "ETag:\t%s\n", pol.GetEtag())
	}
	wl := pol.GetWorkload()
	wlDesc := formatWorkloadRef(wl)
	if wl != nil && (wl.GetGroup() != "" || wl.GetVersion() != "") {
		apiVer := wl.GetVersion()
		if wl.GetGroup() != "" {
			apiVer = wl.GetGroup() + "/" + apiVer
		}
		wlDesc = fmt.Sprintf("%s (%s)", wlDesc, apiVer)
	}
	fmt.Fprintf(tw, "Workload:\t%s\n", wlDesc)
	fmt.Fprintf(tw, "Replicas:\t%s\n", formatReplicaBounds(pol.GetMinReplicas(), pol.GetMaxReplicas()))
	if pol.GetSelector() != "" {
		fmt.Fprintf(tw, "Selector:\t%s\n", pol.GetSelector())
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	if len(pol.GetScaling()) > 0 {
		if _, err := fmt.Fprintln(w, "Recommenders:"); err != nil {
			return err
		}
		rtw := format.NewTabWriter(w)
		fmt.Fprintln(rtw, "  NAME\tCLASS\tTYPE\tMODE\tPARAMS")
		for _, r := range pol.GetScaling() {
			fmt.Fprintf(rtw, "  %s\t%s\t%s\t%s\t%s\n",
				r.GetName(), nonEmpty(r.GetRecommender()), nonEmpty(r.GetType()), recommenderMode(r.GetMode()), format.StringMap(r.GetParams()))
		}
		if err := rtw.Flush(); err != nil {
			return err
		}
	}

	var allDefs []*pb.MetricDefinition
	allDefs = append(allDefs, pol.GetMetrics()...)
	for _, owner := range slices.Sorted(maps.Keys(pol.GetRecommenderMetrics())) {
		allDefs = append(allDefs, pol.GetRecommenderMetrics()[owner].GetDefinitions()...)
	}
	if len(allDefs) > 0 {
		if _, err := fmt.Fprintln(w, "Metrics:"); err != nil {
			return err
		}
		mtw := format.NewTabWriter(w)
		fmt.Fprintln(mtw, "  OWNER\tNAME\tPROVIDER\tSCOPE\tPARAMS")
		for _, m := range allDefs {
			owner := m.GetOwner()
			if owner == "" {
				owner = "<policy>"
			}
			fmt.Fprintf(mtw, "  %s\t%s\t%s\t%s\t%s\n",
				owner, m.GetName(), nonEmpty(m.GetProvider()), nonEmpty(m.GetScope()), format.StringMap(m.GetParams()))
		}
		if err := mtw.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func renderWorkloadSection(w io.Writer, wl *pb.Workload, allPods bool) error {
	if _, err := fmt.Fprintln(w, "\n=== Workload ==="); err != nil {
		return err
	}
	if wl == nil || len(wl.GetPods()) == 0 {
		_, err := fmt.Fprintln(w, "<no pods synced>")
		return err
	}
	pods := wl.GetPods()
	ready := 0
	for _, p := range pods {
		if p.GetIsReady() {
			ready++
		}
	}
	if _, err := fmt.Fprintf(w, "Pods: %d/%d Ready\n", ready, len(pods)); err != nil {
		return err
	}

	shown := pods
	if !allPods && len(pods) > defaultDescribePodLimit {
		shown = pods[:defaultDescribePodLimit]
	}
	tw := format.NewTabWriter(w)
	fmt.Fprintln(tw, "  POD\tREADY\tPHASE\tRESOURCES")
	for _, p := range shown {
		var parts []string
		if len(p.GetRequests()) > 0 || len(p.GetLimits()) > 0 {
			parts = append(parts, fmt.Sprintf("<pod>(req=%s lim=%s)", format.StringMap(p.GetRequests()), format.StringMap(p.GetLimits())))
		}
		for _, c := range p.GetContainers() {
			parts = append(parts, fmt.Sprintf("%s(req=%s lim=%s)", c.GetName(), format.StringMap(c.GetRequests()), format.StringMap(c.GetLimits())))
		}
		resStr := "-"
		if len(parts) > 0 {
			resStr = strings.Join(parts, ", ")
		}
		fmt.Fprintf(tw, "  %s\t%t\t%s\t%s\n",
			p.GetName(), p.GetIsReady(), nonEmpty(p.GetPhase()), resStr)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if len(shown) < len(pods) {
		_, err := fmt.Fprintf(w, "  ... %d more pods (pass --all-pods or run 'kubectl xas get workload')\n", len(pods)-len(shown))
		return err
	}
	return nil
}

func renderControlMetricsSection(w io.Writer, cm *pb.GetControlMetricsResponse, now time.Time) error {
	if _, err := fmt.Fprintln(w, "\n=== Control Metrics ==="); err != nil {
		return err
	}
	if cm == nil {
		_, err := fmt.Fprintln(w, "<no metrics calculated yet>")
		return err
	}
	age := "-"
	if cm.HasTimestamp() {
		age = format.Age(now, cm.GetTimestamp().AsTime())
	}
	if _, err := fmt.Fprintf(w, "Ready Replicas: %d  (updated %s ago)\n", cm.GetReadyReplicas(), age); err != nil {
		return err
	}
	rows := collectControlMetricRows(cm, "", "", "")
	if len(rows) == 0 {
		_, err := fmt.Fprintln(w, "<no metric values>")
		return err
	}
	tw := format.NewTabWriter(w)
	fmt.Fprintln(tw, "  OWNER\tMETRIC\tLABELS\tVALUE")
	for _, r := range rows {
		fmt.Fprintf(tw, "  %s\t%s\t%s\t%g\n", r.owner, r.metric, r.labels, r.value)
	}
	return tw.Flush()
}

func renderEventsSection(w io.Writer, events []*pb.PodEvent, retention time.Duration, now time.Time, wide bool) error {
	if retention > 0 {
		if _, err := fmt.Fprintf(w, "\n=== Active Lifecycle Events (retention: %s) ===\n", format.Duration(retention)); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(w, "\n=== Active Lifecycle Events ==="); err != nil {
			return err
		}
	}
	if len(events) == 0 {
		_, err := fmt.Fprintln(w, "<none>")
		return err
	}
	return writeEventsTable(w, events, now, wide, "  ")
}

func renderRecommendationSection(w io.Writer, rec *pb.ArbitratedRecommendation, now time.Time) error {
	if _, err := fmt.Fprintln(w, "\n=== Arbitrated Recommendation ==="); err != nil {
		return err
	}
	if rec == nil {
		_, err := fmt.Fprintln(w, "<no recommendation yet>")
		return err
	}
	return writeRecommendationBody(w, rec, now)
}

func nonEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
