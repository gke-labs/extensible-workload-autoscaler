package cli

import (
	"cmp"
	"context"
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
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/conn"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/format"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
)

func newGetCmd(opts *rootOptions) *cobra.Command {
	getCmd := &cobra.Command{
		Use:   "get",
		Short: "Display one or many xAS resources from xas-server",
		Example: `  # List ScalingPolicies with Kubernetes CRD vs xas-server sync status
  kubectl xas get policies -A

  # Inspect one policy (consolidated CRD + xas-server state)
  kubectl xas get policy web -n prod

  # Inspect active OOMKilled lifecycle events for a policy
  kubectl xas get events web -n prod

  # Inspect computed control metrics filtered by recommender and slice
  kubectl xas get metrics prod/web --recommender ppv --slice xas.dev/pod=web-0`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}

	getCmd.AddCommand(
		newGetPolicyCmd(opts),
		newGetWorkloadCmd(opts),
		newGetMetricsCmd(opts),
		newGetRecommendationCmd(opts),
		newGetEventsCmd(opts),
	)
	return getCmd
}

type policyRow struct {
	namespace string
	name      string
	crd       *xasv1.ScalingPolicy
	server    *pb.Policy
	sync      SyncStatus
	diffs     []string
}

func (r policyRow) view() PolicyView {
	v := PolicyView{
		SyncStatus: r.sync,
		SyncDiffs:  r.diffs,
		CRD:        r.crd,
	}
	if r.server != nil {
		pj := format.ProtoJSON{Msg: r.server}
		v.ServerPolicy = &pj
	}
	return v
}

func newGetPolicyCmd(opts *rootOptions) *cobra.Command {
	var (
		allNamespaces bool
		noHeaders     bool
		serverOnly    bool
	)

	cmd := &cobra.Command{
		Use:     "policy [name]",
		Aliases: []string{"policies", "pol", "sp"},
		Short:   "List ScalingPolicies or get one policy with CRD sync status",
		Example: `  # List policies in the current kubeconfig namespace
  kubectl xas get policies

  # List all policies across namespaces with selectors, metrics, and sync diffs
  kubectl xas get policies -A -o wide

  # Get a single policy as consolidated JSON (CRD + xas-server + sync status)
  kubectl xas get policy web -n prod -o json

  # Query xas-server only without reading Kubernetes CRDs
  kubectl xas get policies -A --server-only`,
		Args: maxArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 1 && allNamespaces {
				return usageErrorf("cannot combine --all-namespaces with a policy name")
			}
			var targetID *pb.PolicyId
			if len(args) == 1 {
				var err error
				targetID, err = opts.resolvePolicyID(args[0])
				if err != nil {
					return err
				}
			}

			ctx, cancel := opts.unaryContext(cmd.Context())
			defer cancel()

			sess, err := opts.factory.DialGRPC(ctx, opts.connOpts)
			if err != nil {
				return err
			}
			defer func() { _ = sess.Close() }()

			crdClient := openOptionalCRDClient(opts, serverOnly, cmd.ErrOrStderr())

			if targetID != nil {
				return runGetSinglePolicy(ctx, cmd, opts, sess.GRPCClient, crdClient, targetID, serverOnly, noHeaders)
			}
			return runListPolicies(ctx, cmd, opts, sess.GRPCClient, crdClient, allNamespaces, serverOnly, noHeaders)
		},
	}

	cmd.Flags().BoolVarP(&allNamespaces, "all-namespaces", "A", false, "List policies across all namespaces")
	cmd.Flags().BoolVar(&noHeaders, "no-headers", false, "Don't print headers (default print headers)")
	cmd.Flags().BoolVar(&serverOnly, "server-only", false, "Read from xas-server only and skip Kubernetes ScalingPolicy CRD lookups")
	return cmd
}

func runGetSinglePolicy(
	ctx context.Context,
	cmd *cobra.Command,
	opts *rootOptions,
	grpcClient pb.XASServerClient,
	crdClient conn.CRDClient,
	id *pb.PolicyId,
	serverOnly bool,
	noHeaders bool,
) error {
	var (
		srvPol *pb.Policy
		srvErr error
		crdPol *xasv1.ScalingPolicy
		crdErr error
		wg     sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		srvPol, srvErr = grpcClient.GetPolicy(ctx, pb.GetPolicyRequest_builder{Id: id}.Build())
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

	if srvErr != nil && status.Code(srvErr) != codes.NotFound {
		return wrapGRPCError(srvErr, id)
	}
	if status.Code(srvErr) == codes.NotFound {
		srvPol = nil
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

	if srvPol == nil && crdPol == nil {
		return wrapGRPCError(status.Error(codes.NotFound, "policy not found"), id)
	}

	row := policyRow{
		namespace: id.GetNamespace(),
		name:      id.GetName(),
		crd:       crdPol,
		server:    srvPol,
		sync:      SyncUnknown,
	}
	if crdChecked {
		row.sync, row.diffs = ComparePolicySync(crdPol, srvPol)
	}

	if opts.output == format.JSON || opts.output == format.YAML {
		if isServerOnly(opts, serverOnly) {
			return format.WriteProto(cmd.OutOrStdout(), opts.output, srvPol)
		}
		return format.WriteStructured(cmd.OutOrStdout(), opts.output, row.view())
	}

	return writePolicyRows(cmd.OutOrStdout(), []policyRow{row}, opts.output == format.Wide, crdChecked, noHeaders)
}

func runListPolicies(
	ctx context.Context,
	cmd *cobra.Command,
	opts *rootOptions,
	grpcClient pb.XASServerClient,
	crdClient conn.CRDClient,
	allNamespaces bool,
	serverOnly bool,
	noHeaders bool,
) error {
	filterNS := ""
	if !allNamespaces {
		filterNS = opts.effectiveNamespace()
	}

	var (
		srvPolicies []*pb.Policy
		srvErr      error
		crdItems    []xasv1.ScalingPolicy
		crdErr      error
		wg          sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		srvPolicies, srvErr = listAllPolicies(ctx, grpcClient, opts.cluster)
	}()
	if crdClient != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			crdItems, crdErr = crdClient.ListScalingPolicies(ctx, filterNS)
		}()
	}
	wg.Wait()
	if err := cmd.Context().Err(); err != nil {
		return err
	}

	if srvErr != nil {
		return wrapGRPCError(srvErr, nil)
	}

	crdChecked := crdClient != nil
	if crdErr != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "Warning: unable to list ScalingPolicy CRDs (%v); showing xas-server state only\n", crdErr)
		crdItems = nil
		crdChecked = false
	}

	type nsName struct{ ns, name string }
	byKey := make(map[nsName]*policyRow)
	for _, p := range srvPolicies {
		ns := p.GetId().GetNamespace()
		if filterNS != "" && ns != filterNS {
			continue
		}
		key := nsName{ns: ns, name: p.GetId().GetName()}
		byKey[key] = &policyRow{namespace: key.ns, name: key.name, server: p, sync: SyncUnknown}
	}
	if crdChecked {
		for i := range crdItems {
			cp := crdItems[i]
			if filterNS != "" && cp.Namespace != filterNS {
				continue
			}
			key := nsName{ns: cp.Namespace, name: cp.Name}
			if existing, ok := byKey[key]; ok {
				existing.crd = &cp
			} else {
				byKey[key] = &policyRow{namespace: key.ns, name: key.name, crd: &cp}
			}
		}
	}

	rows := make([]policyRow, 0, len(byKey))
	for _, r := range byKey {
		if crdChecked {
			r.sync, r.diffs = ComparePolicySync(r.crd, r.server)
		}
		rows = append(rows, *r)
	}
	slices.SortFunc(rows, func(a, b policyRow) int {
		return cmp.Or(cmp.Compare(a.namespace, b.namespace), cmp.Compare(a.name, b.name))
	})

	if opts.output == format.JSON || opts.output == format.YAML {
		if isServerOnly(opts, serverOnly) {
			pols := make([]*pb.Policy, 0, len(rows))
			for _, r := range rows {
				if r.server != nil {
					pols = append(pols, r.server)
				}
			}
			return format.WriteStructured(cmd.OutOrStdout(), opts.output, format.ProtoSlice(pols))
		}
		views := make([]PolicyView, 0, len(rows))
		for _, r := range rows {
			views = append(views, r.view())
		}
		return format.WriteStructured(cmd.OutOrStdout(), opts.output, views)
	}

	if len(rows) == 0 {
		if filterNS != "" {
			fmt.Fprintf(cmd.ErrOrStderr(), "No policies found in namespace %q for cluster %q (try -A for all namespaces)\n", filterNS, opts.cluster)
		} else {
			fmt.Fprintf(cmd.ErrOrStderr(), "No policies found in cluster %q.\n", opts.cluster)
		}
		return nil
	}

	return writePolicyRows(cmd.OutOrStdout(), rows, opts.output == format.Wide, crdChecked, noHeaders)
}

func writePolicyRows(w io.Writer, rows []policyRow, wide, showSync, noHeaders bool) error {
	tw := format.NewTabWriter(w)
	if !noHeaders {
		switch {
		case showSync && wide:
			fmt.Fprintln(tw, "NAMESPACE\tNAME\tWORKLOAD\tREPLICAS\tRECOMMENDERS\tMETRICS\tSYNC\tSELECTOR\tETAG\tDIFFS")
		case showSync:
			fmt.Fprintln(tw, "NAMESPACE\tNAME\tWORKLOAD\tREPLICAS\tRECOMMENDERS\tMETRICS\tSYNC")
		case wide:
			fmt.Fprintln(tw, "NAMESPACE\tNAME\tWORKLOAD\tREPLICAS\tRECOMMENDERS\tMETRICS\tSELECTOR\tETAG")
		default:
			fmt.Fprintln(tw, "NAMESPACE\tNAME\tWORKLOAD\tREPLICAS\tRECOMMENDERS\tMETRICS")
		}
	}

	for _, r := range rows {
		wl, reps, recs, metricsSummary, sel, etag := summarizePolicyRow(r, wide)
		diffs := "-"
		if len(r.diffs) > 0 {
			diffs = strings.Join(r.diffs, "; ")
		}
		switch {
		case showSync && wide:
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				r.namespace, r.name, wl, reps, recs, metricsSummary, r.sync, sel, etag, diffs)
		case showSync:
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				r.namespace, r.name, wl, reps, recs, metricsSummary, r.sync)
		case wide:
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				r.namespace, r.name, wl, reps, recs, metricsSummary, sel, etag)
		default:
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
				r.namespace, r.name, wl, reps, recs, metricsSummary)
		}
	}
	return tw.Flush()
}

func summarizePolicyRow(r policyRow, wide bool) (wl, reps, recs, metricsSummary, sel, etag string) {
	if r.server != nil {
		p := r.server
		wl = formatWorkloadRef(p.GetWorkload())
		reps = formatReplicaBounds(p.GetMinReplicas(), p.GetMaxReplicas())
		recs = formatRecommenders(p.GetScaling())
		metricsSummary = formatPolicyMetricsCount(p, wide)
		sel = nonEmpty(p.GetSelector())
		etag = p.GetEtag()
		if len(etag) > 12 {
			etag = etag[:12]
		}
		etag = nonEmpty(etag)
		return wl, reps, recs, metricsSummary, sel, etag
	}
	if r.crd != nil {
		c := r.crd
		wl = nonEmpty(c.Spec.ScaleTargetRef.Kind)
		if c.Spec.ScaleTargetRef.Name != "" {
			wl = fmt.Sprintf("%s/%s", c.Spec.ScaleTargetRef.Kind, c.Spec.ScaleTargetRef.Name)
		}
		var minRep, maxRep int32
		if c.Spec.Horizontal != nil {
			if c.Spec.Horizontal.MinReplicas != nil {
				minRep = *c.Spec.Horizontal.MinReplicas
			} else {
				minRep = 1
			}
			maxRep = c.Spec.Horizontal.MaxReplicas
		}
		reps = formatReplicaBounds(minRep, maxRep)
		if len(c.Spec.Scaling) == 0 {
			recs = "-"
		} else {
			parts := make([]string, 0, len(c.Spec.Scaling))
			for _, s := range c.Spec.Scaling {
				if s.Recommender != "" {
					parts = append(parts, fmt.Sprintf("%s(%s)", s.Name, s.Recommender))
				} else {
					parts = append(parts, s.Name)
				}
			}
			recs = strings.Join(parts, ",")
		}
		if wide {
			if len(c.Spec.Metrics) == 0 {
				metricsSummary = "-"
			} else {
				names := make([]string, 0, len(c.Spec.Metrics))
				for _, m := range c.Spec.Metrics {
					names = append(names, m.Name)
				}
				metricsSummary = strings.Join(names, ",")
			}
		} else {
			metricsSummary = fmt.Sprintf("%d", len(c.Spec.Metrics))
		}
		return wl, reps, recs, metricsSummary, nonEmpty(c.Status.Selector), "-"
	}
	return "-", "-", "-", "0", "-", "-"
}

func formatWorkloadRef(ref *pb.WorkloadRef) string {
	if ref == nil || (ref.GetKind() == "" && ref.GetName() == "") {
		return "-"
	}
	if ref.GetKind() == "" {
		return ref.GetName()
	}
	return fmt.Sprintf("%s/%s", ref.GetKind(), ref.GetName())
}

func formatReplicaBounds(minRep, maxRep int32) string {
	if minRep == 0 && maxRep == 0 {
		return "-"
	}
	if maxRep == 0 {
		return fmt.Sprintf("%d..*", minRep)
	}
	return fmt.Sprintf("%d..%d", minRep, maxRep)
}

func formatRecommenders(defs []*pb.RecommenderDefinition) string {
	if len(defs) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(defs))
	for _, d := range defs {
		name := d.GetName()
		typ := d.GetType()
		if typ == "" {
			typ = d.GetRecommender()
		}
		if typ != "" {
			parts = append(parts, fmt.Sprintf("%s(%s)", name, typ))
		} else {
			parts = append(parts, name)
		}
	}
	return strings.Join(parts, ",")
}

func formatPolicyMetricsCount(p *pb.Policy, wide bool) string {
	total := len(p.GetMetrics())
	var names []string
	if wide {
		for _, m := range p.GetMetrics() {
			names = append(names, m.GetName())
		}
	}
	for _, owner := range slices.Sorted(maps.Keys(p.GetRecommenderMetrics())) {
		defs := p.GetRecommenderMetrics()[owner].GetDefinitions()
		total += len(defs)
		if wide {
			for _, m := range defs {
				names = append(names, owner+"/"+m.GetName())
			}
		}
	}
	if wide {
		if len(names) == 0 {
			return "-"
		}
		return strings.Join(names, ",")
	}
	return fmt.Sprintf("%d", total)
}

func newGetWorkloadCmd(opts *rootOptions) *cobra.Command {
	var noHeaders bool

	cmd := &cobra.Command{
		Use:     "workload <policy>",
		Aliases: []string{"workloads", "wl"},
		Short:   "Inspect the workload pods tracked by xas-server for a policy",
		Example: `  # Show pods, readiness, and container requests/limits
  kubectl xas get workload web -n prod

  # Include pod and node labels (useful for custom labelKey slicing)
  kubectl xas get workload prod/web -o wide`,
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

			wl, err := sess.GRPCClient.GetWorkload(ctx, pb.GetWorkloadRequest_builder{Id: id}.Build())
			if err != nil {
				return wrapGRPCError(err, id)
			}
			if opts.output == format.JSON || opts.output == format.YAML {
				return format.WriteProto(cmd.OutOrStdout(), opts.output, wl)
			}
			if len(wl.GetPods()) == 0 {
				fmt.Fprintf(cmd.ErrOrStderr(), "No pods synced for policy %s.\n", formatPolicyRef(id))
				return nil
			}

			tw := format.NewTabWriter(cmd.OutOrStdout())
			wide := opts.output == format.Wide
			if !noHeaders {
				if wide {
					fmt.Fprintln(tw, "POD\tREADY\tPHASE\tCONTAINER\tREQUESTS\tLIMITS\tLABELS")
				} else {
					fmt.Fprintln(tw, "POD\tREADY\tPHASE\tCONTAINER\tREQUESTS\tLIMITS")
				}
			}

			for _, p := range wl.GetPods() {
				ctrs := p.GetContainers()
				if len(ctrs) == 0 {
					writeWorkloadRow(tw, p, "<pod>", p.GetRequests(), p.GetLimits(), wide)
					continue
				}
				if len(p.GetRequests()) > 0 || len(p.GetLimits()) > 0 {
					writeWorkloadRow(tw, p, "<pod>", p.GetRequests(), p.GetLimits(), wide)
				}
				for _, c := range ctrs {
					writeWorkloadRow(tw, p, c.GetName(), c.GetRequests(), c.GetLimits(), wide)
				}
			}
			return tw.Flush()
		},
	}

	cmd.Flags().BoolVar(&noHeaders, "no-headers", false, "Don't print headers (default print headers)")
	return cmd
}

func writeWorkloadRow(w io.Writer, p *pb.PodState, container string, reqs, lims map[string]string, wide bool) {
	if wide {
		fmt.Fprintf(w, "%s\t%t\t%s\t%s\t%s\t%s\t%s\n",
			p.GetName(), p.GetIsReady(), nonEmpty(p.GetPhase()),
			container, format.StringMap(reqs), format.StringMap(lims),
			format.StringMap(p.GetLabels()))
		return
	}
	fmt.Fprintf(w, "%s\t%t\t%s\t%s\t%s\t%s\n",
		p.GetName(), p.GetIsReady(), nonEmpty(p.GetPhase()),
		container, format.StringMap(reqs), format.StringMap(lims))
}

func newGetMetricsCmd(opts *rootOptions) *cobra.Command {
	var (
		recommender string
		sliceFilter string
		noHeaders   bool
	)

	cmd := &cobra.Command{
		Use:     "metrics <policy>",
		Aliases: []string{"metric"},
		Short:   "Inspect computed ControlMetrics for a policy",
		Example: `  # Show all computed control metrics for a policy
  kubectl xas get metrics web -n prod

  # Filter to metrics owned by recommender "ppv" for one pod slice
  kubectl xas get metrics prod/web --recommender ppv --slice xas.dev/pod=web-0`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var sliceKey, sliceVal string
			if sliceFilter != "" {
				k, v, ok := strings.Cut(sliceFilter, "=")
				if !ok || k == "" || v == "" {
					return usageErrorf("invalid --slice %q (expected key=value)", sliceFilter)
				}
				sliceKey, sliceVal = k, v
			}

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

			cm, err := sess.GRPCClient.GetControlMetrics(ctx, pb.GetControlMetricsRequest_builder{Id: id}.Build())
			if err != nil {
				if status.Code(err) != codes.NotFound {
					return wrapGRPCError(err, id)
				}
				// xas-server returns NotFound both when a policy does not exist
				// and before its first control-metric calculation. Probe
				// GetPolicy to distinguish the two cases.
				if _, polErr := sess.GRPCClient.GetPolicy(ctx, pb.GetPolicyRequest_builder{Id: id}.Build()); polErr != nil {
					return wrapGRPCError(polErr, id)
				}
				if opts.output == format.JSON || opts.output == format.YAML {
					return format.WriteProto(cmd.OutOrStdout(), opts.output, nil)
				}
				fmt.Fprintf(cmd.ErrOrStderr(), "No control metrics calculated yet for policy %s.\n", formatPolicyRef(id))
				return nil
			}
			if opts.output == format.JSON || opts.output == format.YAML {
				return format.WriteProto(cmd.OutOrStdout(), opts.output, filterControlMetrics(cm, recommender, sliceKey, sliceVal))
			}

			rows := collectControlMetricRows(cm, recommender, sliceKey, sliceVal)
			if len(rows) == 0 {
				fmt.Fprintf(cmd.ErrOrStderr(), "No control metrics found for policy %s.\n", formatPolicyRef(id))
				return nil
			}
			if !noHeaders {
				age := "-"
				if cm.HasTimestamp() {
					age = format.Age(opts.factory.Clock.Now(), cm.GetTimestamp().AsTime())
				}
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Ready Replicas: %d  (updated %s ago)\n", cm.GetReadyReplicas(), age); err != nil {
					return err
				}
			}
			tw := format.NewTabWriter(cmd.OutOrStdout())
			if !noHeaders {
				fmt.Fprintln(tw, "OWNER\tMETRIC\tLABELS\tVALUE")
			}
			for _, r := range rows {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%g\n", r.owner, r.metric, r.labels, r.value)
			}
			return tw.Flush()
		},
	}

	cmd.Flags().StringVar(&recommender, "recommender", "", "Show only metrics owned by this recommender")
	cmd.Flags().StringVar(&sliceFilter, "slice", "", "Filter labeled metrics by key=value (e.g. xas.dev/pod=web-0)")
	cmd.Flags().BoolVar(&noHeaders, "no-headers", false, "Don't print headers (default print headers)")
	return cmd
}

func filterControlMetrics(cm *pb.GetControlMetricsResponse, ownerFilter, sliceKey, sliceVal string) *pb.GetControlMetricsResponse {
	if cm == nil || (ownerFilter == "" && sliceKey == "") {
		return cm
	}
	out := proto.CloneOf(cm)
	filterOne := func(m *pb.ControlMetrics) *pb.ControlMetrics {
		if m == nil || sliceKey == "" {
			return m
		}
		var matched []*pb.LabelledControlMetrics
		for _, lm := range m.GetLabelledMetrics() {
			if hasMetricLabel(lm.GetLabels(), sliceKey, sliceVal) {
				matched = append(matched, lm)
			}
		}
		return pb.ControlMetrics_builder{
			LabelledMetrics: matched,
		}.Build()
	}

	if ownerFilter != "" {
		out.ClearControlMetrics()
		filteredRecs := make(map[string]*pb.ControlMetrics)
		if rcm, ok := out.GetRecommenderControlMetrics()[ownerFilter]; ok {
			filteredRecs[ownerFilter] = filterOne(rcm)
		}
		out.SetRecommenderControlMetrics(filteredRecs)
		return out
	}

	if out.HasControlMetrics() {
		out.SetControlMetrics(filterOne(out.GetControlMetrics()))
	}
	if len(out.GetRecommenderControlMetrics()) > 0 {
		filteredRecs := make(map[string]*pb.ControlMetrics, len(out.GetRecommenderControlMetrics()))
		for owner, rcm := range out.GetRecommenderControlMetrics() {
			filteredRecs[owner] = filterOne(rcm)
		}
		out.SetRecommenderControlMetrics(filteredRecs)
	}
	return out
}

type controlMetricRow struct {
	owner  string
	metric string
	labels string
	value  float64
}

type legacyMetricKey struct {
	metric    string
	pod       string
	container string
}

func legacyKeyForLabelled(lm *pb.LabelledControlMetrics) (legacyMetricKey, bool) {
	labels := lm.GetLabels()
	if len(labels) == 0 || len(labels) > 2 {
		return legacyMetricKey{}, false
	}
	var pod, ctr string
	for _, l := range labels {
		switch l.GetKey() {
		case label.Pod:
			pod = l.GetValue()
		case label.Container:
			ctr = l.GetValue()
		default:
			return legacyMetricKey{}, false
		}
	}
	if len(labels) == 1 && (pod != "" || ctr != "") {
		return legacyMetricKey{metric: lm.GetName(), pod: pod, container: ctr}, true
	}
	if len(labels) == 2 && pod != "" && ctr != "" {
		return legacyMetricKey{metric: lm.GetName(), pod: pod, container: ctr}, true
	}
	return legacyMetricKey{}, false
}

func collectControlMetricRows(cm *pb.GetControlMetricsResponse, ownerFilter, sliceKey, sliceVal string) []controlMetricRow {
	var rows []controlMetricRow
	appendCM := func(owner string, m *pb.ControlMetrics) {
		if m == nil {
			return
		}
		if ownerFilter != "" && owner != ownerFilter {
			return
		}
		// xas-server populates both LabelledMetrics and the legacy Pod/Container/
		// PodContainer maps for 1- and 2-label series. Emit LabelledMetrics first
		// and skip any legacy entry already covered so series are not duplicated.
		var seenLegacy map[legacyMetricKey]struct{}
		for _, lm := range m.GetLabelledMetrics() {
			if lk, ok := legacyKeyForLabelled(lm); ok {
				if seenLegacy == nil {
					seenLegacy = make(map[legacyMetricKey]struct{})
				}
				seenLegacy[lk] = struct{}{}
			}
			if sliceKey != "" && !hasMetricLabel(lm.GetLabels(), sliceKey, sliceVal) {
				continue
			}
			rows = append(rows, controlMetricRow{
				owner:  owner,
				metric: lm.GetName(),
				labels: format.MetricLabels(lm.GetLabels()),
				value:  lm.GetValue(),
			})
		}

		if sliceKey == "" {
			for _, name := range slices.Sorted(maps.Keys(m.GetValues())) {
				rows = append(rows, controlMetricRow{
					owner:  owner,
					metric: name,
					labels: "-",
					value:  m.GetValues()[name],
				})
			}
			for _, pod := range slices.Sorted(maps.Keys(m.GetPodMetrics())) {
				pm := m.GetPodMetrics()[pod]
				for _, name := range slices.Sorted(maps.Keys(pm.GetValues())) {
					if _, dup := seenLegacy[legacyMetricKey{metric: name, pod: pod}]; dup {
						continue
					}
					rows = append(rows, controlMetricRow{
						owner:  owner,
						metric: name,
						labels: "pod=" + pod,
						value:  pm.GetValues()[name],
					})
				}
			}
			for _, pod := range slices.Sorted(maps.Keys(m.GetPodContainerMetrics())) {
				pcm := m.GetPodContainerMetrics()[pod]
				for _, ctr := range slices.Sorted(maps.Keys(pcm.GetContainerMetrics())) {
					mv := pcm.GetContainerMetrics()[ctr]
					for _, name := range slices.Sorted(maps.Keys(mv.GetValues())) {
						if _, dup := seenLegacy[legacyMetricKey{metric: name, pod: pod, container: ctr}]; dup {
							continue
						}
						rows = append(rows, controlMetricRow{
							owner:  owner,
							metric: name,
							labels: fmt.Sprintf("container=%s,pod=%s", ctr, pod),
							value:  mv.GetValues()[name],
						})
					}
				}
			}
			if ccm := m.GetContainerMetrics(); ccm != nil {
				for _, ctr := range slices.Sorted(maps.Keys(ccm.GetContainerMetrics())) {
					mv := ccm.GetContainerMetrics()[ctr]
					for _, name := range slices.Sorted(maps.Keys(mv.GetValues())) {
						if _, dup := seenLegacy[legacyMetricKey{metric: name, container: ctr}]; dup {
							continue
						}
						rows = append(rows, controlMetricRow{
							owner:  owner,
							metric: name,
							labels: "container=" + ctr,
							value:  mv.GetValues()[name],
						})
					}
				}
			}
		}
	}

	if ownerFilter == "" {
		appendCM("<policy>", cm.GetControlMetrics())
	}
	for _, owner := range slices.Sorted(maps.Keys(cm.GetRecommenderControlMetrics())) {
		appendCM(owner, cm.GetRecommenderControlMetrics()[owner])
	}

	slices.SortFunc(rows, func(a, b controlMetricRow) int {
		return cmp.Or(
			cmp.Compare(a.owner, b.owner),
			cmp.Compare(a.metric, b.metric),
			cmp.Compare(a.labels, b.labels),
		)
	})
	return rows
}

func hasMetricLabel(labels []*pb.MetricLabel, k, v string) bool {
	for _, l := range labels {
		if l.GetKey() == k && l.GetValue() == v {
			return true
		}
	}
	return false
}

func newGetRecommendationCmd(opts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:     "recommendation <policy>",
		Aliases: []string{"recommendations", "rec", "recs"},
		Short:   "Inspect the arbitrated recommendation and explanations for a policy",
		Example: `  # Inspect the arbitrated recommendation and recommender explanations
  kubectl xas get recommendation web -n prod

  # Output raw recommendation proto as YAML
  kubectl xas get rec prod/web -o yaml`,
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

			rec, err := sess.GRPCClient.GetArbitratedRecommendation(ctx, pb.GetArbitratedRecommendationRequest_builder{Id: id}.Build())
			if err != nil {
				return wrapGRPCError(err, id)
			}
			if opts.output == format.JSON || opts.output == format.YAML {
				return format.WriteProto(cmd.OutOrStdout(), opts.output, rec)
			}

			return writeRecommendationBody(cmd.OutOrStdout(), rec, opts.factory.Clock.Now())
		},
	}
}

func writeRecommendationBody(w io.Writer, arb *pb.ArbitratedRecommendation, now time.Time) error {
	rec := arb.GetRecommendation()
	tw := format.NewTabWriter(w)
	wroteField := false
	if rec != nil {
		if rec.HasReplicas() || rec.GetReplicas() > 0 {
			fmt.Fprintf(tw, "Replicas:\t%d\n", rec.GetReplicas())
			wroteField = true
		}
		if len(rec.GetWorkloadResources()) > 0 {
			fmt.Fprintf(tw, "Workload Resources:\t%s\n", format.ContainerResources(rec.GetWorkloadResources()))
			wroteField = true
		}
		if len(rec.GetLabelledContainerResources()) > 0 {
			fmt.Fprintf(tw, "Labelled Resources:\t%s\n", format.LabelledResources(rec.GetLabelledContainerResources()))
			wroteField = true
		}
		if len(rec.GetPodContainerResources()) > 0 {
			var parts []string
			for _, p := range rec.GetPodContainerResources() {
				parts = append(parts, fmt.Sprintf("[%s] %s", p.GetPodName(), format.ContainerResources([]*pb.ContainerResource{p.GetContainerResources()})))
			}
			fmt.Fprintf(tw, "Pod Resources:\t%s\n", strings.Join(parts, "; "))
			wroteField = true
		}
		if rec.GetMessage() != "" {
			fmt.Fprintf(tw, "Message:\t%s\n", rec.GetMessage())
			wroteField = true
		}
	}
	if !wroteField {
		fmt.Fprintln(tw, "Recommendation:\t<none>")
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	if len(arb.GetMetricStatuses()) > 0 {
		if _, err := fmt.Fprintln(w, "Metric Statuses:"); err != nil {
			return err
		}
		mtw := format.NewTabWriter(w)
		fmt.Fprintln(mtw, "  METRIC\tVALUE\tAGE\tERROR")
		for _, ms := range arb.GetMetricStatuses() {
			age := "-"
			if ms.HasTimestamp() {
				age = format.Age(now, ms.GetTimestamp().AsTime())
			}
			val := fmt.Sprintf("%g", ms.GetValue())
			if ms.GetError() != "" && ms.GetValue() == 0 {
				val = "-"
			}
			fmt.Fprintf(mtw, "  %s\t%s\t%s\t%s\n", ms.GetName(), val, age, nonEmpty(ms.GetError()))
		}
		if err := mtw.Flush(); err != nil {
			return err
		}
	}

	if len(arb.GetExplanation()) > 0 {
		if _, err := fmt.Fprintln(w, "Explanations:"); err != nil {
			return err
		}
		etw := format.NewTabWriter(w)
		fmt.Fprintln(etw, "  RECOMMENDER\tTYPE\tMODE\tUPDATED\tRECOMMENDATION\tMESSAGE")
		for _, ex := range arb.GetExplanation() {
			age := "-"
			if ex.HasLastUpdated() {
				age = format.Age(now, ex.GetLastUpdated().AsTime())
			}
			fmt.Fprintf(etw, "  %s\t%s\t%s\t%s\t%s\t%s\n",
				ex.GetName(), nonEmpty(ex.GetType()), recommenderMode(ex.GetMode()),
				age, format.RecommenderStatusSummary(ex), nonEmpty(ex.GetMessage()))
		}
		if err := etw.Flush(); err != nil {
			return err
		}
	}
	return nil
}

type eventsEnvelope struct {
	EventRetention string             `json:"event_retention,omitempty"`
	Events         []format.ProtoJSON `json:"events"`
}

func newGetEventsCmd(opts *rootOptions) *cobra.Command {
	var (
		podFilter       string
		containerFilter string
		limit           int
		noHeaders       bool
	)

	cmd := &cobra.Command{
		Use:     "events <policy>",
		Aliases: []string{"event", "ev"},
		Short:   "List active coalesced pod lifecycle events for a policy",
		Example: `  # List active OOMKilled events for a policy
  kubectl xas get events web -n prod

  # Show full event IDs, pod UIDs, and memory requests
  kubectl xas get events prod/web -o wide

  # Filter to one pod and container
  kubectl xas get events prod/web --pod web-0 --container app`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if limit < 0 {
				return usageErrorf("--limit must be >= 0, got %d", limit)
			}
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

			fetchLimit := limit
			if podFilter != "" || containerFilter != "" {
				fetchLimit = 0
			}
			events, retention, err := listAllEvents(ctx, sess.GRPCClient, id, fetchLimit)
			if err != nil {
				return wrapGRPCError(err, id)
			}

			if podFilter != "" || containerFilter != "" {
				filtered := make([]*pb.PodEvent, 0, len(events))
				for _, ev := range events {
					if podFilter != "" && ev.GetPodName() != podFilter {
						continue
					}
					if containerFilter != "" && ev.GetOomKilled().GetContainerName() != containerFilter {
						continue
					}
					filtered = append(filtered, ev)
					if limit > 0 && len(filtered) >= limit {
						break
					}
				}
				events = filtered
			}

			if opts.output == format.JSON || opts.output == format.YAML {
				env := eventsEnvelope{
					Events: format.ProtoSlice(events),
				}
				if retention > 0 {
					env.EventRetention = retention.String()
				}
				return format.WriteStructured(cmd.OutOrStdout(), opts.output, env)
			}

			if len(events) == 0 {
				if retention > 0 {
					fmt.Fprintf(cmd.ErrOrStderr(), "No active lifecycle events for policy %s (retention: %s).\n", formatPolicyRef(id), format.Duration(retention))
				} else {
					fmt.Fprintf(cmd.ErrOrStderr(), "No active lifecycle events for policy %s.\n", formatPolicyRef(id))
				}
				return nil
			}
			if !noHeaders && retention > 0 {
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Event Retention: %s\n", format.Duration(retention)); err != nil {
					return err
				}
			}
			return writeEventsTableWithHeader(cmd.OutOrStdout(), events, opts.factory.Clock.Now(), opts.output == format.Wide, "", !noHeaders)
		},
	}

	cmd.Flags().StringVar(&podFilter, "pod", "", "Filter events by pod name")
	cmd.Flags().StringVar(&containerFilter, "container", "", "Filter events by container name")
	cmd.Flags().IntVar(&limit, "limit", 0, "Maximum number of events to return (0 = all)")
	cmd.Flags().BoolVar(&noHeaders, "no-headers", false, "Don't print headers (default print headers)")
	return cmd
}

func writeEventsTable(w io.Writer, events []*pb.PodEvent, now time.Time, wide bool, indent string) error {
	return writeEventsTableWithHeader(w, events, now, wide, indent, true /* showHeader */)
}

func recommenderMode(mode string) string {
	if mode == "" {
		return "Active"
	}
	return mode
}

func writeEventsTableWithHeader(w io.Writer, events []*pb.PodEvent, now time.Time, wide bool, indent string, showHeader bool) error {
	tw := format.NewTabWriter(w)
	if showHeader {
		if wide {
			fmt.Fprintf(tw, "%sAGE\tTYPE\tPOD\tCONTAINER\tNODE\tCTR LIMIT\tPOD LIMIT\tCTR REQ\tPOD REQ\tUSAGE\tEXIT\tPOD UID\tID\n", indent)
		} else {
			fmt.Fprintf(tw, "%sAGE\tTYPE\tPOD\tCONTAINER\tNODE\tCTR LIMIT\tPOD LIMIT\tUSAGE\tEXIT\n", indent)
		}
	}
	for _, ev := range events {
		age := "-"
		if ev.HasTimestamp() {
			age = format.Age(now, ev.GetTimestamp().AsTime())
		}
		evType := "Unknown"
		ctr := "-"
		var ctrLim, podLim, ctrReq, podReq, usage int64
		exitStr := "-"
		if ev.HasOomKilled() {
			oom := ev.GetOomKilled()
			evType = "OOMKilled"
			ctr = nonEmpty(oom.GetContainerName())
			ctrLim = oom.GetContainerMemoryLimitBytes()
			podLim = oom.GetPodMemoryLimitBytes()
			ctrReq = oom.GetContainerMemoryRequestBytes()
			podReq = oom.GetPodMemoryRequestBytes()
			usage = oom.GetMemoryUsageBytes()
			if oom.GetExitCode() != 0 {
				exitStr = fmt.Sprintf("%d", oom.GetExitCode())
			}
		}
		if wide {
			fmt.Fprintf(tw, "%s%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				indent, age, evType, ev.GetPodName(), ctr, nonEmpty(ev.GetNodeName()),
				format.Bytes(ctrLim), format.Bytes(podLim), format.Bytes(ctrReq), format.Bytes(podReq),
				format.Bytes(usage), exitStr, nonEmpty(ev.GetPodUid()), ev.GetId())
		} else {
			fmt.Fprintf(tw, "%s%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				indent, age, evType, ev.GetPodName(), ctr, nonEmpty(ev.GetNodeName()),
				format.Bytes(ctrLim), format.Bytes(podLim), format.Bytes(usage), exitStr)
		}
	}
	return tw.Flush()
}
