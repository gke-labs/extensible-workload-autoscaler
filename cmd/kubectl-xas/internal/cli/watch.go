package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/wait"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/conn"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/format"
)

const (
	maxWatchMetricsTableItems = 6
)

var defaultWatchBackoff = wait.Backoff{
	Duration: 500 * time.Millisecond,
	Factor:   2.0,
	Cap:      15 * time.Second,
	Steps:    math.MaxInt32,
}

type nonRetryableError struct {
	err error
}

func (e nonRetryableError) Error() string { return e.err.Error() }
func (e nonRetryableError) Unwrap() error { return e.err }

type watchFilter struct {
	namespace string // Empty means all namespaces.
	name      string // Empty means all policies in namespace.
}

func (f watchFilter) matches(id *pb.PolicyId) bool {
	if f.namespace != "" && id.GetNamespace() != f.namespace {
		return false
	}
	if f.name != "" && id.GetName() != f.name {
		return false
	}
	return true
}

func newWatchCmd(opts *rootOptions) *cobra.Command {
	watchCmd := &cobra.Command{
		Use:   "watch",
		Short: "Stream live updates from xas-server watch RPCs",
		Example: `  # Stream lifecycle events in the current namespace
  kubectl xas watch events

  # Stream all lifecycle events across all namespaces
  kubectl xas watch events -A

  # Stream only live deltas for one policy as NDJSON
  kubectl xas watch events prod/web --no-initial -o json

  # Stream arbitrated recommendations for namespace prod
  kubectl xas watch recommendations -n prod`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}

	watchCmd.AddCommand(
		newWatchEventsCmd(opts),
		newWatchMetricsCmd(opts),
		newWatchRecommendationsCmd(opts),
	)
	return watchCmd
}

func resolveWatchFilter(opts *rootOptions, args []string, allNamespaces bool) (watchFilter, error) {
	if len(args) == 1 {
		if allNamespaces {
			return watchFilter{}, usageErrorf("cannot combine --all-namespaces with a policy name")
		}
		id, err := opts.resolvePolicyID(args[0])
		if err != nil {
			return watchFilter{}, err
		}
		return watchFilter{namespace: id.GetNamespace(), name: id.GetName()}, nil
	}
	if allNamespaces {
		return watchFilter{}, nil
	}
	return watchFilter{namespace: opts.effectiveNamespace()}, nil
}

func isPermanentGRPCError(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument,
		codes.NotFound,
		codes.PermissionDenied,
		codes.Unauthenticated,
		codes.FailedPrecondition,
		codes.Unimplemented:
		return true
	default:
		return false
	}
}

func dialWatchSession(ctx context.Context, opts *rootOptions) (*conn.Session, error) {
	dialCtx, dialCancel := opts.unaryContext(ctx)
	defer dialCancel()
	return opts.factory.DialGRPC(dialCtx, opts.connOpts)
}

func runWatchLoop(
	ctx context.Context,
	errOut io.Writer,
	noReconnect bool,
	streamOnce func(ctx context.Context) (receivedAny bool, err error),
) error {
	backoff := defaultWatchBackoff
	for {
		receivedAny, err := streamOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		var nre nonRetryableError
		if errors.As(err, &nre) {
			return nre.err
		}
		if noReconnect || isPermanentGRPCError(err) || errors.Is(err, conn.ErrKubeconfig) {
			return wrapGRPCError(err, nil)
		}
		if receivedAny {
			backoff = defaultWatchBackoff
		}
		delay := backoff.Step()
		fmt.Fprintf(errOut, "watch disconnected (%v); reconnecting in %s...\n", err, delay.Round(time.Millisecond))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func writeStreamMessage(w io.Writer, outputFormat string, msg proto.Message) error {
	var err error
	switch outputFormat {
	case format.JSON:
		err = format.WriteProtoLine(w, msg)
	case format.YAML:
		if _, err = fmt.Fprintln(w, "---"); err == nil {
			err = format.WriteProto(w, format.YAML, msg)
		}
	}
	if err != nil {
		return nonRetryableError{err: err}
	}
	return nil
}

func writeLine(w io.Writer, formatStr string, args ...any) error {
	if _, err := fmt.Fprintf(w, formatStr, args...); err != nil {
		return nonRetryableError{err: err}
	}
	return nil
}

func newWatchEventsCmd(opts *rootOptions) *cobra.Command {
	var (
		allNamespaces bool
		noInitial     bool
		noReconnect   bool
		noHeaders     bool
	)

	cmd := &cobra.Command{
		Use:   "events [policy]",
		Short: "Stream pod lifecycle events via WatchEvents",
		Example: `  # Watch pod lifecycle events in the current namespace
  kubectl xas watch events

  # Watch pod lifecycle events across all namespaces
  kubectl xas watch events -A

  # Watch only new events for prod/web as NDJSON
  kubectl xas watch events prod/web --no-initial -o json`,
		Args: maxArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			filter, err := resolveWatchFilter(opts, args, allNamespaces)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			out := cmd.OutOrStdout()
			errOut := cmd.ErrOrStderr()
			structured := opts.output == format.JSON || opts.output == format.YAML
			wide := opts.output == format.Wide
			headerPrinted := structured || noHeaders
			ensureHeader := func() error {
				if headerPrinted {
					return nil
				}
				if err := writeLine(out, "%-20s  %-7s  %-28s  %s\n", "TIME", "EVENT", "POLICY", "DETAILS"); err != nil {
					return err
				}
				headerPrinted = true
				return nil
			}

			return runWatchLoop(ctx, errOut, noReconnect, func(ctx context.Context) (bool, error) {
				// Re-dial with --timeout on each attempt so port-forward mode
				// recovers from hung upgrades or pod restarts automatically.
				sess, err := dialWatchSession(ctx, opts)
				if err != nil {
					return false, err
				}
				defer func() { _ = sess.Close() }()

				stream, err := sess.GRPCClient.WatchEvents(ctx, pb.WatchEventsRequest_builder{
					ClusterName: new(opts.cluster),
				}.Build())
				if err != nil {
					return false, err
				}

				receivedAny := false
				synced := false
				for {
					msg, err := stream.Recv()
					if err != nil {
						return receivedAny, err
					}
					receivedAny = true

					switch msg.WhichEvent() {
					case pb.WatchEventsResponse_Synced_case:
						synced = true
						if structured {
							if !noInitial {
								if err := writeStreamMessage(out, opts.output, msg); err != nil {
									return receivedAny, err
								}
							}
							continue
						}
						if noHeaders {
							continue
						}
						if err := ensureHeader(); err != nil {
							return receivedAny, err
						}
						if d := msg.GetEventRetention().AsDuration(); msg.HasEventRetention() && d > 0 {
							if err := writeLine(out, "--- synced (retention: %s) ---\n", format.Duration(d)); err != nil {
								return receivedAny, err
							}
						} else {
							if err := writeLine(out, "--- synced ---\n"); err != nil {
								return receivedAny, err
							}
						}
					case pb.WatchEventsResponse_Added_case:
						if !synced && noInitial {
							continue
						}
						added := msg.GetAdded()
						if !filter.matches(added.GetId()) {
							continue
						}
						if structured {
							if err := writeStreamMessage(out, opts.output, msg); err != nil {
								return receivedAny, err
							}
							continue
						}
						if len(added.GetEvents()) > 0 {
							if err := ensureHeader(); err != nil {
								return receivedAny, err
							}
						}
						action := "ADDED"
						if !synced {
							action = "INIT"
						}
						polRef := fmt.Sprintf("%s/%s", added.GetId().GetNamespace(), added.GetId().GetName())
						for _, ev := range added.GetEvents() {
							ts := opts.factory.Clock.Now().UTC().Format(time.RFC3339)
							if ev.HasTimestamp() {
								ts = ev.GetTimestamp().AsTime().UTC().Format(time.RFC3339)
							}
							if err := writeLine(out, "%-20s  %-7s  %-28s  %s\n", ts, action, polRef, summarizePodEvent(ev, wide)); err != nil {
								return receivedAny, err
							}
						}
					case pb.WatchEventsResponse_PolicyDeleted_case:
						delID := msg.GetPolicyDeleted()
						if !filter.matches(delID) {
							continue
						}
						if structured {
							if err := writeStreamMessage(out, opts.output, msg); err != nil {
								return receivedAny, err
							}
							continue
						}
						if err := ensureHeader(); err != nil {
							return receivedAny, err
						}
						ts := opts.factory.Clock.Now().UTC().Format(time.RFC3339)
						polRef := fmt.Sprintf("%s/%s", delID.GetNamespace(), delID.GetName())
						if err := writeLine(out, "%-20s  %-7s  %-28s  -\n", ts, "DELETED", polRef); err != nil {
							return receivedAny, err
						}
					case pb.WatchEventsResponse_Event_not_set_case:
						if !msg.HasEventRetention() {
							continue
						}
						if structured {
							if err := writeStreamMessage(out, opts.output, msg); err != nil {
								return receivedAny, err
							}
							continue
						}
						if noHeaders {
							continue
						}
						if d := msg.GetEventRetention().AsDuration(); d > 0 {
							if err := ensureHeader(); err != nil {
								return receivedAny, err
							}
							if err := writeLine(out, "--- retention updated: %s ---\n", format.Duration(d)); err != nil {
								return receivedAny, err
							}
						}
					}
				}
			})
		},
	}

	cmd.Flags().BoolVarP(&allNamespaces, "all-namespaces", "A", false, "Watch events across all namespaces")
	cmd.Flags().BoolVar(&noInitial, "no-initial", false, "Skip initial snapshot events and print only live deltas after Synced")
	cmd.Flags().BoolVar(&noReconnect, "no-reconnect", false, "Exit immediately on stream disconnect instead of reconnecting")
	cmd.Flags().BoolVar(&noHeaders, "no-headers", false, "Don't print headers (default print headers)")
	return cmd
}

func summarizePodEvent(ev *pb.PodEvent, wide bool) string {
	if ev.HasOomKilled() {
		oom := ev.GetOomKilled()
		if wide {
			return fmt.Sprintf("OOMKilled pod=%s container=%s node=%s ctr_limit=%s pod_limit=%s ctr_req=%s pod_req=%s usage=%s exit=%d pod_uid=%s id=%s",
				ev.GetPodName(), oom.GetContainerName(), nonEmpty(ev.GetNodeName()),
				format.Bytes(oom.GetContainerMemoryLimitBytes()),
				format.Bytes(oom.GetPodMemoryLimitBytes()),
				format.Bytes(oom.GetContainerMemoryRequestBytes()),
				format.Bytes(oom.GetPodMemoryRequestBytes()),
				format.Bytes(oom.GetMemoryUsageBytes()),
				oom.GetExitCode(),
				nonEmpty(ev.GetPodUid()),
				nonEmpty(ev.GetId()))
		}
		return fmt.Sprintf("OOMKilled pod=%s container=%s node=%s ctr_limit=%s pod_limit=%s usage=%s exit=%d",
			ev.GetPodName(), oom.GetContainerName(), nonEmpty(ev.GetNodeName()),
			format.Bytes(oom.GetContainerMemoryLimitBytes()),
			format.Bytes(oom.GetPodMemoryLimitBytes()),
			format.Bytes(oom.GetMemoryUsageBytes()),
			oom.GetExitCode())
	}
	if wide {
		return fmt.Sprintf("Event pod=%s node=%s pod_uid=%s id=%s", ev.GetPodName(), nonEmpty(ev.GetNodeName()), nonEmpty(ev.GetPodUid()), nonEmpty(ev.GetId()))
	}
	return fmt.Sprintf("Event pod=%s node=%s id=%s", ev.GetPodName(), nonEmpty(ev.GetNodeName()), nonEmpty(ev.GetId()))
}

func newWatchMetricsCmd(opts *rootOptions) *cobra.Command {
	var (
		allNamespaces bool
		noReconnect   bool
		noHeaders     bool
	)

	cmd := &cobra.Command{
		Use:   "metrics [policy]",
		Short: "Stream ControlMetrics updates via WatchControlMetrics",
		Example: `  # Watch control metric updates in the current namespace
  kubectl xas watch metrics

  # Watch control metrics across all namespaces with all series values
  kubectl xas watch metrics -A -o wide

  # Watch control metrics for a single policy
  kubectl xas watch metrics prod/web`,
		Args: maxArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			filter, err := resolveWatchFilter(opts, args, allNamespaces)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			out := cmd.OutOrStdout()
			errOut := cmd.ErrOrStderr()
			structured := opts.output == format.JSON || opts.output == format.YAML
			wide := opts.output == format.Wide
			headerPrinted := structured || noHeaders

			return runWatchLoop(ctx, errOut, noReconnect, func(ctx context.Context) (bool, error) {
				sess, err := dialWatchSession(ctx, opts)
				if err != nil {
					return false, err
				}
				defer func() { _ = sess.Close() }()

				stream, err := sess.GRPCClient.WatchControlMetrics(ctx, pb.WatchControlMetricsRequest_builder{
					ClusterName: new(opts.cluster),
				}.Build())
				if err != nil {
					return false, err
				}

				receivedAny := false
				for {
					msg, err := stream.Recv()
					if err != nil {
						return receivedAny, err
					}
					receivedAny = true
					if !filter.matches(msg.GetId()) {
						continue
					}
					if structured {
						if err := writeStreamMessage(out, opts.output, msg); err != nil {
							return receivedAny, err
						}
						continue
					}
					if !headerPrinted {
						if err := writeLine(out, "%-20s  %-28s  %-5s  %s\n", "TIME", "POLICY", "READY", "METRICS"); err != nil {
							return receivedAny, err
						}
						headerPrinted = true
					}
					ts := opts.factory.Clock.Now().UTC().Format(time.RFC3339)
					polRef := fmt.Sprintf("%s/%s", msg.GetId().GetNamespace(), msg.GetId().GetName())
					if err := writeLine(out, "%-20s  %-28s  %-5d  %s\n", ts, polRef, msg.GetReadyReplicas(), summarizeControlMetricsEvent(msg, wide)); err != nil {
						return receivedAny, err
					}
				}
			})
		},
	}

	cmd.Flags().BoolVarP(&allNamespaces, "all-namespaces", "A", false, "Watch metrics across all namespaces")
	cmd.Flags().BoolVar(&noReconnect, "no-reconnect", false, "Exit immediately on stream disconnect instead of reconnecting")
	cmd.Flags().BoolVar(&noHeaders, "no-headers", false, "Don't print headers (default print headers)")
	return cmd
}

func summarizeControlMetricsEvent(msg *pb.ControlMetricsEvent, wide bool) string {
	cmResp := pb.GetControlMetricsResponse_builder{
		ControlMetrics:            msg.GetControlMetrics(),
		RecommenderControlMetrics: msg.GetRecommenderControlMetrics(),
		ReadyReplicas:             new(msg.GetReadyReplicas()),
	}.Build()
	rows := collectControlMetricRows(cmResp, "", "", "")
	if len(rows) == 0 {
		return "-"
	}

	limit := len(rows)
	if !wide && limit > maxWatchMetricsTableItems {
		limit = maxWatchMetricsTableItems
	}
	parts := make([]string, 0, limit+1)
	for _, r := range rows[:limit] {
		name := r.metric
		if r.owner != "<policy>" {
			name = r.owner + "/" + name
		}
		if r.labels != "-" {
			lbls := r.labels
			if !wide {
				lbls = strings.ReplaceAll(lbls, "xas.dev/", "")
			}
			parts = append(parts, fmt.Sprintf("%s[%s]=%g", name, lbls, r.value))
		} else {
			parts = append(parts, fmt.Sprintf("%s=%g", name, r.value))
		}
	}
	if limit < len(rows) {
		parts = append(parts, fmt.Sprintf("(+%d more; use -o wide)", len(rows)-limit))
	}
	return strings.Join(parts, ", ")
}

func newWatchRecommendationsCmd(opts *rootOptions) *cobra.Command {
	var (
		allNamespaces bool
		noReconnect   bool
		noHeaders     bool
	)

	cmd := &cobra.Command{
		Use:     "recommendations [policy]",
		Aliases: []string{"rec", "recs"},
		Short:   "Stream arbitrated recommendations via WatchArbitratedRecommendations",
		Example: `  # Watch arbitrated recommendations in the current namespace
  kubectl xas watch recommendations

  # Watch arbitrated recommendations across all namespaces
  kubectl xas watch recommendations -A

  # Watch recommendations for one policy as NDJSON
  kubectl xas watch recs prod/web -o json`,
		Args: maxArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			filter, err := resolveWatchFilter(opts, args, allNamespaces)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			out := cmd.OutOrStdout()
			errOut := cmd.ErrOrStderr()
			structured := opts.output == format.JSON || opts.output == format.YAML
			wide := opts.output == format.Wide
			headerPrinted := structured || noHeaders

			return runWatchLoop(ctx, errOut, noReconnect, func(ctx context.Context) (bool, error) {
				sess, err := dialWatchSession(ctx, opts)
				if err != nil {
					return false, err
				}
				defer func() { _ = sess.Close() }()

				stream, err := sess.GRPCClient.WatchArbitratedRecommendations(ctx, pb.WatchArbitratedRecommendationsRequest_builder{
					ClusterName: new(opts.cluster),
				}.Build())
				if err != nil {
					return false, err
				}

				receivedAny := false
				for {
					msg, err := stream.Recv()
					if err != nil {
						return receivedAny, err
					}
					receivedAny = true
					if !filter.matches(msg.GetId()) {
						continue
					}
					if structured {
						if err := writeStreamMessage(out, opts.output, msg); err != nil {
							return receivedAny, err
						}
						continue
					}
					if !headerPrinted {
						if err := writeLine(out, "%-20s  %-28s  %s\n", "TIME", "POLICY", "RECOMMENDATION"); err != nil {
							return receivedAny, err
						}
						headerPrinted = true
					}
					ts := opts.factory.Clock.Now().UTC().Format(time.RFC3339)
					polRef := fmt.Sprintf("%s/%s", msg.GetId().GetNamespace(), msg.GetId().GetName())
					if err := writeLine(out, "%-20s  %-28s  %s\n", ts, polRef, summarizeWatchRecommendation(msg.GetRecommendation(), wide)); err != nil {
						return receivedAny, err
					}
				}
			})
		},
	}

	cmd.Flags().BoolVarP(&allNamespaces, "all-namespaces", "A", false, "Watch recommendations across all namespaces")
	cmd.Flags().BoolVar(&noReconnect, "no-reconnect", false, "Exit immediately on stream disconnect instead of reconnecting")
	cmd.Flags().BoolVar(&noHeaders, "no-headers", false, "Don't print headers (default print headers)")
	return cmd
}

func summarizeWatchRecommendation(rec *pb.Recommendation, wide bool) string {
	if !wide || rec == nil {
		return format.RecommendationSummary(rec)
	}
	var parts []string
	if rec.HasReplicas() || rec.GetReplicas() > 0 {
		parts = append(parts, fmt.Sprintf("replicas=%d", rec.GetReplicas()))
	}
	if len(rec.GetWorkloadResources()) > 0 {
		parts = append(parts, "workload="+format.ContainerResources(rec.GetWorkloadResources()))
	}
	if len(rec.GetLabelledContainerResources()) > 0 {
		parts = append(parts, "labelled="+format.LabelledResources(rec.GetLabelledContainerResources()))
	}
	if len(rec.GetPodContainerResources()) > 0 {
		var podParts []string
		for _, p := range rec.GetPodContainerResources() {
			podParts = append(podParts, fmt.Sprintf("[%s] %s", p.GetPodName(), format.ContainerResources([]*pb.ContainerResource{p.GetContainerResources()})))
		}
		parts = append(parts, "pods="+strings.Join(podParts, "; "))
	}
	if len(parts) == 0 {
		if rec.GetMessage() != "" {
			return rec.GetMessage()
		}
		return "-"
	}
	return strings.Join(parts, "  ")
}
