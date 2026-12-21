// Package cli implements the kubectl-xas command tree.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/conn"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/format"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
)

const (
	// ExitOK indicates successful execution.
	ExitOK = 0
	// ExitRuntimeError indicates a runtime, network, or RPC error.
	ExitRuntimeError = 1
	// ExitUsageError indicates invalid CLI arguments, flags, or input syntax.
	ExitUsageError = 2

	defaultCluster = "default"
	defaultTimeout = 15 * time.Second
	pageSize       = 500
)

// UsageError marks CLI invocation, flag, or argument validation failures so
// main can exit with ExitUsageError (2) instead of ExitRuntimeError (1).
type UsageError struct {
	Err error
}

func (e UsageError) Error() string { return e.Err.Error() }
func (e UsageError) Unwrap() error { return e.Err }

func usageErrorf(formatStr string, args ...any) error {
	return UsageError{Err: fmt.Errorf(formatStr, args...)}
}

// ExitCode maps an execution error to a semantic process exit code:
// 0 on nil, 2 on CLI usage/flag/argument errors, and 1 on runtime/RPC errors.
func ExitCode(err error) int {
	if err == nil {
		return ExitOK
	}
	var ue UsageError
	if errors.As(err, &ue) {
		return ExitUsageError
	}
	if strings.HasPrefix(err.Error(), "unknown command ") {
		return ExitUsageError
	}
	return ExitRuntimeError
}

func noArgs(cmd *cobra.Command, args []string) error {
	if err := cobra.NoArgs(cmd, args); err != nil {
		return UsageError{Err: err}
	}
	return nil
}

func exactArgs(n int) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if err := cobra.ExactArgs(n)(cmd, args); err != nil {
			return UsageError{Err: err}
		}
		return nil
	}
}

func maxArgs(n int) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if err := cobra.MaximumNArgs(n)(cmd, args); err != nil {
			return UsageError{Err: err}
		}
		return nil
	}
}

// Factory provides injectable dependencies for the CLI (connection openers,
// CRD client, environment lookup, clock, and IO streams). A nil Factory or nil
// fields fall back to production defaults.
type Factory struct {
	DialGRPC         func(ctx context.Context, opts conn.Options) (*conn.Session, error)
	DialHTTP         func(ctx context.Context, opts conn.Options, allowUnready bool) (*conn.Session, error)
	DialBoth         func(ctx context.Context, opts conn.Options, allowUnready bool) (*conn.Session, error)
	PortForwardHTTP  func(ctx context.Context, opts conn.Options, localPort int) (*conn.Session, error)
	OpenCRDClient    func(opts conn.Options) (conn.CRDClient, error)
	DefaultNamespace func(opts conn.Options) string
	Getenv           func(key string) string
	Clock            clock.Clock
	Out              io.Writer
	ErrOut           io.Writer
}

func (f *Factory) withDefaults() *Factory {
	out := &Factory{}
	if f != nil {
		*out = *f
	}
	if out.DialGRPC == nil {
		out.DialGRPC = conn.DialGRPC
	}
	if out.DialHTTP == nil {
		out.DialHTTP = conn.DialHTTP
	}
	if out.DialBoth == nil {
		out.DialBoth = conn.DialBoth
	}
	if out.PortForwardHTTP == nil {
		out.PortForwardHTTP = conn.PortForwardHTTP
	}
	if out.OpenCRDClient == nil {
		out.OpenCRDClient = conn.OpenCRDClient
	}
	if out.DefaultNamespace == nil {
		out.DefaultNamespace = conn.DefaultNamespace
	}
	if out.Getenv == nil {
		out.Getenv = os.Getenv
	}
	if out.Clock == nil {
		out.Clock = clock.RealClock{}
	}
	if out.Out == nil {
		out.Out = os.Stdout
	}
	if out.ErrOut == nil {
		out.ErrOut = os.Stderr
	}
	return out
}

func (f *Factory) envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(f.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

type rootOptions struct {
	factory *Factory

	connOpts  conn.Options
	namespace string
	cluster   string
	output    string
	timeout   time.Duration
}

// NewRootCommand constructs the root kubectl-xas Cobra command and all subcommands.
func NewRootCommand(f *Factory) *cobra.Command {
	factory := f.withDefaults()
	opts := &rootOptions{
		factory: factory,
	}

	cmd := &cobra.Command{
		Use:   "kubectl-xas",
		Short: "Read-only troubleshooting CLI for xAS Server state",
		Long:  "kubectl xas inspects live policies (consolidated with ScalingPolicy CRDs), workloads, control metrics, lifecycle events, and recommendations held by xas-server.",
		Example: `  # Check xas-server health, readiness, and policy count
  kubectl xas status

  # List policies across all namespaces with CRD sync status
  kubectl xas get policies -A

  # Full diagnosis for one policy
  kubectl xas describe policy web -n prod

  # Stream live OOMKilled lifecycle events
  kubectl xas watch events`,
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(_ *cobra.Command, _ []string) error {
			if err := format.ValidateOutput(opts.output); err != nil {
				return UsageError{Err: err}
			}
			if opts.connOpts.GRPCPort < 1 || opts.connOpts.GRPCPort > 65535 {
				return usageErrorf("invalid --grpc-port %d (must be 1..65535)", opts.connOpts.GRPCPort)
			}
			if opts.connOpts.HTTPPort < 1 || opts.connOpts.HTTPPort > 65535 {
				return usageErrorf("invalid --http-port %d (must be 1..65535)", opts.connOpts.HTTPPort)
			}
			if opts.timeout < 0 {
				return usageErrorf("invalid --timeout %v (must be >= 0)", opts.timeout)
			}
			if strings.TrimSpace(opts.cluster) == "" {
				return usageErrorf("--cluster cannot be empty")
			}
			return nil
		},
	}
	cmd.SetOut(factory.Out)
	cmd.SetErr(factory.ErrOut)
	cmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return UsageError{Err: err}
	})

	pf := cmd.PersistentFlags()
	pf.StringVar(&opts.connOpts.Kubeconfig, "kubeconfig", "", "Path to the kubeconfig file")
	pf.StringVar(&opts.connOpts.Context, "context", "", "Kubeconfig context to use")
	pf.StringVarP(&opts.namespace, "namespace", "n", "", "Policy namespace (defaults to kubeconfig context namespace)")
	pf.StringVar(&opts.cluster, "cluster", factory.envOrDefault("XAS_CLUSTER", defaultCluster), "xAS cluster_name (env: XAS_CLUSTER)")
	pf.StringVar(&opts.connOpts.Addr, "addr", factory.envOrDefault("XAS_ADDR", ""), "Direct xas-server gRPC address (host:port); skips port-forwarding (env: XAS_ADDR)")
	pf.StringVar(&opts.connOpts.HTTPAddr, "http-addr", factory.envOrDefault("XAS_HTTP_ADDR", ""), "Direct xas-server HTTP/metrics address (host:port); skips port-forwarding (env: XAS_HTTP_ADDR)")
	pf.StringVar(&opts.connOpts.ServerNamespace, "server-namespace", factory.envOrDefault("XAS_SERVER_NAMESPACE", conn.DefaultServerNamespace), "Namespace where xas-server runs (env: XAS_SERVER_NAMESPACE)")
	pf.StringVar(&opts.connOpts.ServerSelector, "server-selector", conn.DefaultServerSelector, "Label selector to locate the xas-server pod")
	pf.IntVar(&opts.connOpts.GRPCPort, "grpc-port", conn.DefaultGRPCPort, "Remote xas-server gRPC port")
	pf.IntVar(&opts.connOpts.HTTPPort, "http-port", conn.DefaultHTTPPort, "Remote xas-server HTTP/metrics port")
	pf.StringVarP(&opts.output, "output", "o", format.Table, "Output format: table, wide, json, yaml")
	pf.DurationVar(&opts.timeout, "timeout", defaultTimeout, "Timeout for unary RPC and HTTP requests")

	cmd.AddCommand(
		newGetCmd(opts),
		newDescribeCmd(opts),
		newWatchCmd(opts),
		newStatusCmd(opts),
		newDumpCmd(opts),
		newUICmd(opts),
		newVersionCmd(opts),
	)
	return cmd
}

func (o *rootOptions) effectiveNamespace() string {
	if o.namespace != "" {
		return o.namespace
	}
	return o.factory.DefaultNamespace(o.connOpts)
}

func (o *rootOptions) unaryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if o.timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, o.timeout)
}

func (o *rootOptions) resolvePolicyID(arg string) (*pb.PolicyId, error) {
	var ns string
	name := strings.TrimSpace(arg)
	if idx := strings.IndexByte(name, '/'); idx >= 0 {
		ns = strings.TrimSpace(name[:idx])
		name = strings.TrimSpace(name[idx+1:])
		if strings.ContainsRune(name, '/') {
			return nil, usageErrorf("invalid policy reference %q (expected <name> or <namespace>/<name>)", arg)
		}
	} else {
		ns = o.effectiveNamespace()
	}
	if ns == "" || name == "" {
		return nil, usageErrorf("invalid policy reference %q (expected <name> or <namespace>/<name>)", arg)
	}
	return pb.PolicyId_builder{
		ClusterName: new(o.cluster),
		Namespace:   new(ns),
		Name:        new(name),
	}.Build(), nil
}

func formatPolicyRef(id *pb.PolicyId) string {
	return fmt.Sprintf("%s/%s/%s", id.GetClusterName(), id.GetNamespace(), id.GetName())
}

func wrapGRPCError(err error, id *pb.PolicyId) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.NotFound:
		if id != nil {
			return fmt.Errorf("policy %s not found in xas-server (run 'kubectl xas get policies -A' to list known policies)", formatPolicyRef(id))
		}
		return fmt.Errorf("not found in xas-server: %w", err)
	case codes.Unavailable:
		return fmt.Errorf("xas-server is not ready or unreachable (check 'kubectl xas status'): %w", err)
	default:
		return err
	}
}

func listAllPolicies(ctx context.Context, client pb.XASServerClient, clusterName string) ([]*pb.Policy, error) {
	var all []*pb.Policy
	var token string
	for {
		resp, err := client.ListPolicies(ctx, pb.ListPoliciesRequest_builder{
			ClusterName: new(clusterName),
			PageSize:    new(int32(pageSize)),
			PageToken:   new(token),
		}.Build())
		if err != nil {
			return nil, err
		}
		all = append(all, resp.GetPolicies()...)
		token = resp.GetNextPageToken()
		if token == "" {
			return all, nil
		}
	}
}

func listAllEvents(ctx context.Context, client pb.XASServerClient, id *pb.PolicyId, limit int) ([]*pb.PodEvent, time.Duration, error) {
	var all []*pb.PodEvent
	var retention time.Duration
	var token string
	for {
		reqSize := int32(pageSize)
		if limit > 0 {
			rem := limit - len(all)
			if rem <= 0 {
				return all[:limit], retention, nil
			}
			if rem < pageSize {
				reqSize = int32(rem)
			}
		}
		resp, err := client.ListEvents(ctx, pb.ListEventsRequest_builder{
			Id:        id,
			PageSize:  new(reqSize),
			PageToken: new(token),
		}.Build())
		if err != nil {
			return nil, 0, err
		}
		if resp.HasEventRetention() {
			retention = resp.GetEventRetention().AsDuration()
		}
		all = append(all, resp.GetEvents()...)
		token = resp.GetNextPageToken()
		if token == "" || (limit > 0 && len(all) >= limit) {
			if limit > 0 && len(all) > limit {
				all = all[:limit]
			}
			return all, retention, nil
		}
	}
}
