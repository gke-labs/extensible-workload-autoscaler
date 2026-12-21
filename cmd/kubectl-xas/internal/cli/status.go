package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/cobra"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/format"
)

type statusReport struct {
	Target        string `json:"target"`
	Cluster       string `json:"cluster"`
	PodReady      *bool  `json:"pod_ready,omitempty"`
	Health        string `json:"health,omitempty"`
	Readiness     string `json:"readiness,omitempty"`
	Ready         bool   `json:"ready"`
	GRPCReachable *bool  `json:"grpc_reachable,omitempty"`
	GRPCLatencyMs *int64 `json:"grpc_latency_ms,omitempty"`
	GRPCError     string `json:"grpc_error,omitempty"`
	Policies      *int   `json:"policies,omitempty"`
}

func newStatusCmd(opts *rootOptions) *cobra.Command {
	var failUnready bool

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Check xas-server health, readiness, and policy count",
		Example: `  # Check server status via automatic kubeconfig port-forward
  kubectl xas status

  # Fail with exit code 1 if xas-server is still hydrating or unready
  kubectl xas status --fail-unready

  # Check a remote xas-server directly as JSON
  kubectl xas status --addr localhost:8080 --http-addr localhost:9090 -o json`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := opts.unaryContext(cmd.Context())
			defer cancel()

			sess, err := opts.factory.DialBoth(ctx, opts.connOpts, true /* allowUnready */)
			if err != nil {
				return err
			}
			defer func() { _ = sess.Close() }()

			rep := statusReport{
				Target:   sess.Target,
				Cluster:  opts.cluster,
				PodReady: sess.PodReady,
			}

			httpReady := true
			if sess.HTTPClient != nil && sess.HTTPBaseURL != "" {
				healthOK, healthMsg := probeHTTP(ctx, sess.HTTPClient, sess.HTTPBaseURL+"/healthz")
				rep.Health = healthMsg
				readyOK, readyMsg := probeHTTP(ctx, sess.HTTPClient, sess.HTTPBaseURL+"/readyz")
				rep.Readiness = readyMsg
				httpReady = healthOK && readyOK
			}

			grpcReady := true
			if sess.GRPCClient != nil {
				start := opts.factory.Clock.Now()
				policies, err := listAllPolicies(ctx, sess.GRPCClient, opts.cluster)
				elapsed := opts.factory.Clock.Now().Sub(start)
				if err != nil {
					rep.GRPCReachable = new(false)
					rep.GRPCError = err.Error()
					grpcReady = false
				} else {
					rep.GRPCReachable = new(true)
					rep.GRPCLatencyMs = new(elapsed.Milliseconds())
					rep.Policies = new(len(policies))
				}
			}
			if err := cmd.Context().Err(); err != nil {
				return err
			}
			rep.Ready = httpReady && grpcReady

			if opts.output == format.JSON || opts.output == format.YAML {
				if err := format.WriteStructured(cmd.OutOrStdout(), opts.output, rep); err != nil {
					return err
				}
			} else {
				tw := format.NewTabWriter(cmd.OutOrStdout())
				fmt.Fprintf(tw, "Target:\t%s\n", rep.Target)
				fmt.Fprintf(tw, "Cluster:\t%s\n", rep.Cluster)
				if rep.PodReady != nil {
					fmt.Fprintf(tw, "Pod Ready:\t%t\n", *rep.PodReady)
				}
				if rep.Health != "" {
					fmt.Fprintf(tw, "Health (/healthz):\t%s\n", rep.Health)
				}
				if rep.Readiness != "" {
					fmt.Fprintf(tw, "Readiness (/readyz):\t%s\n", rep.Readiness)
				}
				if rep.GRPCReachable != nil {
					if *rep.GRPCReachable {
						var latencyMs int64
						if rep.GRPCLatencyMs != nil {
							latencyMs = *rep.GRPCLatencyMs
						}
						fmt.Fprintf(tw, "gRPC:\tOK (%dms)\n", latencyMs)
						if rep.Policies != nil {
							fmt.Fprintf(tw, "Policies:\t%d\n", *rep.Policies)
						}
					} else {
						fmt.Fprintf(tw, "gRPC:\tERROR (%s)\n", rep.GRPCError)
					}
				}
				if err := tw.Flush(); err != nil {
					return err
				}
			}

			if failUnready && !rep.Ready {
				return fmt.Errorf("xas-server is not ready")
			}
			return nil
		},
	}

	cmd.Flags().BoolVar(&failUnready, "fail-unready", false, "Return a non-zero exit code if xas-server is not ready")
	return cmd
}

func probeHTTP(ctx context.Context, client *http.Client, endpoint string) (bool, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, fmt.Sprintf("ERROR (%v)", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Sprintf("ERROR (%v)", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
	msg := strings.TrimSpace(string(body))
	if resp.StatusCode == http.StatusOK {
		if msg == "" {
			return true, "OK (200)"
		}
		return true, fmt.Sprintf("OK (%s)", msg)
	}
	if msg == "" {
		return false, fmt.Sprintf("FAIL (%d)", resp.StatusCode)
	}
	return false, fmt.Sprintf("FAIL (%d: %s)", resp.StatusCode, msg)
}
