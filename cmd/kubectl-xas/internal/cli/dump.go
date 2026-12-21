package cli

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/spf13/cobra"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/format"
)

func newDumpCmd(opts *rootOptions) *cobra.Command {
	var dumpAll bool

	cmd := &cobra.Command{
		Use:   "dump [policy]",
		Short: "Dump raw internal xas-server store state via /storez",
		Long:  "Fetches raw internal store JSON (histograms, series timestamps, events) from /storez. Specify a policy or pass --all for the full store.",
		Example: `  # Dump internal histogram and event state for one policy
  kubectl xas dump web -n prod

  # Dump a single policy as YAML
  kubectl xas dump prod/web -o yaml

  # Dump the entire xas-server store (all policies and shards)
  kubectl xas dump --all`,
		Args: maxArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 && !dumpAll {
				return usageErrorf("specify a policy name or pass --all to dump the entire store")
			}
			if len(args) == 1 && dumpAll {
				return usageErrorf("cannot combine --all with a policy name")
			}

			var id *pb.PolicyId
			if len(args) == 1 {
				var err error
				id, err = opts.resolvePolicyID(args[0])
				if err != nil {
					return err
				}
			}

			ctx, cancel := opts.unaryContext(cmd.Context())
			defer cancel()

			sess, err := opts.factory.DialHTTP(ctx, opts.connOpts, true /* allowUnready */)
			if err != nil {
				return err
			}
			defer func() { _ = sess.Close() }()

			endpoint := sess.HTTPBaseURL + "/storez"
			var policyRef string
			if id != nil {
				policyRef = formatPolicyRef(id)
				q := url.Values{}
				q.Set("cluster", id.GetClusterName())
				q.Set("namespace", id.GetNamespace())
				q.Set("name", id.GetName())
				endpoint += "?" + q.Encode()
			}

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
			if err != nil {
				return fmt.Errorf("building /storez request: %w", err)
			}
			resp, err := sess.HTTPClient.Do(req)
			if err != nil {
				return fmt.Errorf("requesting /storez: %w", err)
			}
			defer func() { _ = resp.Body.Close() }()

			body, err := io.ReadAll(resp.Body)
			if err != nil {
				return fmt.Errorf("reading /storez response: %w", err)
			}
			if resp.StatusCode == http.StatusNotFound && policyRef != "" {
				return fmt.Errorf("policy %s not found in xas-server (run 'kubectl xas get policies -A' to list known policies)", policyRef)
			}
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("/storez returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}

			outFmt := opts.output
			if outFmt == format.Table || outFmt == format.Wide {
				outFmt = format.JSON
			}
			return format.WriteRawJSON(cmd.OutOrStdout(), outFmt, body)
		},
	}

	cmd.Flags().BoolVar(&dumpAll, "all", false, "Dump the entire store across all policies and shards")
	return cmd
}

func newUICmd(opts *rootOptions) *cobra.Command {
	var localPort int

	cmd := &cobra.Command{
		Use:   "ui",
		Short: "Port-forward xas-server's built-in web UI and debug HTTP server",
		Example: `  # Port-forward xas-server UI to http://127.0.0.1:9090/
  kubectl xas ui

  # Bind an ephemeral local port
  kubectl xas ui --local-port 0`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if localPort < 0 || localPort > 65535 {
				return usageErrorf("invalid --local-port %d (must be 0..65535)", localPort)
			}
			ctx := cmd.Context()
			dialCtx, dialCancel := opts.unaryContext(ctx)
			sess, err := opts.factory.PortForwardHTTP(dialCtx, opts.connOpts, localPort)
			dialCancel()
			if err != nil {
				return err
			}
			defer func() { _ = sess.Close() }()

			if sess.Done() == nil {
				_, err := fmt.Fprintf(cmd.OutOrStdout(), "xAS UI available at %s/\n", sess.HTTPBaseURL)
				return err
			}

			if _, err := fmt.Fprintf(cmd.OutOrStdout(), "xAS UI available at %s/ (Ctrl+C to stop)\n", sess.HTTPBaseURL); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return nil
			case <-sess.Done():
				if err := sess.Err(); err != nil {
					return fmt.Errorf("port-forward to %s terminated: %w", sess.Target, err)
				}
				return fmt.Errorf("port-forward to %s closed unexpectedly", sess.Target)
			}
		},
	}

	cmd.Flags().IntVar(&localPort, "local-port", 9090, "Local port on 127.0.0.1 to bind (0 for ephemeral)")
	return cmd
}
