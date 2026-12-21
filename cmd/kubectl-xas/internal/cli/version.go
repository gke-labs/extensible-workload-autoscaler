package cli

import (
	"fmt"
	"runtime"
	"runtime/debug"

	"github.com/spf13/cobra"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/kubectl-xas/internal/format"
)

type versionInfo struct {
	Version    string `json:"version"`
	GoVersion  string `json:"go_version"`
	OS         string `json:"os"`
	Arch       string `json:"arch"`
	Revision   string `json:"revision,omitempty"`
	CommitTime string `json:"commit_time,omitempty"`
	Dirty      bool   `json:"dirty,omitempty"`
}

func readVersionInfo() versionInfo {
	info := versionInfo{
		Version:   "dev",
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
	}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return info
	}
	if bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		info.Version = bi.Main.Version
	}
	for _, s := range bi.Settings {
		switch s.Key {
		case "vcs.revision":
			info.Revision = s.Value
		case "vcs.time":
			info.CommitTime = s.Value
		case "vcs.modified":
			info.Dirty = s.Value == "true"
		}
	}
	return info
}

func newVersionCmd(opts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print kubectl-xas client build and Go version information",
		Example: `  # Print version summary
  kubectl xas version

  # Print version as JSON
  kubectl xas version -o json`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			info := readVersionInfo()
			if opts.output == format.JSON || opts.output == format.YAML {
				return format.WriteStructured(cmd.OutOrStdout(), opts.output, info)
			}
			tw := format.NewTabWriter(cmd.OutOrStdout())
			fmt.Fprintf(tw, "Client Version:\t%s\n", info.Version)
			fmt.Fprintf(tw, "Go Version:\t%s\n", info.GoVersion)
			fmt.Fprintf(tw, "Platform:\t%s/%s\n", info.OS, info.Arch)
			if info.Revision != "" {
				rev := info.Revision
				if len(rev) > 12 {
					rev = rev[:12]
				}
				if info.Dirty {
					rev += "-dirty"
				}
				fmt.Fprintf(tw, "Git Revision:\t%s\n", rev)
			}
			if info.CommitTime != "" {
				fmt.Fprintf(tw, "Commit Time:\t%s\n", info.CommitTime)
			}
			return tw.Flush()
		},
	}
}
