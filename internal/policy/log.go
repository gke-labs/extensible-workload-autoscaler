package policy

import (
	"log/slog"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
)

// LogAttr returns a [slog.Attr] for a policy [ID].
func LogAttr(id ID) slog.Attr {
	return log.PolicyAttr(log.KRef(id.Namespace, id.Name))
}
