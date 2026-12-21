// Package format provides table, wide, JSON, and YAML formatting helpers for
// kubectl-xas outputs.
package format

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/duration"
	"sigs.k8s.io/yaml"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

const (
	Table = "table"
	Wide  = "wide"
	JSON  = "json"
	YAML  = "yaml"

	kib = 1 << 10
	mib = 1 << 20
	gib = 1 << 30
)

var protoJSONCompact = protojson.MarshalOptions{UseProtoNames: true}

// ValidateOutput checks that format is one of table, wide, json, or yaml.
func ValidateOutput(format string) error {
	switch format {
	case Table, Wide, JSON, YAML:
		return nil
	default:
		return fmt.Errorf("invalid output format %q (expected table, wide, json, or yaml)", format)
	}
}

// ProtoJSON wraps a proto.Message so encoding/json serializes it with
// protojson using snake_case proto field names.
type ProtoJSON struct {
	Msg proto.Message
}

// MarshalJSON implements json.Marshaler.
func (p ProtoJSON) MarshalJSON() ([]byte, error) {
	if p.Msg == nil || !p.Msg.ProtoReflect().IsValid() {
		return []byte("null"), nil
	}
	return protoJSONCompact.Marshal(p.Msg)
}

// ProtoSlice converts a slice of proto messages into a slice of ProtoJSON wrappers.
func ProtoSlice[M proto.Message](in []M) []ProtoJSON {
	out := make([]ProtoJSON, len(in))
	for i, m := range in {
		out[i] = ProtoJSON{Msg: m}
	}
	return out
}

// WriteProto writes msg in JSON or YAML format using snake_case proto field names.
func WriteProto(w io.Writer, outputFormat string, msg proto.Message) error {
	var raw []byte
	var err error
	if msg == nil || !msg.ProtoReflect().IsValid() {
		raw = []byte("{}")
	} else {
		raw, err = protoJSONCompact.Marshal(msg)
		if err != nil {
			return fmt.Errorf("marshaling proto: %w", err)
		}
	}
	return WriteRawJSON(w, outputFormat, raw)
}

// WriteProtoLine writes msg as a single compact JSON line (NDJSON) for streaming output.
func WriteProtoLine(w io.Writer, msg proto.Message) error {
	b, err := protoJSONCompact.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshaling proto: %w", err)
	}
	_, err = fmt.Fprintf(w, "%s\n", b)
	return err
}

// WriteStructured marshals v as indented JSON or YAML.
func WriteStructured(w io.Writer, outputFormat string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshaling output: %w", err)
	}
	return WriteRawJSON(w, outputFormat, raw)
}

// WriteRawJSON writes JSON bytes as indented JSON (preserving exact numeric
// tokens via json.Indent) or converts them to YAML. Returns an error on invalid
// JSON.
func WriteRawJSON(w io.Writer, outputFormat string, raw []byte) error {
	switch outputFormat {
	case JSON:
		var buf bytes.Buffer
		if err := json.Indent(&buf, raw, "", "  "); err != nil {
			return fmt.Errorf("formatting json: %w", err)
		}
		buf.WriteByte('\n')
		_, err := w.Write(buf.Bytes())
		return err
	case YAML:
		var check bytes.Buffer
		if err := json.Compact(&check, raw); err != nil {
			return fmt.Errorf("validating json for yaml output: %w", err)
		}
		y, err := yaml.JSONToYAML(raw)
		if err != nil {
			return fmt.Errorf("converting json to yaml: %w", err)
		}
		_, err = w.Write(y)
		return err
	default:
		return fmt.Errorf("structured output unsupported for format %q", outputFormat)
	}
}

// NewTabWriter returns a tabwriter configured with kubectl-like column spacing.
func NewTabWriter(w io.Writer) *tabwriter.Writer {
	return tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
}

// Bytes formats a byte count using Kubernetes binary units (Gi, Mi, Ki, B)
// chosen by magnitude so page-aligned cgroup working sets render cleanly in Mi/Gi.
// Non-positive values render as "-".
func Bytes(b int64) string {
	if b <= 0 {
		return "-"
	}
	switch {
	case b >= gib:
		if b%gib == 0 {
			return fmt.Sprintf("%dGi", b/gib)
		}
		return fmt.Sprintf("%.1fGi", float64(b)/gib)
	case b >= mib:
		if b%mib == 0 {
			return fmt.Sprintf("%dMi", b/mib)
		}
		return fmt.Sprintf("%.1fMi", float64(b)/mib)
	case b >= kib:
		if b%kib == 0 {
			return fmt.Sprintf("%dKi", b/kib)
		}
		return fmt.Sprintf("%.1fKi", float64(b)/kib)
	default:
		return fmt.Sprintf("%dB", b)
	}
}

// Age formats the elapsed time since t as of now using Kubernetes short durations.
func Age(now, t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	d := now.Sub(t)
	if d < 0 {
		return "0s"
	}
	return duration.HumanDuration(d)
}

// Duration formats d compactly (e.g. "24h", "5m", "15s").
func Duration(d time.Duration) string {
	if d <= 0 {
		return "-"
	}
	return duration.HumanDuration(d)
}

// StringMap formats a string map as sorted "k=v,k2=v2" pairs, or "-" if empty.
func StringMap(m map[string]string) string {
	if len(m) == 0 {
		return "-"
	}
	keys := slices.Sorted(maps.Keys(m))
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, m[k]))
	}
	return strings.Join(parts, ",")
}

// MetricLabels formats repeated MetricLabel entries as sorted "k=v" pairs.
func MetricLabels(labels []*pb.MetricLabel) string {
	if len(labels) == 0 {
		return "-"
	}
	sorted := slices.Clone(labels)
	slices.SortFunc(sorted, func(a, b *pb.MetricLabel) int {
		if c := cmp.Compare(a.GetKey(), b.GetKey()); c != 0 {
			return c
		}
		return cmp.Compare(a.GetValue(), b.GetValue())
	})
	parts := make([]string, 0, len(sorted))
	for _, l := range sorted {
		parts = append(parts, fmt.Sprintf("%s=%s", l.GetKey(), l.GetValue()))
	}
	return strings.Join(parts, ",")
}

// ContainerResources formats a slice of ContainerResource messages into a compact summary.
func ContainerResources(res []*pb.ContainerResource) string {
	if len(res) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(res))
	for _, cr := range res {
		name := cr.GetContainerName()
		if name == "" {
			name = "<pod>"
		}
		var details []string
		if len(cr.GetRequests()) > 0 {
			details = append(details, "req("+StringMap(cr.GetRequests())+")")
		}
		if len(cr.GetLimits()) > 0 {
			details = append(details, "lim("+StringMap(cr.GetLimits())+")")
		}
		if len(details) == 0 {
			parts = append(parts, name)
		} else {
			parts = append(parts, fmt.Sprintf("%s:%s", name, strings.Join(details, " ")))
		}
	}
	return strings.Join(parts, "; ")
}

// LabelledResources formats labeled resource recommendations compactly.
func LabelledResources(res []*pb.LabelledContainerResource) string {
	if len(res) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(res))
	for _, lr := range res {
		lbl := lr.GetLabel()
		sliceStr := fmt.Sprintf("%s=%s", lbl.GetKey(), lbl.GetValue())
		parts = append(parts, fmt.Sprintf("[%s] %s", sliceStr, ContainerResources([]*pb.ContainerResource{lr.GetContainerResources()})))
	}
	return strings.Join(parts, "; ")
}

// RecommendationSummary produces a concise single-line summary of a Recommendation.
func RecommendationSummary(rec *pb.Recommendation) string {
	if rec == nil {
		return "-"
	}
	var parts []string
	if rec.HasReplicas() || rec.GetReplicas() > 0 {
		parts = append(parts, fmt.Sprintf("replicas=%d", rec.GetReplicas()))
	}
	if len(rec.GetWorkloadResources()) > 0 {
		parts = append(parts, "workload="+ContainerResources(rec.GetWorkloadResources()))
	}
	if len(rec.GetLabelledContainerResources()) > 0 {
		parts = append(parts, fmt.Sprintf("slices=%d", len(rec.GetLabelledContainerResources())))
	}
	if len(rec.GetPodContainerResources()) > 0 {
		parts = append(parts, fmt.Sprintf("pods=%d", len(rec.GetPodContainerResources())))
	}
	if len(parts) == 0 {
		if msg := rec.GetMessage(); msg != "" {
			return msg
		}
		return "-"
	}
	return strings.Join(parts, " ")
}

// RecommenderStatusSummary produces a concise summary of a RecommenderStatus.
func RecommenderStatusSummary(st *pb.RecommenderStatus) string {
	if st == nil {
		return "-"
	}
	var parts []string
	if st.HasReplicas() || st.GetReplicas() > 0 {
		parts = append(parts, fmt.Sprintf("replicas=%d", st.GetReplicas()))
	}
	if len(st.GetWorkloadResources()) > 0 {
		parts = append(parts, ContainerResources(st.GetWorkloadResources()))
	}
	if len(st.GetLabelledContainerResources()) > 0 {
		parts = append(parts, fmt.Sprintf("slices=%d", len(st.GetLabelledContainerResources())))
	}
	if len(st.GetPodResources()) > 0 {
		parts = append(parts, fmt.Sprintf("pods=%d", len(st.GetPodResources())))
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, " ")
}
