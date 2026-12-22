package internal

import (
	"errors"
	"io"
	"sort"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func TestFamilyFilterReader(t *testing.T) {
	tests := []struct {
		name   string
		input  string
		wanted []string
		want   []string // sorted family names returned by TextToMetricFamilies
	}{
		{
			name: "filters_to_wanted_families",
			input: `# HELP a_metric first
# TYPE a_metric gauge
a_metric{k="1"} 10
# HELP b_metric second
# TYPE b_metric counter
b_metric 20
# HELP c_metric third
# TYPE c_metric gauge
c_metric 30
`,
			wanted: []string{"b_metric"},
			want:   []string{"b_metric"},
		},
		{
			name: "histogram_by_base_name",
			input: `# HELP http_duration latency
# TYPE http_duration histogram
http_duration_bucket{le="0.5"} 3
http_duration_bucket{le="+Inf"} 5
http_duration_sum 2.5
http_duration_count 5
# TYPE other gauge
other 1
`,
			wanted: []string{"http_duration"},
			want:   []string{"http_duration"},
		},
		{
			name: "histogram_by_suffix",
			input: `# TYPE http_duration histogram
http_duration_bucket{le="+Inf"} 5
http_duration_sum 2.5
http_duration_count 5
# TYPE other gauge
other 1
`,
			wanted: []string{"http_duration_count", "http_duration_sum"},
			want:   []string{"http_duration"},
		},
		{
			name: "standalone_metric_with_count_suffix",
			input: `# TYPE events_count counter
events_count 42
# TYPE other gauge
other 1
`,
			wanted: []string{"events_count"},
			want:   []string{"events_count"},
		},
		{
			name: "untyped_without_headers",
			input: `unwanted 1
target_metric{pod="p1"} 7
trailing 2
`,
			wanted: []string{"target_metric"},
			want:   []string{"target_metric"},
		},
		{
			name: "blank_lines_and_comments_inside_family",
			input: `# HELP keep_me kept

# arbitrary comment
# TYPE keep_me gauge

keep_me{a="1"} 1
# another comment
keep_me{a="2"} 2
# TYPE drop_me gauge
drop_me 3
`,
			wanted: []string{"keep_me"},
			want:   []string{"keep_me"},
		},
		{
			name: "missing_family",
			input: `# TYPE present gauge
present 1
`,
			wanted: []string{"present", "absent"},
			want:   []string{"present"},
		},
		{
			name:   "last_family_at_eof",
			input:  "# TYPE last gauge\nlast 9\n",
			wanted: []string{"last"},
			want:   []string{"last"},
		},
		{
			name: "duplicate_wanted_names",
			input: `# TYPE dup gauge
dup 1
# TYPE other gauge
other 2
`,
			wanted: []string{"dup", "dup"},
			want:   []string{"dup"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := newFamilyFilterReader(strings.NewReader(tc.input), tc.wanted)
			parser := expfmt.NewTextParser(model.LegacyValidation)
			families, err := parser.TextToMetricFamilies(r)
			if err != nil {
				t.Fatalf("TextToMetricFamilies() failed: %v", err)
			}

			var got []string
			for name := range families {
				got = append(got, name)
			}
			sort.Strings(got)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("Parsed families mismatch (-want +got):\n%s", diff)
			}
			if tc.name == "blank_lines_and_comments_inside_family" {
				if n := len(families["keep_me"].GetMetric()); n != 2 {
					t.Errorf("Got %d samples for keep_me, want 2", n)
				}
			}
		})
	}
}

type countingReader struct {
	r    io.Reader
	read int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.read += n
	return n, err
}

func TestFamilyFilterReaderEarlyExit(t *testing.T) {
	// Build a large trailing section (~256 KB, far larger than bufio.Reader's
	// 4 KB buffer) to verify reading stops as soon as wanted families finish.
	const tailLine = "cadvisor_unwanted_metric{container=\"app\",namespace=\"default\",pod=\"pod-1\"} 12345\n"
	tail := "# TYPE cadvisor_unwanted_metric counter\n" + strings.Repeat(tailLine, 3500)

	tests := []struct {
		name   string
		head   string
		wanted []string
		want   string
	}{
		{
			name: "plain_family",
			head: `# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{pod="p1"} 1.5
`,
			wanted: []string{"container_cpu_usage_seconds_total"},
			want:   "container_cpu_usage_seconds_total",
		},
		{
			name: "histogram_suffix",
			head: `# TYPE http_duration histogram
http_duration_bucket{le="+Inf"} 4
http_duration_sum 1.2
http_duration_count 4
`,
			wanted: []string{"http_duration_count"},
			want:   "http_duration",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			full := tc.head + tail
			cr := &countingReader{r: strings.NewReader(full)}
			r := newFamilyFilterReader(cr, tc.wanted)
			parser := expfmt.NewTextParser(model.LegacyValidation)
			families, err := parser.TextToMetricFamilies(r)
			if err != nil {
				t.Fatalf("TextToMetricFamilies() failed: %v", err)
			}
			if _, ok := families[tc.want]; !ok {
				t.Fatalf("Missing expected family %q in %v", tc.want, families)
			}
			if cr.read >= 16*1024 {
				t.Errorf("Read %d bytes of %d-byte stream, expected early exit under 16 KB", cr.read, len(full))
			}
		})
	}
}

type failingReader struct {
	err error
}

func (f failingReader) Read([]byte) (int, error) {
	return 0, f.err
}

func TestFamilyFilterReaderPropagatesError(t *testing.T) {
	wantErr := errors.New("connection reset")
	r := newFamilyFilterReader(failingReader{err: wantErr}, []string{"cpu"})
	_, err := io.ReadAll(r)
	if !errors.Is(err, wantErr) {
		t.Errorf("ReadAll() error = %v, want %v", err, wantErr)
	}
}
