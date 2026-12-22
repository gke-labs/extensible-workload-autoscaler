package internal

import (
	"bufio"
	"bytes"
	"io"
	"strings"
)

var histogramSuffixes = []string{"_bucket", "_sum", "_count", "_created"}

// familyFilterReader wraps a Prometheus text exposition stream, passing
// through only the lines belonging to requested metric families and returning
// io.EOF as soon as every requested family has been read.
type familyFilterReader struct {
	br *bufio.Reader
	// candidates maps a metric family name to the indices of requested metrics
	// it satisfies. A requested metric ending in _bucket, _sum, or _count may
	// be satisfied by either that exact name or the base family name.
	candidates map[string][]int
	done       []bool
	remaining  int

	currentFamily string
	buf           []byte
	eof           bool
	readErr       error
}

// newFamilyFilterReader returns an io.Reader that streams only the metric
// families needed to satisfy wanted from r, stopping early once all of them
// have been read.
func newFamilyFilterReader(r io.Reader, wanted []string) *familyFilterReader {
	seen := make(map[string]bool, len(wanted))
	candidates := make(map[string][]int, len(wanted))
	count := 0
	for _, name := range wanted {
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		id := count
		count++
		candidates[name] = append(candidates[name], id)
		for _, suffix := range histogramSuffixes {
			if base, ok := strings.CutSuffix(name, suffix); ok && base != "" {
				candidates[base] = append(candidates[base], id)
				break
			}
		}
	}
	return &familyFilterReader{
		br:         bufio.NewReader(r),
		candidates: candidates,
		done:       make([]bool, count),
		remaining:  count,
		eof:        count == 0,
	}
}

func (r *familyFilterReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 {
		if r.readErr != nil {
			return 0, r.readErr
		}
		if r.eof {
			return 0, io.EOF
		}

		line, err := r.br.ReadBytes('\n')
		if len(line) > 0 {
			raw, isMeta, ok := parseLineFamily(line)
			if ok {
				family, matched := r.matchFamily(raw, isMeta)
				if r.currentFamily != "" && (!matched || family != r.currentFamily) {
					r.finishCurrentFamily()
					if r.remaining == 0 {
						r.eof = true
						return 0, io.EOF
					}
				}
				if matched {
					r.currentFamily = family
					r.buf = line
				}
			}
		}

		if err != nil {
			if err == io.EOF {
				r.eof = true
			} else if len(r.buf) > 0 {
				r.readErr = err
			} else {
				return 0, err
			}
		}
	}

	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (r *familyFilterReader) matchFamily(raw string, isMeta bool) (string, bool) {
	if !isMeta && r.currentFamily != "" {
		if raw == r.currentFamily {
			return r.currentFamily, true
		}
		for _, suffix := range histogramSuffixes {
			if base, ok := strings.CutSuffix(raw, suffix); ok {
				if base == r.currentFamily {
					return r.currentFamily, true
				}
				break
			}
		}
	}
	if _, ok := r.candidates[raw]; ok {
		return raw, true
	}
	if !isMeta {
		for _, suffix := range histogramSuffixes {
			if base, ok := strings.CutSuffix(raw, suffix); ok {
				if _, found := r.candidates[base]; found {
					return base, true
				}
				break
			}
		}
	}
	return "", false
}

func (r *familyFilterReader) finishCurrentFamily() {
	for _, id := range r.candidates[r.currentFamily] {
		if !r.done[id] {
			r.done[id] = true
			r.remaining--
		}
	}
	r.currentFamily = ""
}

// parseLineFamily extracts the metric or family name from a Prometheus text
// line. It returns ok=false for blank lines and comments other than HELP/TYPE.
func parseLineFamily(line []byte) (name string, isMeta bool, ok bool) {
	s := bytes.TrimLeft(line, " \t")
	if len(s) == 0 || s[0] == '\n' || s[0] == '\r' {
		return "", false, false
	}
	if s[0] == '#' {
		s = bytes.TrimLeft(s[1:], " \t")
		switch {
		case bytes.HasPrefix(s, []byte("HELP")) && len(s) > 4 && (s[4] == ' ' || s[4] == '\t'):
			s = bytes.TrimLeft(s[4:], " \t")
		case bytes.HasPrefix(s, []byte("TYPE")) && len(s) > 4 && (s[4] == ' ' || s[4] == '\t'):
			s = bytes.TrimLeft(s[4:], " \t")
		default:
			return "", false, false
		}
		end := bytes.IndexAny(s, " \t\r\n")
		if end == -1 {
			end = len(s)
		}
		if end == 0 {
			return "", false, false
		}
		return string(s[:end]), true, true
	}

	end := bytes.IndexAny(s, "{ \t\r\n")
	if end == -1 {
		end = len(s)
	}
	if end == 0 {
		return "", false, false
	}
	return string(s[:end]), false, true
}
