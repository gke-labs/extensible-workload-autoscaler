package log

import (
	"context"
	"log/slog"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// SpyHandler is a handler that records all log calls.
type SpyHandler struct {
	records *[]slog.Record
	attrs   []slog.Attr
}

var _ slog.Handler = (*SpyHandler)(nil)

// NewSpyHandler creates a handler that stores all log records.
func NewSpyHandler() *SpyHandler {
	return &SpyHandler{
		records: &[]slog.Record{},
	}
}

func (h *SpyHandler) Handle(ctx context.Context, r slog.Record) error {
	rc := r.Clone()
	rc.AddAttrs(h.attrs...)
	*h.records = append(*h.records, rc)
	return nil
}

// Enabled guarantees the logger is enabled.
func (h *SpyHandler) Enabled(_ context.Context, _ slog.Level) bool {
	return true
}

// WithAttrs returns a new handler with the new attributes appended.
func (h *SpyHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	newAttrs := append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &SpyHandler{
		records: h.records,
		attrs:   newAttrs,
	}
}

// WithGroup is not implemented, returns self.
func (h *SpyHandler) WithGroup(name string) slog.Handler {
	return h
}

func TestCtxWithAttrs(t *testing.T) {
	ctx := context.Background()
	sh := NewSpyHandler()
	logger := slog.New(NewCtxHandler(sh))

	attr1 := slog.String("k1", "v1")
	attr2 := slog.Group("g1", slog.String("k2", "v2"))
	ctx1 := CtxWithAttrs(ctx, attr1, attr2)

	logger.InfoContext(ctx1, "msg1")
	if len((*sh.records)) != 1 {
		t.Fatalf("Expected 1 log call, got %d", len((*sh.records)))
	}

	got := getAttrs((*sh.records)[0])
	want := []slog.Attr{attr1, attr2}
	if diff := cmp.Diff(want, got, attrCmp()); diff != "" {
		t.Errorf("Unexpected attrs (-want +got):\n%s", diff)
	}
}

func TestCtxWithAttrs_Chaining(t *testing.T) {
	ctx := context.Background()
	sh := NewSpyHandler()
	logger := slog.New(NewCtxHandler(sh))

	attr1 := slog.String("k1", "v1")
	attr2 := slog.Group("g1", slog.String("k2", "v2"))
	ctx1 := CtxWithAttrs(ctx, attr1, attr2)

	attr3 := slog.String("k3", "v3")
	ctx2 := CtxWithAttrs(ctx1, attr3)

	attr4 := slog.String("inline", "true")
	logger.InfoContext(ctx2, "msg2", attr4)
	if len((*sh.records)) != 1 {
		t.Fatalf("Expected 1 log call, got %d", len((*sh.records)))
	}

	got := getAttrs((*sh.records)[0])
	want := []slog.Attr{attr1, attr2, attr3, attr4}
	if diff := cmp.Diff(want, got, attrCmp()); diff != "" {
		t.Errorf("Unexpected attrs (-want +got):\n%s", diff)
	}
}

// attrCmp returns a [cmp.Option] that can be used to compare (slices of) [slog.Attr].
func attrCmp() cmp.Option {
	return cmp.Options{
		cmp.Comparer(func(x, y slog.Attr) bool { return x.Equal(y) }),
		cmpopts.SortSlices(func(x, y slog.Attr) bool { return x.Key < y.Key }),
	}
}

func getAttrs(r slog.Record) []slog.Attr {
	var got []slog.Attr
	r.Attrs(func(a slog.Attr) bool {
		got = append(got, a)
		return true
	})
	return got
}

func TestCtxWithAttrs_Overriding(t *testing.T) {
	ctx := context.Background()
	sh := NewSpyHandler()
	logger := slog.New(NewCtxHandler(sh))

	ctx1 := CtxWithAttrs(ctx, slog.String("k1", "v1"), slog.String("k2", "v2"))
	// k1=v3 logically overrides k1=v1, though both will be present in `want`
	// below.
	ctx2 := CtxWithAttrs(ctx1, slog.String("k1", "v3"))

	logger.InfoContext(ctx2, "msg")

	if len((*sh.records)) != 1 {
		t.Fatalf("Expected 1 log call, got %d", len((*sh.records)))
	}

	got := getAttrs((*sh.records)[0])
	want := []slog.Attr{
		slog.String("k1", "v1"),
		slog.String("k2", "v2"),
		slog.String("k1", "v3"),
	}

	if len(got) != len(want) {
		t.Fatalf("Got %d attrs, want %d. Got: %v, Want: %v", len(got), len(want), got, want)
	}
	for i := range got {
		if !got[i].Equal(want[i]) {
			t.Errorf("At index %d: got %v, want %v", i, got[i], want[i])
		}
	}
}
