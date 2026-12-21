package log

import (
	"context"
	"log/slog"
)

type ctxKey struct{}

// ctxState is a linked list node holding a single operation on contextual attributes.
type ctxState struct {
	parent *ctxState
	attrs  []slog.Attr
}

// appendTo appends all contextual attributes to the given slice, in order from
// oldest to youngest (where "oldest" implies the ctx attr added first).
// Ordering is important, as it allows newer attributes to override older ones.
func (s *ctxState) appendTo(attrs []slog.Attr) []slog.Attr {
	if s == nil {
		return attrs
	}
	attrs = s.parent.appendTo(attrs)
	return append(attrs, s.attrs...)
}

// CtxWithAttrs returns a new context that carries the given [slog.Attrs].
//
// Logs emitted with this context will include these attributes.
//
// Example:
//
//	// All logs emitted with this context will include the 'foo' attribute.
//	ctx = log.CtxWithAttrs(ctx, slog.String("foo", "bar"))
//	slog.InfoContext(ctx, "Scraping done", "duration", duration)
func CtxWithAttrs(ctx context.Context, attrs ...slog.Attr) context.Context {
	if len(attrs) == 0 {
		return ctx
	}
	parent, _ := ctx.Value(ctxKey{}).(*ctxState)
	return context.WithValue(ctx, ctxKey{}, &ctxState{
		parent: parent,
		attrs:  attrs,
	})
}

// CtxHandler is a log that extracts context values populated by [CtxWithAttrs].
type CtxHandler struct {
	base slog.Handler
}

var _ slog.Handler = (*CtxHandler)(nil)

// NewCtxHandler creates a new wrapping Handler handling contextual attributes.
func NewCtxHandler(base slog.Handler) *CtxHandler {
	return &CtxHandler{base: base}
}

// Handle implements slog.Handler. It applies all contextual attributes to the underlying record.
func (h *CtxHandler) Handle(ctx context.Context, r slog.Record) error {
	if state, ok := ctx.Value(ctxKey{}).(*ctxState); ok && state != nil {
		r.AddAttrs(state.appendTo(nil)...)
	}
	return h.base.Handle(ctx, r)
}

// Enabled delegates to the base Handler.
func (h *CtxHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

// WithAttrs delegates to the base Handler.
func (h *CtxHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &CtxHandler{base: h.base.WithAttrs(attrs)}
}

// WithGroup delegates to the base Handler.
func (h *CtxHandler) WithGroup(name string) slog.Handler {
	return &CtxHandler{base: h.base.WithGroup(name)}
}
