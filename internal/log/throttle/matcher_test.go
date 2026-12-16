package throttle

import (
	"log/slog"
	"testing"
	"time"
)

// logValuerAttr is a sample struct that implements [slog.LogValuer].
type logValuerAttr struct {
	a, b string
}

// LogValue implements [slog.LogValuer].
func (ref logValuerAttr) LogValue() slog.Value {
	return slog.GroupValue(slog.String("a", ref.a), slog.String("b", ref.b))
}

func TestMatchID(t *testing.T) {
	r1 := slog.NewRecord(time.Now(), slog.LevelWarn, "msg1", uintptr(12))
	r2 := slog.NewRecord(time.Now(), slog.LevelInfo, "msg2", uintptr(12))

	b1 := MatchID([]byte{1})(r1)
	b2 := MatchID([]byte{1})(r2)
	b3 := MatchID([]byte{2})(r2)
	b4 := MatchID(nil)(r2)

	if b1 != b2 {
		t.Errorf("Wanted buckets to match, got b1=%v, b2=%v", b1, b2)
	}
	if b1 == b3 {
		t.Errorf("Buckets should not match, got b1=%v, b3=%v", b1, b3)
	}
	if b2 == b3 {
		t.Errorf("Buckets should not match, got b2=%v, b3=%v", b2, b3)
	}
	if b3 == b4 {
		t.Errorf("Buckets should not match, got b3=%v, b4=%v", b3, b4)
	}
}

func TestMatchAttrs(t *testing.T) {
	pc := uintptr(12)
	m := MatchAttrs("target")

	testCases := []struct {
		description string
		attrs       [2][]slog.Attr
		wantMatch   bool
	}{
		{
			description: "same_target_attr",
			attrs: [2][]slog.Attr{
				{slog.String("target", "hit")},
				{slog.String("target", "hit")},
			},
			wantMatch: true,
		},
		{
			description: "same_target_attr_with_extra_attr",
			attrs: [2][]slog.Attr{
				{slog.String("other", "value"), slog.String("target", "hit")},
				{slog.String("target", "hit")},
			},
			wantMatch: true,
		},
		{
			description: "different_target_attr",
			attrs: [2][]slog.Attr{
				{slog.String("target", "hit")},
				{slog.String("target", "miss")},
			},
			wantMatch: false,
		},
		{
			description: "no_target_attr_in_one",
			attrs: [2][]slog.Attr{
				{slog.String("target", "hit")},
				{slog.String("other", "value")},
			},
			wantMatch: false,
		},
		{
			description: "no_target_attr_in_both",
			attrs: [2][]slog.Attr{
				{slog.String("other", "value")},
				{slog.String("other", "different")},
			},
			wantMatch: true,
		},
		{
			description: "log_value_attr",
			attrs: [2][]slog.Attr{
				{slog.Any("target", logValuerAttr{a: "value", b: "value"})},
				{slog.Any("target", logValuerAttr{a: "value", b: "value"})},
			},
			wantMatch: true,
		},
		{
			description: "different_log_value_attr",
			attrs: [2][]slog.Attr{
				{slog.Any("target", logValuerAttr{a: "value", b: "value"})},
				{slog.Any("target", logValuerAttr{a: "value", b: "different"})},
			},
			wantMatch: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.description, func(t *testing.T) {
			r1 := slog.NewRecord(time.Now(), slog.LevelInfo, "msg", pc)
			r1.AddAttrs(tc.attrs[0]...)
			h1 := m(r1)

			r2 := slog.NewRecord(time.Now(), slog.LevelInfo, "msg", pc)
			r2.AddAttrs(tc.attrs[1]...)
			h2 := m(r2)

			gotMatch := h1 == h2
			if gotMatch != tc.wantMatch {
				t.Errorf("Expected match=%v but got %v", tc.wantMatch, gotMatch)
			}
		})
	}
}

func TestMatchMessage(t *testing.T) {
	m := MatchMessage()
	r1 := slog.NewRecord(time.Now(), slog.LevelInfo, "same message", 0)
	r1.AddAttrs(slog.String("foo", "bar"))
	h1 := m(r1)

	r2 := slog.NewRecord(time.Now(), slog.LevelWarn, "same message", 0)
	r2.AddAttrs(slog.String("foo", "another"))
	h2 := m(r2)

	if h1 != h2 {
		t.Errorf("Expected hashes to match: %d, %d", h1, h2)
	}

	r3 := slog.NewRecord(time.Now(), slog.LevelInfo, "different message", 0)
	h3 := m(r3)
	if h1 == h3 {
		t.Errorf("Expected hashes to differ")
	}
}

func TestMatchLevel(t *testing.T) {
	m := MatchLevel()
	r1 := slog.NewRecord(time.Now(), slog.LevelInfo, "msg1", 0)
	h1 := m(r1)

	r2 := slog.NewRecord(time.Now(), slog.LevelInfo, "msg2", 0)
	h2 := m(r2)

	if h1 != h2 {
		t.Errorf("Expected hashes to match: %d, %d", h1, h2)
	}

	r3 := slog.NewRecord(time.Now(), slog.LevelWarn, "msg1", 0)
	h3 := m(r3)
	if h1 == h3 {
		t.Errorf("Expected hashes to differ")
	}
}

func TestMatchAll(t *testing.T) {
	now := time.Now()

	buildRecord := func(t time.Time, level slog.Level, msg string, attrs ...slog.Attr) slog.Record {
		r := slog.NewRecord(t, level, msg, 0)
		r.AddAttrs(attrs...)
		return r
	}

	testCases := []struct {
		description string
		r1          slog.Record
		r2          slog.Record
		wantMatch   bool
	}{
		{
			description: "same_everything",
			r1:          buildRecord(now, slog.LevelInfo, "same message", slog.String("foo", "bar")),
			r2:          buildRecord(now, slog.LevelInfo, "same message", slog.String("foo", "bar")),
			wantMatch:   true,
		},
		{
			description: "different_level",
			r1:          buildRecord(now, slog.LevelInfo, "same message", slog.String("foo", "bar")),
			r2:          buildRecord(now, slog.LevelWarn, "same message", slog.String("foo", "bar")),
			wantMatch:   false,
		},
		{
			description: "different_message",
			r1:          buildRecord(now, slog.LevelInfo, "same message", slog.String("foo", "bar")),
			r2:          buildRecord(now, slog.LevelInfo, "different message", slog.String("foo", "bar")),
			wantMatch:   false,
		},
		{
			description: "different_attrs",
			r1:          buildRecord(now, slog.LevelInfo, "same message", slog.String("foo", "bar")),
			r2:          buildRecord(now, slog.LevelInfo, "same message", slog.String("foo", "baz")),
			wantMatch:   false,
		},
		{
			description: "time_ignored",
			r1:          buildRecord(now, slog.LevelInfo, "same message"),
			r2:          buildRecord(now.Add(time.Hour), slog.LevelInfo, "same message"),
			wantMatch:   true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.description, func(t *testing.T) {
			m := MatchAll()
			h1 := m(tc.r1)
			h2 := m(tc.r2)

			gotMatch := h1 == h2
			if gotMatch != tc.wantMatch {
				t.Errorf("Want match %v, got %v", tc.wantMatch, gotMatch)
			}
		})
	}
}

func TestAnyMatcher_NoHashCollision(t *testing.T) {
	// A record with message "DEBUG" and level DEBUG.
	r := slog.NewRecord(time.Now(), slog.LevelDebug, "DEBUG", 0)

	messageHash := MatchMessage()(r)
	levelHash := MatchLevel()(r)

	if messageHash == levelHash {
		t.Errorf("Expected MatchMessage and MatchLevel to always differ")
	}
}

func TestMatchAttrs_NoHashCollision(t *testing.T) {
	r := slog.NewRecord(time.Now(), slog.LevelDebug, "msg", 0)
	r.AddAttrs(slog.String("a", "bc"))
	r.AddAttrs(slog.String("ab", "c"))

	aHash := MatchAttrs("a")(r)
	abHash := MatchAttrs("ab")(r)

	if aHash == abHash {
		t.Errorf("Expected hashes of different attributes to differ")
	}
}
