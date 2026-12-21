package throttle

import (
	"hash/fnv"
	"log/slog"
)

// bucket represents a hash value used to bucket log entries.
type bucket uint64

// Matcher is a function that returns a hash for a [slog.Record].
type Matcher func(slog.Record) bucket

const (
	// Matcher IDs are written to the hash to prevent collisions between different types of matchers.
	matchAttrID byte = iota
	matchMessageID
	matchLevelID
	matchAllID
)

// Separator used to separate different fields in the hash. (Not a valid rune.)
var hashSeparator = []byte{0xff}

// MatchID returns a matcher that returns a bucket matching the given id.
// Typically used to throttle log entries associated with the same id
// (irrespective of the log content).
//
// Example:
//
//	uuids := [][]byte {
//	  []byte{1}, // Logged as it's the first entry
//	  []byte{2}, // Logged as it's a different id
//	  []byte{1}, // Throttled as we've just seen this id
//	}
//	for uuid := range uuids {
//	  log.OnceEvery(time.Minute, MatchID(uuid)).Info("Logged")
//	}
func MatchID(id []byte) Matcher {
	h := fnv.New64()
	h.Write(id)
	b := bucket(h.Sum64())
	return func(r slog.Record) bucket {
		return b
	}
}

// MatchAttrs returns a matcher that buckets together [slog.Record] that have the same value for
// attributes attrKeys. If multiple attributes have the same key, only the first is considered.
// If no attribute with the provided key is present in the record, a constant value is used.
//
// Attribute values are converted to strings via [slog.Value.String] (i.e. it honors
// [slog.LogValuer] and can handle [slog.Group] attributes).
func MatchAttrs(attrKeys ...string) Matcher {
	return func(r slog.Record) bucket {
		h := fnv.New64()
		h.Write([]byte{matchAttrID})
		for _, key := range attrKeys {
			r.Attrs(func(a slog.Attr) bool {
				if a.Key == key {
					h.Write([]byte(key))
					h.Write(hashSeparator)
					h.Write([]byte(a.Value.String()))
					return false
				}
				return true
			})
		}
		return bucket(h.Sum64())
	}
}

// MatchMessage returns a matcher that buckets together [slog.Record] that have the same message.
func MatchMessage() Matcher {
	return func(r slog.Record) bucket {
		h := fnv.New64()
		h.Write([]byte{matchMessageID})
		h.Write([]byte(r.Message))
		return bucket(h.Sum64())
	}
}

// MatchLevel returns a matcher that buckets together [slog.Record] that have the same level.
func MatchLevel() Matcher {
	return func(r slog.Record) bucket {
		h := fnv.New64()
		h.Write([]byte{matchLevelID})
		h.Write([]byte(r.Level.String()))
		return bucket(h.Sum64())
	}
}

// MatchAll returns a matcher that buckets together identical [slog.Record]s.
func MatchAll() Matcher {
	return func(r slog.Record) bucket {
		h := fnv.New64()
		h.Write([]byte{matchAllID})
		h.Write([]byte(r.Level.String()))
		h.Write(hashSeparator)
		h.Write([]byte(r.Message))
		h.Write(hashSeparator)
		r.Attrs(func(a slog.Attr) bool {
			h.Write([]byte(a.Key))
			h.Write(hashSeparator)
			h.Write([]byte(a.Value.String()))
			return true
		})
		return bucket(h.Sum64())
	}
}
