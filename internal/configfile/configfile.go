// Package configfile loads a protobuf configuration from a YAML or JSON file
// and keeps it up to date by re-reading the file periodically.
//
// Each binary defines its own configuration message, and wraps File in a
// provider with typed getters that apply the defaults. A value read through a
// getter on each use picks up reloads; a value read once at startup does not,
// so the code, not the schema, decides which fields are reloadable.
package configfile

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"sigs.k8s.io/yaml"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
)

// File holds the current configuration read from a file. It is safe for
// concurrent use.
type File[T proto.Message] struct {
	path     string
	validate func(T) error
	cur      atomic.Pointer[T]

	// mu protects reloads and last.
	mu   sync.Mutex
	last []byte // contents of the file last read
}

// Load reads the configuration from path and checks it with validate.
func Load[T proto.Message](path string, validate func(T) error) (*File[T], error) {
	if path == "" {
		return nil, errors.New("a config file is required")
	}
	f := &File[T]{path: path, validate: validate}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading the config: %w", err)
	}
	cfg, err := Parse(data, validate)
	if err != nil {
		return nil, fmt.Errorf("parsing the config %s: %w", path, err)
	}
	f.last = data
	f.cur.Store(&cfg)
	return f, nil
}

// Parse parses a YAML or JSON configuration and checks it with validate.
// Unknown fields are ignored with a warning, so that a field can be added to
// the config before the binary that reads it is rolled out.
func Parse[T proto.Message](data []byte, validate func(T) error) (T, error) {
	var zero T
	jsonData, err := yaml.YAMLToJSON(data)
	if err != nil {
		return zero, err
	}
	cfg := newMessage[T]()
	// An empty file is null once converted: an empty config.
	if !bytes.Equal(bytes.TrimSpace(jsonData), []byte("null")) {
		if err := protojson.Unmarshal(jsonData, cfg); err != nil {
			// Parse again ignoring the unknown fields: if that works, the
			// unknown fields were the only problem.
			cfg = newMessage[T]()
			if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(jsonData, cfg); err != nil {
				return zero, err
			}
			slog.Warn("Ignoring the unknown fields of the config", log.ErrAttr(err))
		}
	}
	if err := validate(cfg); err != nil {
		return zero, err
	}
	return cfg, nil
}

// newMessage returns a new empty message of type T.
func newMessage[T proto.Message]() T {
	var zero T
	return zero.ProtoReflect().Type().New().Interface().(T)
}

// Run re-reads the configuration file every interval until ctx is done.
func (f *File[T]) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			f.Reload()
		case <-ctx.Done():
			return
		}
	}
}

// Reload re-reads the configuration file. If the configuration changed and is
// valid, it replaces the current one; otherwise the current one is kept.
func (f *File[T]) Reload() {
	f.mu.Lock()
	defer f.mu.Unlock()

	data, err := os.ReadFile(f.path)
	if err != nil {
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs("path")).
			Error("Failed to read the config, keeping the current one", "path", f.path, log.ErrAttr(err))
		return
	}
	if bytes.Equal(data, f.last) {
		return
	}
	// Remember the contents even if they are invalid, to report each change
	// once rather than on every poll.
	f.last = data

	cfg, err := Parse(data, f.validate)
	if err != nil {
		slog.Error("Invalid config, keeping the current one", "path", f.path, log.ErrAttr(err))
		return
	}
	// The file can change without the config changing (e.g. a comment):
	// only report actual changes.
	if proto.Equal(cfg, f.Current()) {
		return
	}
	f.cur.Store(&cfg)
	slog.Info("Reloaded the config", "path", f.path)
}

// Current returns the current configuration. It must not be modified.
func (f *File[T]) Current() T {
	return *f.cur.Load()
}

// CheckPositiveDuration returns an error if d is not a valid, positive
// duration.
func CheckPositiveDuration(d *durationpb.Duration) error {
	if err := d.CheckValid(); err != nil {
		return err
	}
	if d.AsDuration() <= 0 {
		return errors.New("must be positive")
	}
	return nil
}
