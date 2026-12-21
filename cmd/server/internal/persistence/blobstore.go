// Package persistence implements periodic whole-object virtual shard
// checkpointing and pluggable BlobStore backends for xas-server.
package persistence

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
)

var (
	// ErrNotFound is returned when the requested object does not exist.
	ErrNotFound = errors.New("object not found")
	// ErrPreconditionFailed is returned when PutIfNotExists finds an existing object.
	ErrPreconditionFailed = errors.New("precondition failed")
	// ErrInvalidKey is returned when an object key is empty or contains unsafe
	// path components.
	ErrInvalidKey = errors.New("invalid object key")
)

func validateKey(key string) error {
	if key == "" || strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") {
		return fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	if strings.ContainsAny(key, "\x00\\") {
		return fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	for seg := range strings.SplitSeq(key, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: %q", ErrInvalidKey, key)
		}
	}
	return nil
}

func normalizePrefix(prefix string) string {
	return strings.Trim(prefix, "/")
}

func joinPrefix(prefix, key string) string {
	if prefix == "" {
		return key
	}
	return prefix + "/" + key
}

// BlobStore is the minimal object storage interface used by the persistence
// engine.
type BlobStore interface {
	// Get reads the payload at key. Returns ErrNotFound if key does not exist.
	Get(ctx context.Context, key string) ([]byte, error)
	// Put unconditionally writes data to key, creating or overwriting it.
	Put(ctx context.Context, key string, data []byte) error
	// PutIfNotExists writes data to key only if no object currently exists at
	// key, returning ErrPreconditionFailed otherwise.
	PutIfNotExists(ctx context.Context, key string, data []byte) error
	// Delete removes key. Deleting a missing key returns nil.
	Delete(ctx context.Context, key string) error
}

// MemoryBlobStore is an in-memory BlobStore with optional fault-injection
// hooks for deterministic tests.
type MemoryBlobStore struct {
	mu      sync.Mutex
	objects map[string][]byte

	// Optional hooks invoked before the operation executes. Returning a
	// non-nil error short-circuits the operation with that error.
	OnGet    func(ctx context.Context, key string) error
	OnPut    func(ctx context.Context, key string, data []byte, createOnly bool) error
	OnDelete func(ctx context.Context, key string) error
}

var _ BlobStore = (*MemoryBlobStore)(nil)

// NewMemoryBlobStore creates an empty MemoryBlobStore.
func NewMemoryBlobStore() *MemoryBlobStore {
	return &MemoryBlobStore{
		objects: make(map[string][]byte),
	}
}

func (m *MemoryBlobStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateKey(key); err != nil {
		return nil, err
	}
	if m.OnGet != nil {
		if err := m.OnGet(ctx, key); err != nil {
			return nil, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	return slices.Clone(data), nil
}

func (m *MemoryBlobStore) Put(ctx context.Context, key string, data []byte) error {
	return m.put(ctx, key, data, false /* createOnly */)
}

func (m *MemoryBlobStore) PutIfNotExists(ctx context.Context, key string, data []byte) error {
	return m.put(ctx, key, data, true /* createOnly */)
}

func (m *MemoryBlobStore) put(ctx context.Context, key string, data []byte, createOnly bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateKey(key); err != nil {
		return err
	}
	if m.OnPut != nil {
		if err := m.OnPut(ctx, key, data, createOnly); err != nil {
			return err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if createOnly {
		if _, exists := m.objects[key]; exists {
			return ErrPreconditionFailed
		}
	}
	m.objects[key] = slices.Clone(data)
	return nil
}

func (m *MemoryBlobStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateKey(key); err != nil {
		return err
	}
	if m.OnDelete != nil {
		if err := m.OnDelete(ctx, key); err != nil {
			return err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

// Keys returns all stored keys matching prefix in lexicographical order.
func (m *MemoryBlobStore) Keys(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for k := range maps.Keys(m.objects) {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}
