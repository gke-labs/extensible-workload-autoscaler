package persistence

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

const (
	fileStoreDataDir     = "data"
	fileStoreTmpDir      = ".tmp"
	fileStoreDirPerm     = 0o750
	fileStoreFilePerm    = 0o600
	fileStoreLockStripes = 256
)

// FileStore implements BlobStore over a local directory, Kubernetes PVC, or
// POSIX CSI mount (such as gke-labs/in-cluster-storage ObjectFS).
//
// FileStore is intended for single-replica deployments only: directory renames
// are not linearizable across nodes on FUSE/NFS mounts.
type FileStore struct {
	dataDir string
	tmpDir  string

	// Fixed-size striped lock table serializes concurrent in-process access per
	// key with bounded memory.
	locks [fileStoreLockStripes]sync.Mutex
}

var _ BlobStore = (*FileStore)(nil)

// NewFileStore initializes a FileStore rooted at rootDir, creating internal
// subdirectories and sweeping any stale temporary files left by prior crashes.
func NewFileStore(rootDir string) (*FileStore, error) {
	if rootDir == "" {
		return nil, errors.New("root directory is required")
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, fmt.Errorf("resolving root directory %q: %w", rootDir, err)
	}
	fsStore := &FileStore{
		dataDir: filepath.Join(absRoot, fileStoreDataDir),
		tmpDir:  filepath.Join(absRoot, fileStoreTmpDir),
	}
	for _, dir := range []string{fsStore.dataDir, fsStore.tmpDir} {
		if err := os.MkdirAll(dir, fileStoreDirPerm); err != nil {
			return nil, fmt.Errorf("creating directory %q: %w", dir, err)
		}
	}
	// Sweep leftover temp files from previous crashed writes.
	if entries, err := os.ReadDir(fsStore.tmpDir); err == nil {
		for _, e := range entries {
			_ = os.RemoveAll(filepath.Join(fsStore.tmpDir, e.Name()))
		}
	}
	return fsStore, nil
}

func (f *FileStore) dataPath(key string) string {
	return filepath.Join(f.dataDir, filepath.FromSlash(key))
}

func (f *FileStore) lockKey(key string) func() {
	h := fnv.New32a()
	h.Write([]byte(key))
	mu := &f.locks[h.Sum32()%fileStoreLockStripes]
	mu.Lock()
	return mu.Unlock
}

func (f *FileStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateKey(key); err != nil {
		return nil, err
	}
	defer f.lockKey(key)()

	data, err := os.ReadFile(f.dataPath(key))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("reading %q: %w", key, err)
	}
	return data, nil
}

func (f *FileStore) Put(ctx context.Context, key string, data []byte) error {
	return f.put(ctx, key, data, false /* createOnly */)
}

func (f *FileStore) PutIfNotExists(ctx context.Context, key string, data []byte) error {
	return f.put(ctx, key, data, true /* createOnly */)
}

func (f *FileStore) put(ctx context.Context, key string, data []byte, createOnly bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateKey(key); err != nil {
		return err
	}
	defer f.lockKey(key)()

	dst := f.dataPath(key)
	if createOnly {
		_, statErr := os.Stat(dst)
		if statErr == nil {
			return ErrPreconditionFailed
		}
		if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("stat %q: %w", key, statErr)
		}
	}

	if err := os.MkdirAll(filepath.Dir(dst), fileStoreDirPerm); err != nil {
		return fmt.Errorf("creating parent directory for %q: %w", key, err)
	}
	if err := f.atomicWriteFile(dst, data, createOnly); err != nil {
		if errors.Is(err, ErrPreconditionFailed) {
			return ErrPreconditionFailed
		}
		return fmt.Errorf("writing %q: %w", key, err)
	}
	return nil
}

// atomicWriteFile writes data to a temporary file under .tmp, fsyncs it,
// publishes it to dst (using os.Link for createOnly with os.Rename fallback
// for FUSE/ObjectFS mounts), and fsyncs the parent directory.
func (f *FileStore) atomicWriteFile(dst string, data []byte, createOnly bool) error {
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Errorf("generating temp filename: %w", err)
	}
	tmpPath := filepath.Join(f.tmpDir, hex.EncodeToString(rnd[:])+".tmp")
	tf, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, fileStoreFilePerm)
	if err != nil {
		return fmt.Errorf("creating temp file: %w", err)
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tf.Write(data); err != nil {
		_ = tf.Close()
		return err
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		return err
	}
	if err := tf.Close(); err != nil {
		return err
	}

	if createOnly {
		err := os.Link(tmpPath, dst)
		if err == nil {
			_ = os.Remove(tmpPath)
			cleanupTmp = false
			return syncDir(filepath.Dir(dst))
		}
		if errors.Is(err, os.ErrExist) {
			return ErrPreconditionFailed
		}
		// FUSE / ObjectFS mounts may not support hard links; fall back to
		// atomic rename while holding the per-key lock.
		if !errors.Is(err, syscall.ENOTSUP) && !errors.Is(err, syscall.ENOSYS) && !errors.Is(err, syscall.EPERM) {
			return err
		}
	}

	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	cleanupTmp = false
	return syncDir(filepath.Dir(dst))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	// Some FUSE mounts do not support fsync on directories.
	if syncErr != nil && !errors.Is(syncErr, syscall.EINVAL) && !errors.Is(syncErr, syscall.ENOTSUP) && !errors.Is(syncErr, syscall.ENOSYS) {
		return syncErr
	}
	return closeErr
}

func (f *FileStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateKey(key); err != nil {
		return err
	}
	defer f.lockKey(key)()

	dst := f.dataPath(key)
	err := os.Remove(dst)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("deleting %q: %w", key, err)
	}
	if err := syncDir(filepath.Dir(dst)); err != nil {
		return fmt.Errorf("syncing directory after deleting %q: %w", key, err)
	}
	return nil
}
