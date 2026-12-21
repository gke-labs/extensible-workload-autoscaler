package persistence

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func runBlobStoreConformance(t *testing.T, newStore func(t *testing.T) BlobStore) {
	t.Helper()

	t.Run("get_missing_returns_not_found", func(t *testing.T) {
		b := newStore(t)
		_, err := b.Get(t.Context(), "missing.pb")
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("Get(missing) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("put_and_overwrite", func(t *testing.T) {
		b := newStore(t)
		key := "vshards/0001/state.pb.gz"
		if err := b.Put(t.Context(), key, []byte("v1")); err != nil {
			t.Fatalf("Put(v1) error = %v", err)
		}
		got, err := b.Get(t.Context(), key)
		if err != nil {
			t.Fatalf("Get(v1) error = %v", err)
		}
		if string(got) != "v1" {
			t.Errorf("Get(v1) = %q, want \"v1\"", got)
		}

		if err := b.Put(t.Context(), key, []byte("v2")); err != nil {
			t.Fatalf("Put(v2) error = %v", err)
		}
		got2, err := b.Get(t.Context(), key)
		if err != nil {
			t.Fatalf("Get(v2) error = %v", err)
		}
		if string(got2) != "v2" {
			t.Errorf("Get(v2) = %q, want \"v2\"", got2)
		}
	})

	t.Run("put_if_not_exists", func(t *testing.T) {
		b := newStore(t)
		key := "metadata.pb"
		if err := b.PutIfNotExists(t.Context(), key, []byte("v1")); err != nil {
			t.Fatalf("PutIfNotExists(first) error = %v", err)
		}
		if err := b.PutIfNotExists(t.Context(), key, []byte("v2")); !errors.Is(err, ErrPreconditionFailed) {
			t.Errorf("PutIfNotExists(second) error = %v, want ErrPreconditionFailed", err)
		}

		got, err := b.Get(t.Context(), key)
		if err != nil {
			t.Fatalf("Get() error = %v", err)
		}
		if string(got) != "v1" {
			t.Errorf("Get() = %q, want \"v1\"", got)
		}
	})

	t.Run("delete_idempotent", func(t *testing.T) {
		b := newStore(t)
		key := "vshards/0001/state.pb.gz"
		if err := b.Put(t.Context(), key, []byte("payload")); err != nil {
			t.Fatalf("Put() error = %v", err)
		}
		if err := b.Delete(t.Context(), key); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		if _, err := b.Get(t.Context(), key); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get() after Delete error = %v, want ErrNotFound", err)
		}
		if err := b.Delete(t.Context(), key); err != nil {
			t.Errorf("Second Delete() error = %v, want nil", err)
		}
	})

	t.Run("invalid_keys_rejected", func(t *testing.T) {
		b := newStore(t)
		for _, bad := range []string{"", "/leading", "trailing/", "../escape", "a/../b", "a//b", "a\\b", "a\x00b"} {
			if _, err := b.Get(t.Context(), bad); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("Get(%q) error = %v, want ErrInvalidKey", bad, err)
			}
			if err := b.Put(t.Context(), bad, []byte("x")); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("Put(%q) error = %v, want ErrInvalidKey", bad, err)
			}
			if err := b.PutIfNotExists(t.Context(), bad, []byte("x")); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("PutIfNotExists(%q) error = %v, want ErrInvalidKey", bad, err)
			}
			if err := b.Delete(t.Context(), bad); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("Delete(%q) error = %v, want ErrInvalidKey", bad, err)
			}
		}
	})

	t.Run("cancelled_context_rejected", func(t *testing.T) {
		b := newStore(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := b.Get(ctx, "metadata.pb"); !errors.Is(err, context.Canceled) {
			t.Errorf("Get(cancelled) error = %v, want context.Canceled", err)
		}
		if err := b.Put(ctx, "metadata.pb", []byte("x")); !errors.Is(err, context.Canceled) {
			t.Errorf("Put(cancelled) error = %v, want context.Canceled", err)
		}
		if err := b.PutIfNotExists(ctx, "metadata.pb", []byte("x")); !errors.Is(err, context.Canceled) {
			t.Errorf("PutIfNotExists(cancelled) error = %v, want context.Canceled", err)
		}
		if err := b.Delete(ctx, "metadata.pb"); !errors.Is(err, context.Canceled) {
			t.Errorf("Delete(cancelled) error = %v, want context.Canceled", err)
		}
	})
}

func TestMemoryBlobStore(t *testing.T) {
	runBlobStoreConformance(t, func(t *testing.T) BlobStore {
		return NewMemoryBlobStore()
	})
}

func TestFileStore(t *testing.T) {
	runBlobStoreConformance(t, func(t *testing.T) BlobStore {
		fs, err := NewFileStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewFileStore() error = %v", err)
		}
		return fs
	})

	t.Run("sweeps_stale_tmp_files_on_init", func(t *testing.T) {
		dir := t.TempDir()
		tmpDir := filepath.Join(dir, fileStoreTmpDir)
		if err := os.MkdirAll(tmpDir, 0o750); err != nil {
			t.Fatal(err)
		}
		stale := filepath.Join(tmpDir, "leftover.tmp")
		if err := os.WriteFile(stale, []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewFileStore(dir); err != nil {
			t.Fatalf("NewFileStore() error = %v", err)
		}
		if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("Stale temp file still exists: stat err = %v", err)
		}
	})
}

// fakeGCSServer implements the subset of the GCS JSON API v1 used by
// cloud.google.com/go/storage (multipart uploads, JSON reads,
// ifGenerationMatch=0 create-only, and delete).
type fakeGCSServer struct {
	mu      sync.Mutex
	objects map[string][]byte
	nextGen uint64
}

func newFakeGCSServer(t *testing.T) (*httptest.Server, *fakeGCSServer) {
	t.Helper()
	srv := &fakeGCSServer{objects: make(map[string][]byte)}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/") && r.Method == http.MethodPost:
			name, body, err := readGCSUpload(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			ifGen := r.URL.Query().Get("ifGenerationMatch")

			srv.mu.Lock()
			_, exists := srv.objects[name]
			if ifGen == "0" && exists {
				srv.mu.Unlock()
				http.Error(w, `{"error":{"code":412,"message":"exists"}}`, http.StatusPreconditionFailed)
				return
			}
			srv.nextGen++
			gen := srv.nextGen
			srv.objects[name] = slices.Clone(body)
			srv.mu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"generation": strconv.FormatUint(gen, 10),
				"size":       strconv.Itoa(len(body)),
			})

		case strings.HasPrefix(r.URL.Path, "/storage/v1/b/") && strings.Contains(r.URL.Path, "/o/"):
			idx := strings.Index(r.URL.RawPath, "/o/")
			rawObj := ""
			if idx >= 0 {
				rawObj = r.URL.RawPath[idx+3:]
			} else {
				idx = strings.Index(r.URL.Path, "/o/")
				rawObj = r.URL.Path[idx+3:]
			}
			key, err := url.PathUnescape(rawObj)
			if err != nil {
				http.Error(w, "bad escape", http.StatusBadRequest)
				return
			}
			switch r.Method {
			case http.MethodGet:
				srv.mu.Lock()
				data, ok := srv.objects[key]
				srv.mu.Unlock()
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				_, _ = w.Write(data)
			case http.MethodDelete:
				srv.mu.Lock()
				_, ok := srv.objects[key]
				delete(srv.objects, key)
				srv.mu.Unlock()
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	t.Cleanup(ts.Close)
	return ts, srv
}

func readGCSUpload(r *http.Request) (string, []byte, error) {
	if r.URL.Query().Get("uploadType") != "multipart" {
		body, err := io.ReadAll(r.Body)
		return r.URL.Query().Get("name"), body, err
	}
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return "", nil, err
	}
	mr := multipart.NewReader(r.Body, params["boundary"])
	metaPart, err := mr.NextPart()
	if err != nil {
		return "", nil, err
	}
	var meta struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(metaPart).Decode(&meta); err != nil {
		return "", nil, err
	}
	dataPart, err := mr.NextPart()
	if err != nil {
		return "", nil, err
	}
	body, err := io.ReadAll(dataPart)
	return meta.Name, body, err
}

func TestGCSStore(t *testing.T) {
	runBlobStoreConformance(t, func(t *testing.T) BlobStore {
		gcsSrv, _ := newFakeGCSServer(t)
		store, err := NewGCSStore(t.Context(), GCSConfig{
			Bucket:     "test-bucket",
			Prefix:     "xas/prod",
			Endpoint:   gcsSrv.URL,
			HTTPClient: gcsSrv.Client(),
		})
		if err != nil {
			t.Fatalf("NewGCSStore() error = %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	})

	t.Run("prefix_normalization", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			prefix  string
			wantKey string
		}{
			{name: "strips_leading_and_trailing_slashes", prefix: "/xas/prod/", wantKey: "xas/prod/metadata.pb"},
			{name: "empty_prefix", prefix: "", wantKey: "metadata.pb"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gcsSrv, fake := newFakeGCSServer(t)
				st, err := NewGCSStore(t.Context(), GCSConfig{
					Bucket:     "test-bucket",
					Prefix:     tc.prefix,
					Endpoint:   gcsSrv.URL,
					HTTPClient: gcsSrv.Client(),
				})
				if err != nil {
					t.Fatalf("NewGCSStore() error = %v", err)
				}
				t.Cleanup(func() { _ = st.Close() })

				if err := st.Put(t.Context(), "metadata.pb", []byte("meta")); err != nil {
					t.Fatalf("Put() error = %v", err)
				}
				fake.mu.Lock()
				_, exists := fake.objects[tc.wantKey]
				keys := make([]string, 0, len(fake.objects))
				for k := range fake.objects {
					keys = append(keys, k)
				}
				fake.mu.Unlock()
				if !exists {
					t.Errorf("Stored keys = %v, want %q", keys, tc.wantKey)
				}
			})
		}
	})

	t.Run("http_emulator_endpoint_disables_auth", func(t *testing.T) {
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "/nonexistent/creds.json")
		t.Setenv("STORAGE_EMULATOR_HOST", "")
		gcsSrv, _ := newFakeGCSServer(t)
		store, err := NewGCSStore(t.Context(), GCSConfig{
			Bucket:   "test-bucket",
			Prefix:   "kind",
			Endpoint: gcsSrv.URL,
		})
		if err != nil {
			t.Fatalf("NewGCSStore(http emulator) error = %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })

		if err := store.PutIfNotExists(t.Context(), "metadata.pb", []byte("meta")); err != nil {
			t.Fatalf("PutIfNotExists() error = %v", err)
		}
		got, err := store.Get(t.Context(), "metadata.pb")
		if err != nil || string(got) != "meta" {
			t.Fatalf("Get() = (%q, %v), want (\"meta\", nil)", got, err)
		}
	})

	t.Run("endpoint_normalization", func(t *testing.T) {
		for _, tc := range []struct {
			raw      string
			wantEP   string
			wantHTTP bool
			wantErr  bool
		}{
			{raw: "http://fake-gcs-server:4443", wantEP: "http://fake-gcs-server:4443/storage/v1/", wantHTTP: true},
			{raw: "http://fake-gcs-server:4443/", wantEP: "http://fake-gcs-server:4443/storage/v1/", wantHTTP: true},
			{raw: "http://fake-gcs-server:4443/storage/v1", wantEP: "http://fake-gcs-server:4443/storage/v1/", wantHTTP: true},
			{raw: "https://storage.googleapis.com", wantEP: "https://storage.googleapis.com/storage/v1/", wantHTTP: false},
			{raw: "ftp://example.com", wantErr: true},
			{raw: "http://", wantErr: true},
		} {
			ep, isHTTP, err := normalizeGCSEndpoint(tc.raw)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("normalizeGCSEndpoint(%q) err = %v, wantErr %v", tc.raw, err, tc.wantErr)
				continue
			}
			if !tc.wantErr && (ep != tc.wantEP || isHTTP != tc.wantHTTP) {
				t.Errorf("normalizeGCSEndpoint(%q) = (%q, %v), want (%q, %v)", tc.raw, ep, isHTTP, tc.wantEP, tc.wantHTTP)
			}
		}
	})
}
