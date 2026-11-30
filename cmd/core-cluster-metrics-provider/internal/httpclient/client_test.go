package httpclient

import (
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNew(t *testing.T) {
	t.Run("reads_response_within_limit", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("hello"))
		}))
		defer srv.Close()

		c := New(Config{MaxResponseSize: 10})
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatalf("Get() unexpected error: %v", err)
		}
		defer resp.Body.Close()

		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll() unexpected error: %v", err)
		}
		if string(got) != "hello" {
			t.Errorf("ReadAll() = %q, want %q", string(got), "hello")
		}
	})

	t.Run("reads_exact_boundary_known_content_length", func(t *testing.T) {
		payload := strings.Repeat("a", 10)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(payload))
		}))
		defer srv.Close()

		c := New(Config{MaxResponseSize: 10})
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatalf("Get() unexpected error: %v", err)
		}
		defer resp.Body.Close()

		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll() unexpected error: %v", err)
		}
		if string(got) != payload {
			t.Errorf("ReadAll() = %q, want %q", string(got), payload)
		}
	})

	t.Run("reads_exact_boundary_chunked", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			flusher, ok := w.(http.Flusher)
			_, _ = w.Write([]byte(strings.Repeat("a", 5)))
			if ok {
				flusher.Flush()
			}
			_, _ = w.Write([]byte(strings.Repeat("b", 5)))
		}))
		defer srv.Close()

		c := New(Config{MaxResponseSize: 10})
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatalf("Get() unexpected error: %v", err)
		}
		defer resp.Body.Close()

		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll() unexpected error: %v", err)
		}
		if want := "aaaaabbbbb"; string(got) != want {
			t.Errorf("ReadAll() = %q, want %q", string(got), want)
		}
	})

	t.Run("handles_max_int64_response_size_without_overflow", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("ok"))
		}))
		defer srv.Close()

		c := New(Config{MaxResponseSize: math.MaxInt64})
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatalf("Get() unexpected error: %v", err)
		}
		defer resp.Body.Close()

		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll() unexpected error: %v", err)
		}
		if string(got) != "ok" {
			t.Errorf("ReadAll() = %q, want %q", string(got), "ok")
		}
	})

	t.Run("defaults_non_positive_max_response_size", func(t *testing.T) {
		for _, size := range []int64{0, -10} {
			c := New(Config{MaxResponseSize: size})
			lrt, ok := c.Transport.(*limitRoundTripper)
			if !ok {
				t.Fatalf("Transport type = %T, want *limitRoundTripper", c.Transport)
			}
			if lrt.maxSize != DefaultMaxResponseSize {
				t.Errorf("New(MaxResponseSize=%d) maxSize = %d, want %d", size, lrt.maxSize, DefaultMaxResponseSize)
			}
		}
	})

	t.Run("rejects_response_exceeding_max_size_without_returning_overflow_bytes", func(t *testing.T) {
		// Use chunked streaming (unknown Content-Length) to exercise limitedReadCloser.
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			flusher, ok := w.(http.Flusher)
			_, _ = w.Write([]byte(strings.Repeat("a", 6)))
			if ok {
				flusher.Flush()
			}
			_, _ = w.Write([]byte(strings.Repeat("a", 5)))
		}))
		defer srv.Close()

		c := New(Config{MaxResponseSize: 10})
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatalf("Get() unexpected error: %v", err)
		}
		defer resp.Body.Close()

		got, err := io.ReadAll(resp.Body)
		if err == nil {
			t.Fatal("ReadAll() expected error for oversized response, got nil")
		}
		if len(got) > 10 {
			t.Errorf("ReadAll() returned %d bytes past limit 10", len(got))
		}
	})

	t.Run("rejects_oversized_content_length_immediately", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(strings.Repeat("a", 11)))
		}))
		defer srv.Close()

		c := New(Config{MaxResponseSize: 10})
		resp, err := c.Get(srv.URL)
		if err == nil {
			_ = resp.Body.Close()
			t.Fatal("Get() expected immediate error for oversized Content-Length, got nil")
		}
	})

	t.Run("clones_default_transport_with_raised_per_host_idle_pool", func(t *testing.T) {
		c := New(Config{})
		lrt, ok := c.Transport.(*limitRoundTripper)
		if !ok {
			t.Fatalf("Transport type = %T, want *limitRoundTripper", c.Transport)
		}
		tr, ok := lrt.base.(*http.Transport)
		if !ok {
			t.Fatalf("Base Transport type = %T, want *http.Transport", lrt.base)
		}
		if tr == http.DefaultTransport {
			t.Error("Expected cloned *http.Transport, got shared http.DefaultTransport")
		}
		if tr.MaxIdleConnsPerHost < defaultMaxIdleConnsPerHost {
			t.Errorf("MaxIdleConnsPerHost = %d, want >= %d", tr.MaxIdleConnsPerHost, defaultMaxIdleConnsPerHost)
		}
	})

	t.Run("blocks_redirects", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/redirect" {
				http.Redirect(w, r, "/target", http.StatusFound)
				return
			}
			_, _ = w.Write([]byte("target"))
		}))
		defer srv.Close()

		c := New(Config{})
		resp, err := c.Get(srv.URL + "/redirect")
		if err != nil {
			t.Fatalf("Get() unexpected error: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusFound {
			t.Errorf("StatusCode = %d, want %d", resp.StatusCode, http.StatusFound)
		}
	})

	t.Run("forwards_close_idle_connections", func(t *testing.T) {
		var closed bool
		base := &fakeCloseIdleTransport{onClose: func() { closed = true }}
		c := New(Config{Transport: base})
		c.CloseIdleConnections()
		if !closed {
			t.Error("CloseIdleConnections() did not forward to underlying transport")
		}
	})
}

type fakeCloseIdleTransport struct {
	onClose func()
}

func (f *fakeCloseIdleTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, nil
}

func (f *fakeCloseIdleTransport) CloseIdleConnections() {
	f.onClose()
}
