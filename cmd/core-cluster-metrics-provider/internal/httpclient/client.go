// Package httpclient provides a hardened HTTP client for metric fetchers with
// response size limits and redirect blocking.
package httpclient

import (
	"fmt"
	"io"
	"net/http"
)

const (
	// DefaultMaxResponseSize is the default maximum HTTP response body size (5 MiB).
	DefaultMaxResponseSize int64 = 5 * 1024 * 1024
	// defaultMaxIdleConnsPerHost avoids TCP connection churn when many per-metric
	// scrapers query the same Prometheus backend concurrently.
	defaultMaxIdleConnsPerHost = 100
)

// Config configures the HTTP client built by New.
type Config struct {
	// MaxResponseSize caps the number of bytes read from any single response
	// body. If <= 0, DefaultMaxResponseSize is used.
	MaxResponseSize int64
	// Transport is the underlying RoundTripper. If nil, a cloned
	// http.DefaultTransport with raised MaxIdleConnsPerHost is used.
	Transport http.RoundTripper
}

// New creates an HTTP client that blocks redirects and enforces a maximum
// response body size. Request timeouts are governed by the caller's context.
func New(cfg Config) *http.Client {
	maxSize := cfg.MaxResponseSize
	if maxSize <= 0 {
		maxSize = DefaultMaxResponseSize
	}
	base := cfg.Transport
	if base == nil {
		if dt, ok := http.DefaultTransport.(*http.Transport); ok {
			t := dt.Clone()
			t.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
			if t.MaxIdleConns < defaultMaxIdleConnsPerHost {
				t.MaxIdleConns = defaultMaxIdleConnsPerHost
			}
			base = t
		} else {
			base = http.DefaultTransport
		}
	}
	return &http.Client{
		Transport: &limitRoundTripper{
			base:    base,
			maxSize: maxSize,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

type limitRoundTripper struct {
	base    http.RoundTripper
	maxSize int64
}

func (rt *limitRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.ContentLength > rt.maxSize {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, fmt.Errorf("response content length %d exceeds maximum size of %d bytes", resp.ContentLength, rt.maxSize)
	}
	if resp.Body != nil {
		resp.Body = &limitedReadCloser{
			rc:      resp.Body,
			maxSize: rt.maxSize,
		}
	}
	return resp, nil
}

// CloseIdleConnections forwards idle connection cleanup to the underlying
// transport so http.Client.CloseIdleConnections works through the wrapper.
func (rt *limitRoundTripper) CloseIdleConnections() {
	if ci, ok := rt.base.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

// limitedReadCloser wraps a response body and returns an error if more than
// maxSize bytes are read.
type limitedReadCloser struct {
	rc      io.ReadCloser
	maxSize int64
	read    int64
}

func (l *limitedReadCloser) Read(p []byte) (int, error) {
	if l.read > l.maxSize {
		return 0, fmt.Errorf("response body exceeds maximum size of %d bytes", l.maxSize)
	}
	remaining := l.maxSize - l.read
	if int64(len(p)) > remaining {
		p = p[:remaining+1]
	}
	n, err := l.rc.Read(p)
	l.read += int64(n)
	if l.read > l.maxSize {
		excess := int(l.read - l.maxSize)
		return max(0, n-excess), fmt.Errorf("response body exceeds maximum size of %d bytes", l.maxSize)
	}
	return n, err
}

func (l *limitedReadCloser) Close() error {
	return l.rc.Close()
}
