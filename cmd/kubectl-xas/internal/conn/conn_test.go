package conn

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestSelectServerPod(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	makePod := func(name string, phase corev1.PodPhase, ready bool, created time.Time, deleting bool) corev1.Pod {
		p := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "xas-system",
				CreationTimestamp: metav1.NewTime(created),
			},
			Status: corev1.PodStatus{Phase: phase},
		}
		if ready {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		}
		if deleting {
			now := metav1.NewTime(t0)
			p.DeletionTimestamp = &now
		}
		return p
	}

	tests := []struct {
		name         string
		pods         []corev1.Pod
		allowUnready bool
		wantPod      string
		wantReady    bool
		wantErr      bool
	}{
		{
			name:    "empty_list_errors",
			pods:    nil,
			wantErr: true,
		},
		{
			name: "prefers_newest_ready_pod_over_older_and_unready",
			pods: []corev1.Pod{
				makePod("old-ready", corev1.PodRunning, true /* ready */, t0, false /* deleting */),
				makePod("new-unready", corev1.PodRunning, false /* ready */, t0.Add(2*time.Minute), false /* deleting */),
				makePod("new-ready", corev1.PodRunning, true /* ready */, t0.Add(time.Minute), false /* deleting */),
				makePod("deleting-ready", corev1.PodRunning, true /* ready */, t0.Add(3*time.Minute), true /* deleting */),
			},
			wantPod:   "new-ready",
			wantReady: true,
		},
		{
			name: "unready_only_rejected_when_not_allowed",
			pods: []corev1.Pod{
				makePod("hydrating", corev1.PodRunning, false /* ready */, t0, false /* deleting */),
			},
			allowUnready: false,
			wantErr:      true,
		},
		{
			name: "unready_only_selected_when_allowed",
			pods: []corev1.Pod{
				makePod("pending", corev1.PodPending, false /* ready */, t0.Add(time.Minute), false /* deleting */),
				makePod("hydrating", corev1.PodRunning, false /* ready */, t0, false /* deleting */),
			},
			allowUnready: true,
			wantPod:      "hydrating",
			wantReady:    false,
		},
		{
			name: "equal_creation_time_breaks_tie_by_name",
			pods: []corev1.Pod{
				makePod("pod-b", corev1.PodRunning, true /* ready */, t0, false /* deleting */),
				makePod("pod-a", corev1.PodRunning, true /* ready */, t0, false /* deleting */),
			},
			wantPod:   "pod-a",
			wantReady: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pod, ready, err := selectServerPod(tc.pods, tc.allowUnready)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("selectServerPod() = (%v, %v, nil), want error", pod, ready)
				}
				return
			}
			if err != nil {
				t.Fatalf("selectServerPod() error = %v", err)
			}
			if pod.Name != tc.wantPod || ready != tc.wantReady {
				t.Errorf("selectServerPod() = (%q, %v), want (%q, %v)", pod.Name, ready, tc.wantPod, tc.wantReady)
			}
		})
	}
}

func TestNormalizeHTTPAddr(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{in: "127.0.0.1:9090", want: "http://127.0.0.1:9090"},
		{in: "http://localhost:9090/", want: "http://localhost:9090"},
		{in: "https://xas.example.com/", want: "https://xas.example.com"},
	}
	for _, tc := range tests {
		if got := normalizeHTTPAddr(tc.in); got != tc.want {
			t.Errorf("normalizeHTTPAddr(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestBoundedBufferConcurrentAndCap(t *testing.T) {
	b := newBoundedBuffer(64)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				msg := []byte("error line\n")
				n, err := b.Write(msg)
				if err != nil || n != len(msg) {
					t.Errorf("Write() = (%d, %v), want (%d, nil)", n, err, len(msg))
				}
			}
		}()
	}
	wg.Wait()
	got := b.String()
	if len(got) != 64 {
		t.Errorf("len(boundedBuffer) = %d, want 64", len(got))
	}
	if !strings.HasPrefix(got, "error line\n") {
		t.Errorf("boundedBuffer prefix = %q, want error line", got)
	}
}

func TestDialDirectAddressesAndCRDClient(t *testing.T) {
	t.Run("dial_grpc_direct", func(t *testing.T) {
		sess, err := DialGRPC(t.Context(), Options{Addr: "127.0.0.1:8080"})
		if err != nil {
			t.Fatalf("DialGRPC() error = %v", err)
		}
		defer func() { _ = sess.Close() }()
		if sess.GRPCClient == nil || sess.Target != "127.0.0.1:8080" || sess.Done() != nil {
			t.Errorf("Session = (grpc=%v, target=%q, done=%v), want direct session", sess.GRPCClient != nil, sess.Target, sess.Done())
		}
	})

	t.Run("dial_http_direct_uses_context_timeout_only", func(t *testing.T) {
		sess, err := DialHTTP(t.Context(), Options{HTTPAddr: "127.0.0.1:9090/"}, false /* allowUnready */)
		if err != nil {
			t.Fatalf("DialHTTP() error = %v", err)
		}
		defer func() { _ = sess.Close() }()
		if sess.HTTPClient == nil || sess.HTTPBaseURL != "http://127.0.0.1:9090" {
			t.Errorf("Session HTTPBaseURL = %q, want http://127.0.0.1:9090", sess.HTTPBaseURL)
		}
		if sess.HTTPClient.Timeout != 0 {
			t.Errorf("HTTPClient.Timeout = %v, want 0 (governed by request context)", sess.HTTPClient.Timeout)
		}
	})

	t.Run("dial_both_direct", func(t *testing.T) {
		sess, err := DialBoth(t.Context(), Options{Addr: "127.0.0.1:8080", HTTPAddr: "127.0.0.1:9090"}, true /* allowUnready */)
		if err != nil {
			t.Fatalf("DialBoth() error = %v", err)
		}
		defer func() { _ = sess.Close() }()
		if sess.GRPCClient == nil || sess.HTTPClient == nil || sess.HTTPBaseURL != "http://127.0.0.1:9090" {
			t.Errorf("DialBoth() missing client: grpc=%v http=%v url=%q", sess.GRPCClient != nil, sess.HTTPClient != nil, sess.HTTPBaseURL)
		}
	})

	t.Run("open_crd_client_skipped_with_direct_addr", func(t *testing.T) {
		c, err := OpenCRDClient(Options{Addr: "127.0.0.1:8080"})
		if err != nil || c != nil {
			t.Errorf("OpenCRDClient(direct addr) = (%v, %v), want (nil, nil)", c, err)
		}
	})
}

func TestSessionCloseAndDefaultNamespace(t *testing.T) {
	t.Run("nil_session_close_and_accessors", func(t *testing.T) {
		var s *Session
		if err := s.Close(); err != nil {
			t.Errorf("nil Session.Close() error = %v, want nil", err)
		}
		if s.Done() != nil || s.Err() != nil {
			t.Errorf("nil Session Done/Err = (%v, %v), want (nil, nil)", s.Done(), s.Err())
		}
	})

	t.Run("close_runs_reverse_order_joins_errors_and_is_idempotent", func(t *testing.T) {
		var order []int
		errA := errors.New("close-a")
		errB := errors.New("close-b")
		s := &Session{
			closers: []func() error{
				func() error { order = append(order, 1); return errA },
				func() error { order = append(order, 2); return nil },
				func() error { order = append(order, 3); return errB },
			},
		}
		err := s.Close()
		if !errors.Is(err, errA) || !errors.Is(err, errB) {
			t.Errorf("Session.Close() error = %v, want joined errA and errB", err)
		}
		if !slices.Equal(order, []int{3, 2, 1}) {
			t.Errorf("Session.Close() teardown order = %v, want [3 2 1]", order)
		}
		if err2 := s.Close(); err2 != nil {
			t.Errorf("Second Session.Close() error = %v, want nil", err2)
		}
		if len(order) != 3 {
			t.Errorf("Second Session.Close() re-invoked closers: order = %v", order)
		}
	})

	t.Run("default_namespace_reads_kubeconfig_context_and_falls_back", func(t *testing.T) {
		kubePath := filepath.Join(t.TempDir(), "kubeconfig")
		content := `apiVersion: v1
kind: Config
current-context: ctx-prod
clusters:
- name: c1
  cluster:
    server: https://127.0.0.1:6443
users:
- name: u1
  user: {}
contexts:
- name: ctx-prod
  context:
    cluster: c1
    user: u1
    namespace: prod-ns
- name: ctx-empty
  context:
    cluster: c1
    user: u1
`
		if err := os.WriteFile(kubePath, []byte(content), 0o600); err != nil {
			t.Fatalf("Failed to write kubeconfig: %v", err)
		}
		if got := DefaultNamespace(Options{Kubeconfig: kubePath}); got != "prod-ns" {
			t.Errorf("DefaultNamespace(ctx-prod) = %q, want prod-ns", got)
		}
		if got := DefaultNamespace(Options{Kubeconfig: kubePath, Context: "ctx-empty"}); got != "default" {
			t.Errorf("DefaultNamespace(ctx-empty) = %q, want default", got)
		}
		if got := DefaultNamespace(Options{Kubeconfig: filepath.Join(t.TempDir(), "missing")}); got != "default" {
			t.Errorf("DefaultNamespace(missing file) = %q, want default", got)
		}
		if _, err := DialGRPC(t.Context(), Options{Kubeconfig: filepath.Join(t.TempDir(), "missing")}); !errors.Is(err, ErrKubeconfig) {
			t.Errorf("DialGRPC(missing kubeconfig) error = %v, want errors.Is(ErrKubeconfig)", err)
		}
	})
}
