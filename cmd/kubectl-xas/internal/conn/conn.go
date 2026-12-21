// Package conn handles connecting to xas-server either directly via explicit
// addresses or via in-process Kubernetes port-forwarding from kubeconfig.
package conn

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
)

const (
	// DefaultServerNamespace is the default namespace where xas-server runs.
	DefaultServerNamespace = "xas-system"
	// DefaultServerSelector is the default pod selector for xas-server.
	DefaultServerSelector = "app=xas-server"
	// DefaultGRPCPort is the default xas-server gRPC container port.
	DefaultGRPCPort = 8080
	// DefaultHTTPPort is the default xas-server HTTP/metrics container port.
	DefaultHTTPPort = 9090

	maxPortForwardErrBytes = 4096
	portForwardDrainWait   = 250 * time.Millisecond
)

// ErrKubeconfig indicates that kubeconfig loading failed (e.g. missing file or
// unknown context) and should not be retried automatically by watch loops.
var ErrKubeconfig = errors.New("loading kubeconfig")

// Options configures how kubectl-xas discovers and connects to xas-server.
type Options struct {
	Kubeconfig      string
	Context         string
	Addr            string
	HTTPAddr        string
	ServerNamespace string
	ServerSelector  string
	GRPCPort        int
	HTTPPort        int
}

// Session holds active gRPC and/or HTTP connections to xas-server and any
// underlying port-forward tunnel. Callers must call Close when done.
type Session struct {
	GRPCClient  pb.XASServerClient
	HTTPBaseURL string
	HTTPClient  *http.Client
	Target      string
	PodReady    *bool

	tunnelDone <-chan struct{}
	tunnelErr  func() error

	closeOnce sync.Once
	closers   []func() error
}

// Done returns a channel that closes when an underlying port-forward tunnel
// terminates unexpectedly (or on Close). For direct connections without a
// port-forward tunnel, Done returns nil.
func (s *Session) Done() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.tunnelDone
}

// Err returns the terminal error of an underlying port-forward tunnel after
// Done closes, or nil if no tunnel error occurred.
func (s *Session) Err() error {
	if s == nil || s.tunnelErr == nil {
		return nil
	}
	return s.tunnelErr()
}

// SetTunnelMonitor attaches a tunnel completion signal and error getter to s.
func (s *Session) SetTunnelMonitor(done <-chan struct{}, errFn func() error) {
	s.tunnelDone = done
	s.tunnelErr = errFn
}

// Close releases all network connections and port-forward tunnels held by s.
func (s *Session) Close() error {
	if s == nil {
		return nil
	}
	var errs []error
	s.closeOnce.Do(func() {
		for i := len(s.closers) - 1; i >= 0; i-- {
			if err := s.closers[i](); err != nil {
				errs = append(errs, err)
			}
		}
	})
	return errors.Join(errs...)
}

// DefaultNamespace returns the active kubeconfig context namespace, falling
// back to "default" when unset or when kubeconfig cannot be loaded.
func DefaultNamespace(opts Options) string {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if opts.Kubeconfig != "" {
		loadingRules.ExplicitPath = opts.Kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{}
	if opts.Context != "" {
		overrides.CurrentContext = opts.Context
	}
	cfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
	ns, _, err := cfg.Namespace()
	if err != nil || ns == "" {
		return "default"
	}
	return ns
}

// DialGRPC opens a gRPC session to xas-server via --addr or port-forwarding.
func DialGRPC(ctx context.Context, opts Options) (*Session, error) {
	if opts.Addr != "" {
		return dialDirectGRPC(opts.Addr)
	}
	return dialPortForward(ctx, opts, true /* wantGRPC */, false /* wantHTTP */, false /* allowUnready */, 0)
}

// DialHTTP opens an HTTP session to xas-server via --http-addr or port-forwarding.
func DialHTTP(ctx context.Context, opts Options, allowUnready bool) (*Session, error) {
	if opts.HTTPAddr != "" {
		baseURL := normalizeHTTPAddr(opts.HTTPAddr)
		client, closeIdle := newHTTPClient()
		return &Session{
			HTTPBaseURL: baseURL,
			HTTPClient:  client,
			Target:      baseURL,
			closers:     []func() error{closeIdle},
		}, nil
	}
	return dialPortForward(ctx, opts, false /* wantGRPC */, true /* wantHTTP */, allowUnready, 0)
}

// DialBoth opens both gRPC and HTTP sessions to xas-server. When direct
// addresses are set, only the configured transport(s) are connected; otherwise a
// single port-forward session forwards both ports.
func DialBoth(ctx context.Context, opts Options, allowUnready bool) (*Session, error) {
	if opts.Addr != "" || opts.HTTPAddr != "" {
		s := &Session{}
		var targets []string
		if opts.Addr != "" {
			grpcSess, err := dialDirectGRPC(opts.Addr)
			if err != nil {
				return nil, err
			}
			s.GRPCClient = grpcSess.GRPCClient
			s.closers = append(s.closers, grpcSess.Close)
			targets = append(targets, "grpc="+opts.Addr)
		}
		if opts.HTTPAddr != "" {
			baseURL := normalizeHTTPAddr(opts.HTTPAddr)
			client, closeIdle := newHTTPClient()
			s.HTTPBaseURL = baseURL
			s.HTTPClient = client
			s.closers = append(s.closers, closeIdle)
			targets = append(targets, "http="+baseURL)
		}
		s.Target = strings.Join(targets, ", ")
		return s, nil
	}
	return dialPortForward(ctx, opts, true /* wantGRPC */, true /* wantHTTP */, allowUnready, 0)
}

// PortForwardHTTP opens a port-forward to xas-server's HTTP port bound to
// localPort (0 selects an ephemeral port). When --http-addr is set, it returns
// the direct URL without creating a tunnel.
func PortForwardHTTP(ctx context.Context, opts Options, localPort int) (*Session, error) {
	if opts.HTTPAddr != "" {
		baseURL := normalizeHTTPAddr(opts.HTTPAddr)
		client, closeIdle := newHTTPClient()
		return &Session{
			HTTPBaseURL: baseURL,
			HTTPClient:  client,
			Target:      baseURL,
			closers:     []func() error{closeIdle},
		}, nil
	}
	return dialPortForward(ctx, opts, false /* wantGRPC */, true /* wantHTTP */, true /* allowUnready */, localPort)
}

func newHTTPClient() (*http.Client, func() error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	return &http.Client{Transport: tr}, func() error {
		tr.CloseIdleConnections()
		return nil
	}
}

func dialDirectGRPC(addr string) (*Session, error) {
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("connecting to xas-server gRPC at %s: %w", addr, err)
	}
	return &Session{
		GRPCClient: pb.NewXASServerClient(cc),
		Target:     addr,
		closers:    []func() error{cc.Close},
	}, nil
}

func normalizeHTTPAddr(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/")
	}
	return "http://" + strings.TrimRight(addr, "/")
}

func dialPortForward(ctx context.Context, opts Options, wantGRPC, wantHTTP, allowUnready bool, httpLocalPort int) (*Session, error) {
	addrFlagHint := "--addr"
	if !wantGRPC && wantHTTP {
		addrFlagHint = "--http-addr"
	} else if wantGRPC && wantHTTP {
		addrFlagHint = "--addr/--http-addr"
	}
	restCfg, err := loadRestConfig(opts, addrFlagHint)
	if err != nil {
		return nil, err
	}
	clientset, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("creating kubernetes client: %w", err)
	}

	serverNS := opts.ServerNamespace
	if serverNS == "" {
		serverNS = DefaultServerNamespace
	}
	selector := opts.ServerSelector
	if selector == "" {
		selector = DefaultServerSelector
	}
	grpcPort := opts.GRPCPort
	if grpcPort <= 0 {
		grpcPort = DefaultGRPCPort
	}
	httpPort := opts.HTTPPort
	if httpPort <= 0 {
		httpPort = DefaultHTTPPort
	}

	podList, err := clientset.CoreV1().Pods(serverNS).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("listing xas-server pods in namespace %q (selector %q): %w", serverNS, selector, err)
	}
	pod, ready, err := selectServerPod(podList.Items, allowUnready)
	if err != nil {
		return nil, fmt.Errorf("%w (namespace=%q selector=%q; pass %s or --server-namespace to override)", err, serverNS, selector, addrFlagHint)
	}

	var portSpecs []string
	grpcIdx, httpIdx := -1, -1
	if wantGRPC {
		grpcIdx = len(portSpecs)
		portSpecs = append(portSpecs, fmt.Sprintf("0:%d", grpcPort))
	}
	if wantHTTP {
		httpIdx = len(portSpecs)
		portSpecs = append(portSpecs, fmt.Sprintf("%d:%d", httpLocalPort, httpPort))
	}

	tun, err := startPortForward(ctx, restCfg, clientset, pod.Namespace, pod.Name, portSpecs)
	if err != nil {
		return nil, fmt.Errorf("port-forwarding to pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}

	sess := &Session{
		Target:     fmt.Sprintf("pod %s/%s", pod.Namespace, pod.Name),
		PodReady:   new(ready),
		tunnelDone: tun.done,
		tunnelErr:  tun.err,
		closers:    []func() error{tun.stop},
	}

	if grpcIdx >= 0 {
		localAddr := fmt.Sprintf("127.0.0.1:%d", tun.ports[grpcIdx].Local)
		cc, err := grpc.NewClient(localAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			_ = sess.Close()
			return nil, fmt.Errorf("connecting to forwarded gRPC port %s: %w", localAddr, err)
		}
		sess.GRPCClient = pb.NewXASServerClient(cc)
		sess.closers = append(sess.closers, cc.Close)
	}
	if httpIdx >= 0 {
		client, closeIdle := newHTTPClient()
		sess.HTTPBaseURL = fmt.Sprintf("http://127.0.0.1:%d", tun.ports[httpIdx].Local)
		sess.HTTPClient = client
		sess.closers = append(sess.closers, closeIdle)
	}
	return sess, nil
}

func loadRestConfig(opts Options, addrFlagHint string) (*rest.Config, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if opts.Kubeconfig != "" {
		loadingRules.ExplicitPath = opts.Kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{}
	if opts.Context != "" {
		overrides.CurrentContext = opts.Context
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("%w (pass %s to connect directly): %w", ErrKubeconfig, addrFlagHint, err)
	}
	return cfg, nil
}

// boundedBuffer is a concurrency-safe io.Writer that retains up to limit bytes
// and silently discards further writes so concurrent port-forward error logging
// cannot race or grow unboundedly.
type boundedBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	limit int
}

func newBoundedBuffer(limit int) *boundedBuffer {
	return &boundedBuffer{limit: limit}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rem := b.limit - b.buf.Len(); rem > 0 {
		if len(p) > rem {
			b.buf.Write(p[:rem])
		} else {
			b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type contextRoundTripper struct {
	ctx  context.Context
	base http.RoundTripper
}

func (t contextRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.base.RoundTrip(req.WithContext(t.ctx))
}

type portForwardTunnel struct {
	ports []portforward.ForwardedPort
	done  <-chan struct{}
	err   func() error
	stop  func() error
}

func startPortForward(
	ctx context.Context,
	restCfg *rest.Config,
	clientset *kubernetes.Clientset,
	namespace, podName string,
	portSpecs []string,
) (*portForwardTunnel, error) {
	transport, upgrader, err := spdy.RoundTripperFor(restCfg)
	if err != nil {
		return nil, fmt.Errorf("creating SPDY round tripper: %w", err)
	}
	reqURL := clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(namespace).
		Name(podName).
		SubResource("portforward").
		URL()

	dialCtx, cancelDial := context.WithCancel(context.Background())
	httpClient := &http.Client{
		Transport: contextRoundTripper{ctx: dialCtx, base: transport},
	}
	dialer := spdy.NewDialer(upgrader, httpClient, http.MethodPost, reqURL)

	stopCh := make(chan struct{})
	readyCh := make(chan struct{})
	doneCh := make(chan struct{})
	errOut := newBoundedBuffer(maxPortForwardErrBytes)

	pf, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, portSpecs, stopCh, readyCh, io.Discard, errOut)
	if err != nil {
		cancelDial()
		return nil, fmt.Errorf("initializing port-forwarder: %w", err)
	}

	var (
		mu       sync.Mutex
		exitErr  error
		stopOnce sync.Once
	)
	stopForward := func() {
		stopOnce.Do(func() {
			close(stopCh)
			cancelDial()
		})
	}
	getExitErr := func() error {
		mu.Lock()
		defer mu.Unlock()
		return exitErr
	}

	go func() {
		defer close(doneCh)
		err := pf.ForwardPorts()
		if err != nil {
			if detail := strings.TrimSpace(errOut.String()); detail != "" {
				err = fmt.Errorf("%w (%s)", err, detail)
			}
		}
		mu.Lock()
		exitErr = err
		mu.Unlock()
	}()

	select {
	case <-readyCh:
	case <-doneCh:
		cancelDial()
		return nil, getExitErr()
	case <-ctx.Done():
		stopForward()
		drain := time.NewTimer(portForwardDrainWait)
		select {
		case <-doneCh:
		case <-drain.C:
		}
		drain.Stop()
		return nil, ctx.Err()
	}

	ports, err := pf.GetPorts()
	if err != nil {
		stopForward()
		drain := time.NewTimer(portForwardDrainWait)
		select {
		case <-doneCh:
		case <-drain.C:
		}
		drain.Stop()
		return nil, fmt.Errorf("reading forwarded ports: %w", err)
	}

	return &portForwardTunnel{
		ports: ports,
		done:  doneCh,
		err:   getExitErr,
		stop: func() error {
			stopForward()
			drain := time.NewTimer(portForwardDrainWait)
			select {
			case <-doneCh:
			case <-drain.C:
			}
			drain.Stop()
			return nil
		},
	}, nil
}

// selectServerPod chooses a Running pod from pods, preferring Ready pods and
// breaking ties by newest CreationTimestamp then pod name. When allowUnready is
// false, only Ready pods are eligible.
func selectServerPod(pods []corev1.Pod, allowUnready bool) (*corev1.Pod, bool, error) {
	var readyPods, runningPods []corev1.Pod
	for _, p := range pods {
		if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
			continue
		}
		if isPodReady(&p) {
			readyPods = append(readyPods, p)
		} else {
			runningPods = append(runningPods, p)
		}
	}

	sortNewest := func(a, b corev1.Pod) int {
		if c := b.CreationTimestamp.Time.Compare(a.CreationTimestamp.Time); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	}

	if len(readyPods) > 0 {
		slices.SortFunc(readyPods, sortNewest)
		return &readyPods[0], true, nil
	}
	if allowUnready && len(runningPods) > 0 {
		slices.SortFunc(runningPods, sortNewest)
		return &runningPods[0], false, nil
	}
	if len(runningPods) > 0 {
		return nil, false, fmt.Errorf("no Ready xas-server pod found (%d Running but not Ready)", len(runningPods))
	}
	return nil, false, errors.New("no Running xas-server pod found")
}

func isPodReady(p *corev1.Pod) bool {
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}
