package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	clientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned"
)

// The integration tests run the provider through main.go's run function
// (informers, node-name field selector, event handlers, and provider loop)
// against an envtest Kubernetes API server, a fake xAS Server serving gRPC on
// a local port, and kubelet and Prometheus endpoints served by httptest. They
// use real time: their goroutines block on network I/O, which synctest can't
// handle.

const (
	envtestK8sVersion  = "1.33.0"
	integrationTimeout = 10 * time.Second
	// eventTimeout is shorter than the 5 s periodic reconcile interval so
	// event-driven tests fail if the event handlers don't trigger a reconcile.
	eventTimeout = 3 * time.Second

	kubeletBody = `# TYPE container_memory_working_set_bytes gauge
container_memory_working_set_bytes{namespace="default",pod="web-1",container="main"} 1024
`
	prometheusBody = `# TYPE queue_size gauge
queue_size{queue="a"} 42
`
)

var (
	testKubeClient kubernetes.Interface
	testXASClient  clientset.Interface

	// wantWebSamples are the samples of the web policy's pod.
	wantWebSamples = map[string]ingestedSample{
		"default/web web-1/main mem": {Value: 1024, Labels: map[string]string{"kubernetes.io/hostname": "node-1"}},
		"default/web web-1/ queue":   {Value: 42, Labels: map[string]string{"queue": "a"}},
	}
)

type ingestedSample struct {
	Value  float64
	Labels map[string]string
}

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	assetsDir, err := resolveEnvtestAssets()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to locate envtest binaries: %v\n", err)
		return 1
	}

	testEnv := &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../manifests/crd"},
		BinaryAssetsDirectory: assetsDir,
	}

	cfg, err := testEnv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start envtest environment: %v\n", err)
		return 1
	}
	defer func() {
		if stopErr := testEnv.Stop(); stopErr != nil {
			fmt.Fprintf(os.Stderr, "Failed to stop envtest environment: %v\n", stopErr)
		}
	}()

	testKubeClient, err = kubernetes.NewForConfig(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create kubernetes clientset: %v\n", err)
		return 1
	}

	testXASClient, err = clientset.NewForConfig(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create xas clientset: %v\n", err)
		return 1
	}

	return m.Run()
}

func resolveEnvtestAssets() (string, error) {
	if assets := os.Getenv("KUBEBUILDER_ASSETS"); assets != "" {
		return assets, nil
	}
	cmd := exec.Command("bash", "../../hack/run-tool.sh", "setup-envtest", "use", "--print", "path", envtestK8sVersion)
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return "", fmt.Errorf("setup-envtest failed: %w\n%s", err, string(exitErr.Stderr))
		}
		return "", fmt.Errorf("setup-envtest failed: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// fakeXASServer is an xAS Server that serves a configurable list of policies
// and records the IngestMetrics requests it accepts.
type fakeXASServer struct {
	pb.UnimplementedXASServerServer

	mu         sync.Mutex
	policies   []*pb.Policy
	listCalls  int
	listSignal chan struct{}
	ingested   []*pb.IngestMetricsRequest
	// changed is signaled, without blocking, on every accepted request.
	changed chan struct{}
}

func newFakeXASServer(policies ...*pb.Policy) *fakeXASServer {
	return &fakeXASServer{
		policies:   policies,
		listSignal: make(chan struct{}, 1),
		changed:    make(chan struct{}, 1),
	}
}

func (s *fakeXASServer) setPolicies(policies ...*pb.Policy) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.policies = policies
}

func (s *fakeXASServer) clearSamples() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ingested = nil
}

func (s *fakeXASServer) ListPolicies(context.Context, *pb.ListPoliciesRequest) (*pb.ListPoliciesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	select {
	case s.listSignal <- struct{}{}:
	default:
	}
	return pb.ListPoliciesResponse_builder{Policies: s.policies}.Build(), nil
}

func (s *fakeXASServer) waitForListPolicies(minCalls int, timeout time.Duration) error {
	deadline := time.After(timeout)
	for {
		s.mu.Lock()
		got := s.listCalls
		s.mu.Unlock()
		if got >= minCalls {
			return nil
		}
		select {
		case <-s.listSignal:
		case <-deadline:
			return fmt.Errorf("timed out waiting for %d ListPolicies calls, got %d", minCalls, got)
		}
	}
}

func (s *fakeXASServer) IngestMetrics(_ context.Context, req *pb.IngestMetricsRequest) (*pb.IngestMetricsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ingested = append(s.ingested, req)
	select {
	case s.changed <- struct{}{}:
	default:
	}
	return pb.IngestMetricsResponse_builder{Success: new(true)}.Build(), nil
}

// samples returns the value and labels of the samples ingested so far, keyed
// by "namespace/policy pod/container metric".
func (s *fakeXASServer) samples() map[string]ingestedSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	got := make(map[string]ingestedSample)
	for _, req := range s.ingested {
		for _, pm := range req.GetPolicyMetrics() {
			for _, b := range pm.GetBatches() {
				for _, sample := range b.GetSamples() {
					key := pm.GetNamespace() + "/" + pm.GetName() + " " + b.GetPodName() + "/" + b.GetContainerName() + " " + sample.GetName()
					got[key] = ingestedSample{
						Value:  sample.GetGauge(),
						Labels: sample.GetLabels(),
					}
				}
			}
		}
	}
	return got
}

// waitForSamples waits until the server has ingested a sample for every key
// of want, or timeout elapses.
func (s *fakeXASServer) waitForSamples(want map[string]ingestedSample, timeout time.Duration) (map[string]ingestedSample, error) {
	deadline := time.After(timeout)
	for {
		got := s.samples()
		complete := true
		for key := range want {
			if _, ok := got[key]; !ok {
				complete = false
			}
		}
		if complete {
			return got, nil
		}
		select {
		case <-s.changed:
		case <-deadline:
			return got, fmt.Errorf("timed out waiting for samples %v, got %v", want, got)
		}
	}
}

// serve serves the fake on a local port until the end of the test, and returns
// its address.
func (s *fakeXASServer) serve(t *testing.T) (string, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("listening: %w", err)
	}
	srv := grpc.NewServer()
	pb.RegisterXASServerServer(srv, s)
	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), nil
}

// serveMetrics serves a metrics endpoint, over TLS if tls is set, until the
// end of the test, and returns its port.
func serveMetrics(t *testing.T, body string, tls bool) (string, error) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	})
	var srv *httptest.Server
	if tls {
		srv = httptest.NewTLSServer(handler)
	} else {
		srv = httptest.NewServer(handler)
	}
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		return "", fmt.Errorf("parsing %q: %w", srv.URL, err)
	}
	return u.Port(), nil
}

func metricDef(name, providerName string, params map[string]string) *pb.MetricDefinition {
	return pb.MetricDefinition_builder{
		Name:     new(name),
		Provider: new(providerName),
		Params:   params,
	}.Build()
}

// webPolicy is a policy that reads the memory usage of its pods from the
// kubelet, and their queue size from their Prometheus endpoint.
func webPolicy() *pb.Policy {
	return pb.Policy_builder{
		Id:       pb.PolicyId_builder{Namespace: new("default"), Name: new("web")}.Build(),
		Selector: new("app=web"),
		Metrics: []*pb.MetricDefinition{
			metricDef("mem", "kubelet", map[string]string{"type": "memory"}),
			metricDef("queue", "prometheus", map[string]string{"metric": "queue_size"}),
		},
	}.Build()
}

func createRunningPod(ctx context.Context, t *testing.T, namespace, name, nodeName, ip string, labels map[string]string) (*corev1.Pod, error) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
			Labels:    labels,
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{
				{Name: "main", Image: "busybox"},
			},
		},
	}
	created, err := testKubeClient.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("creating pod %s/%s: %w", namespace, name, err)
	}
	t.Cleanup(func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := testKubeClient.CoreV1().Pods(namespace).Delete(delCtx, name, metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(0)),
		})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting pod %s/%s: %v", namespace, name, err)
		}
	})

	created.Status.Phase = corev1.PodRunning
	created.Status.PodIP = ip
	updated, err := testKubeClient.CoreV1().Pods(namespace).UpdateStatus(ctx, created, metav1.UpdateOptions{})
	if err != nil {
		return nil, fmt.Errorf("updating pod %s/%s status: %w", namespace, name, err)
	}
	return updated, nil
}

func createClass(ctx context.Context, t *testing.T, name, classType string, config map[string]string) error {
	class := &xasv1.MetricProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: xasv1.MetricProviderClassSpec{
			Type:   classType,
			Config: config,
		},
	}
	if _, err := testXASClient.XASV1().MetricProviderClasses().Create(ctx, class, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("creating MetricProviderClass %s: %w", name, err)
	}
	t.Cleanup(func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := testXASClient.XASV1().MetricProviderClasses().Delete(delCtx, name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting MetricProviderClass %s: %v", name, err)
		}
	})
	return nil
}

// startProvider creates the kubelet and prometheus provider classes in envtest
// and runs the provider of node "node-1" against server. It returns a function
// that stops the provider and waits for run to return.
func startProvider(t *testing.T, server *fakeXASServer, kubeletPayload, scrapeInterval string) (func() error, error) {
	ctx := t.Context()
	kubeletPort, err := serveMetrics(t, kubeletPayload, true /* tls */)
	if err != nil {
		return nil, err
	}
	prometheusPort, err := serveMetrics(t, prometheusBody, false /* tls */)
	if err != nil {
		return nil, err
	}
	serverAddr, err := server.serve(t)
	if err != nil {
		return nil, err
	}

	if err := createClass(ctx, t, "kubelet", "Kubelet", map[string]string{
		"port":           kubeletPort,
		"path":           "/metrics/resource",
		"scrapeInterval": scrapeInterval,
	}); err != nil {
		return nil, err
	}
	if err := createClass(ctx, t, "prometheus", "Prometheus", map[string]string{
		"port":           prometheusPort,
		"path":           "/metrics",
		"scrapeInterval": scrapeInterval,
	}); err != nil {
		return nil, err
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- run(runCtx, testKubeClient, testXASClient, serverAddr, "node-1", "127.0.0.1", "test-cluster")
	}()

	var stopOnce sync.Once
	var stopErr error
	stop := func() error {
		stopOnce.Do(func() {
			cancel()
			select {
			case stopErr = <-done:
			case <-time.After(integrationTimeout):
				stopErr = fmt.Errorf("run didn't return after the context was cancelled")
			}
		})
		return stopErr
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("stopping provider: %v", err)
		}
	})
	return stop, nil
}

// runProvider creates the web pod on node-1 and starts the provider.
func runProvider(t *testing.T, server *fakeXASServer, scrapeInterval string) (func() error, error) {
	if _, err := createRunningPod(t.Context(), t, "default", "web-1", "node-1", "127.0.0.1", map[string]string{"app": "web"}); err != nil {
		return nil, err
	}
	return startProvider(t, server, kubeletBody, scrapeInterval)
}

func TestProviderScrapesAndSends(t *testing.T) {
	server := newFakeXASServer(webPolicy())
	if _, err := runProvider(t, server, "1s"); err != nil {
		t.Fatalf("runProvider() = %v", err)
	}

	got, err := server.waitForSamples(wantWebSamples, integrationTimeout)
	if err != nil {
		t.Fatal(err)
	}

	if diff := cmp.Diff(wantWebSamples, got); diff != "" {
		t.Errorf("ingested samples mismatch (-want +got):\n%s", diff)
	}
}

func TestProviderShutdownLogsNoError(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	server := newFakeXASServer(webPolicy())
	stop, err := runProvider(t, server, "1s")
	if err != nil {
		t.Fatalf("runProvider() = %v", err)
	}
	if _, err := server.waitForSamples(wantWebSamples, integrationTimeout); err != nil {
		t.Fatal(err)
	}

	if err := stop(); err != nil {
		t.Fatalf("stop() = %v", err)
	}

	if strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("errors logged during the run or the shutdown:\n%s", logs.String())
	}
}

func TestProviderPodLifecycle(t *testing.T) {
	ctx := t.Context()
	// Create two non-matching pods: other-1 stays non-matching (proving its
	// samples are not ingested), while web-1 is relabeled to match.
	pod, err := createRunningPod(ctx, t, "default", "web-1", "node-1", "127.0.0.1", map[string]string{"app": "other"})
	if err != nil {
		t.Fatalf("createRunningPod(web-1) = %v", err)
	}
	if _, err := createRunningPod(ctx, t, "default", "other-1", "node-1", "127.0.0.1", map[string]string{"app": "other"}); err != nil {
		t.Fatalf("createRunningPod(other-1) = %v", err)
	}
	kubeletWithOther := kubeletBody + `container_memory_working_set_bytes{namespace="default",pod="other-1",container="main"} 2048
`
	server := newFakeXASServer(webPolicy())
	if _, err := startProvider(t, server, kubeletWithOther, "1s"); err != nil {
		t.Fatalf("startProvider() = %v", err)
	}
	// Wait for the initial reconcile with no matching pods.
	if err := server.waitForListPolicies(1, integrationTimeout); err != nil {
		t.Fatal(err)
	}

	// Relabel web-1 to match the policy; PodEventHandler must trigger a
	// reconcile well before the 5 s periodic tick.
	pod.Labels["app"] = "web"
	if _, err := testKubeClient.CoreV1().Pods("default").Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("updating pod labels: %v", err)
	}

	got, err := server.waitForSamples(wantWebSamples, eventTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(wantWebSamples, got); diff != "" {
		t.Errorf("ingested samples mismatch (-want +got):\n%s", diff)
	}
}

func TestProviderClassConfigChange(t *testing.T) {
	ctx := t.Context()
	updatedBody := `# TYPE queue_size gauge
queue_size{queue="b"} 99
`
	newPort, err := serveMetrics(t, updatedBody, false /* tls */)
	if err != nil {
		t.Fatalf("serveMetrics() = %v", err)
	}

	server := newFakeXASServer(webPolicy())
	// A 1 h scrape interval ensures the second scrape only happens because
	// updating the class restarts its scraper.
	if _, err := runProvider(t, server, "1h"); err != nil {
		t.Fatalf("runProvider() = %v", err)
	}
	if _, err := server.waitForSamples(wantWebSamples, integrationTimeout); err != nil {
		t.Fatal(err)
	}
	server.clearSamples()

	class, err := testXASClient.XASV1().MetricProviderClasses().Get(ctx, "prometheus", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting prometheus class: %v", err)
	}
	class.Spec.Config["port"] = newPort
	if _, err := testXASClient.XASV1().MetricProviderClasses().Update(ctx, class, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("updating prometheus class: %v", err)
	}

	// ClassEventHandler must trigger the restart well before the 5 s periodic
	// tick.
	wantUpdated := map[string]ingestedSample{
		"default/web web-1/ queue": {Value: 99, Labels: map[string]string{"queue": "b"}},
	}
	got, err := server.waitForSamples(wantUpdated, eventTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(wantUpdated, got); diff != "" {
		t.Errorf("ingested samples after class update mismatch (-want +got):\n%s", diff)
	}
}

func TestProviderIgnoresOtherNodePods(t *testing.T) {
	ctx := t.Context()
	if _, err := createRunningPod(ctx, t, "default", "web-1", "node-1", "127.0.0.1", map[string]string{"app": "web"}); err != nil {
		t.Fatalf("createRunningPod(web-1) = %v", err)
	}
	if _, err := createRunningPod(ctx, t, "default", "other-1", "node-2", "127.0.0.1", map[string]string{"app": "web"}); err != nil {
		t.Fatalf("createRunningPod(other-1) = %v", err)
	}
	kubeletWithOther := kubeletBody + `container_memory_working_set_bytes{namespace="default",pod="other-1",container="main"} 2048
`
	server := newFakeXASServer(webPolicy())
	if _, err := startProvider(t, server, kubeletWithOther, "1s"); err != nil {
		t.Fatalf("startProvider() = %v", err)
	}

	got, err := server.waitForSamples(wantWebSamples, integrationTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(wantWebSamples, got); diff != "" {
		t.Errorf("ingested samples mismatch (-want +got):\n%s", diff)
	}
}

func TestProviderPolicyChange(t *testing.T) {
	server := newFakeXASServer()
	if _, err := runProvider(t, server, "1s"); err != nil {
		t.Fatalf("runProvider() = %v", err)
	}
	// Wait for the initial reconcile with no policies.
	if err := server.waitForListPolicies(1, integrationTimeout); err != nil {
		t.Fatal(err)
	}

	server.setPolicies(webPolicy())

	got, err := server.waitForSamples(wantWebSamples, integrationTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(wantWebSamples, got); diff != "" {
		t.Errorf("ingested samples mismatch (-want +got):\n%s", diff)
	}
}
