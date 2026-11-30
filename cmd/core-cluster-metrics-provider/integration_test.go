package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/config"
	clientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned"
)

// The integration tests exercise main.go's run function (proto config loading
// and live reload, metrics HTTP server, MetricProviderClass CRD informer,
// Manager, PromQL fetcher, and exporters) against a real envtest Kubernetes
// API server, a local gRPC fake xAS Server, and an httptest Prometheus server.

const (
	envtestK8sVersion  = "1.33.0"
	integrationTimeout = 10 * time.Second
)

var testXASClient clientset.Interface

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

type fakeXASServer struct {
	pb.UnimplementedXASServerServer

	mu         sync.Mutex
	policies   []*pb.Policy
	listCalls  int
	listCh     chan struct{}
	ingested   []*pb.IngestMetricsRequest
	ingestedCh chan struct{}
}

func newFakeXASServer(policies ...*pb.Policy) *fakeXASServer {
	return &fakeXASServer{
		policies:   policies,
		listCh:     make(chan struct{}, 1),
		ingestedCh: make(chan struct{}, 1),
	}
}

func (s *fakeXASServer) ListPolicies(_ context.Context, _ *pb.ListPoliciesRequest) (*pb.ListPoliciesResponse, error) {
	s.mu.Lock()
	s.listCalls++
	out := make([]*pb.Policy, len(s.policies))
	for i, p := range s.policies {
		out[i] = proto.CloneOf(p)
	}
	s.mu.Unlock()

	select {
	case s.listCh <- struct{}{}:
	default:
	}
	return pb.ListPoliciesResponse_builder{Policies: out}.Build(), nil
}

func (s *fakeXASServer) IngestMetrics(_ context.Context, req *pb.IngestMetricsRequest) (*pb.IngestMetricsResponse, error) {
	s.mu.Lock()
	s.ingested = append(s.ingested, proto.CloneOf(req))
	s.mu.Unlock()

	select {
	case s.ingestedCh <- struct{}{}:
	default:
	}
	return pb.IngestMetricsResponse_builder{Success: new(true)}.Build(), nil
}

func (s *fakeXASServer) waitForIngest(ctx context.Context, match func(*pb.IngestMetricsRequest) bool) (*pb.IngestMetricsRequest, error) {
	for {
		s.mu.Lock()
		for _, req := range s.ingested {
			if match(req) {
				s.mu.Unlock()
				return req, nil
			}
		}
		s.mu.Unlock()

		select {
		case <-s.ingestedCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *fakeXASServer) listCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listCalls
}

func (s *fakeXASServer) waitForListCalls(ctx context.Context, target int) error {
	for {
		if s.listCallCount() >= target {
			return nil
		}
		select {
		case <-s.listCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func startFakeGRPCServer(t *testing.T, srv *fakeXASServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listening for fake xAS server: %v", err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterXASServerServer(grpcServer, srv)
	go func() {
		_ = grpcServer.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func reserveFreePort(t *testing.T) int {
	t.Helper()
	lis, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("Reserving free port: %v", err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()
	return port
}

func createProviderClass(t *testing.T, name string, cfg map[string]string) {
	t.Helper()
	class := &xasv1.MetricProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: xasv1.MetricProviderClassSpec{
			Type:   "PromQL",
			Config: cfg,
		},
	}
	if _, err := testXASClient.XASV1().MetricProviderClasses().Create(t.Context(), class, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Creating MetricProviderClass %q: %v", name, err)
	}
	t.Cleanup(func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := testXASClient.XASV1().MetricProviderClasses().Delete(delCtx, name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("Deleting MetricProviderClass %q: %v", name, err)
		}
	})
}

func TestIntegrationRunConfigReloadMetricsAndCleanShutdown(t *testing.T) {
	// Capture logs to verify clean shutdown emits no ERROR logs.
	var logBuf bytes.Buffer
	var logMu sync.Mutex
	prevLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prevLogger) })

	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "scalar",
				"result":     []any{1700000000.0, "42.5"},
			},
		})
	}))
	t.Cleanup(promSrv.Close)

	createProviderClass(t, "promql-integ", map[string]string{
		"url":            promSrv.URL,
		"scrapeInterval": "1s",
		"scrapeTimeout":  "1s",
	})

	pol := pb.Policy_builder{
		Id: pb.PolicyId_builder{
			ClusterName: new("test-cluster"),
			Namespace:   new("default"),
			Name:        new("web"),
		}.Build(),
		Metrics: []*pb.MetricDefinition{
			pb.MetricDefinition_builder{
				Name:     new("queue_depth"),
				Provider: new("promql-integ"),
				Params:   map[string]string{"query": "sum(queue_depth)"},
				Gauge:    &pb.Gauge{},
			}.Build(),
		},
	}.Build()

	xasSrv := newFakeXASServer(pol)
	serverAddr := startFakeGRPCServer(t, xasSrv)
	metricsPort := reserveFreePort(t)

	configPath := filepath.Join(t.TempDir(), "config.yaml")
	writeConfig := func(syncInterval string) {
		t.Helper()
		content := fmt.Sprintf(
			"serverAddress: %q\nclusterName: \"test-cluster\"\nlogLevel: \"INFO\"\npolicySyncInterval: %q\nreconciliationDelay: \"0s\"\nmaxHttpResponseSize: 5242880\nmetricsPort: %d\n",
			serverAddr, syncInterval, metricsPort,
		)
		if err := os.WriteFile(configPath, []byte(content), 0o600); err != nil {
			t.Fatalf("Writing config file: %v", err)
		}
	}
	writeConfig("0.8s")

	conf, err := config.Load(configPath)
	if err != nil {
		t.Fatalf("config.Load() unexpected error: %v", err)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(&syncWriter{mu: &logMu, buf: &logBuf}, &slog.HandlerOptions{Level: conf})))

	runCtx, cancel := context.WithCancel(t.Context())
	var runErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		runErr = run(runCtx, conf, testXASClient)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(integrationTimeout):
			t.Error("Timed out waiting for provider cleanup")
		}
	})

	// 1. Verify end-to-end PromQL scrape and ingestion through real envtest CRD.
	waitCtx, cancelWait := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancelWait()
	_, err = xasSrv.waitForIngest(waitCtx, func(req *pb.IngestMetricsRequest) bool {
		for _, pm := range req.GetPolicyMetrics() {
			for _, b := range pm.GetBatches() {
				for _, s := range b.GetSamples() {
					if s.GetName() == "queue_depth" && s.GetGauge() == 42.5 {
						return true
					}
				}
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("Waiting for ingested PromQL metric: %v", err)
	}

	// 2. Verify /metrics endpoint serves self-observability metrics.
	metricsCtx, cancelMetrics := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancelMetrics()
	req, err := http.NewRequestWithContext(metricsCtx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/metrics", metricsPort), nil)
	if err != nil {
		t.Fatalf("Building /metrics request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /metrics unexpected error: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("Reading /metrics body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", resp.StatusCode)
	}
	if !strings.Contains(string(body), "xas_cluster_metrics_provider_manager_active_scrapers") {
		t.Errorf("/metrics output missing active_scrapers metric")
	}

	// 3. Verify live config reload takes effect in Manager without restart.
	// Reload from 0.8s to 0.05s, wait for the in-flight 0.8s timer to fire and
	// re-arm at 0.05s, then verify 6 further syncs arrive within 1.5s
	// (~0.3s at 0.05s vs >=4.8s at 0.8s).
	writeConfig("0.05s")
	conf.Reload()
	if got := conf.PolicySyncInterval(); got != 50*time.Millisecond {
		t.Fatalf("Reloaded PolicySyncInterval() = %v, want 50ms", got)
	}
	beforeArm := xasSrv.listCallCount()
	armCtx, cancelArm := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancelArm()
	if err := xasSrv.waitForListCalls(armCtx, beforeArm+1); err != nil {
		t.Fatalf("Waiting for in-flight timer to re-arm after config reload: %v", err)
	}
	afterArm := xasSrv.listCallCount()
	reloadCtx, cancelReload := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancelReload()
	if err := xasSrv.waitForListCalls(reloadCtx, afterArm+6); err != nil {
		t.Fatalf("Waiting for faster periodic syncs after config reload: %v", err)
	}

	// 4. Verify clean shutdown returns nil and logs no ERRORs.
	cancel()
	select {
	case <-done:
		if runErr != nil {
			t.Fatalf("run() returned error on clean shutdown: %v", runErr)
		}
	case <-time.After(integrationTimeout):
		t.Fatal("Timed out waiting for run() to shut down")
	}

	logMu.Lock()
	logs := logBuf.String()
	logMu.Unlock()
	if strings.Contains(logs, "level=ERROR") {
		t.Errorf("Expected no ERROR logs during normal run and clean shutdown, got:\n%s", logs)
	}
}

type syncWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}
