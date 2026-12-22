// The core-cluster-metrics-provider command scrapes cluster-level metrics
// (currently PromQL queries) and pushes them to the xAS Server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/config"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/httpclient"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/manager"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	clientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned"
	informers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/informers/externalversions"
)

const (
	// configPollInterval is how often the config file is re-read.
	configPollInterval        = 30 * time.Second
	informerResyncPeriod      = 1 * time.Hour
	informerCacheSyncTimeout  = 15 * time.Minute
	httpServerShutdownTimeout = 5 * time.Second
)

func main() {
	configPath := flag.String("config", "", "Path to the config file (YAML or JSON). Required.")
	flag.Parse()

	log.Init()
	conf, err := config.Load(*configPath)
	if err != nil {
		slog.Error("Error loading the config", log.ErrAttr(err))
		os.Exit(1)
	}

	// The logger reads the level from the config on each log.
	log.Init(log.WithLevel(conf))

	restCfg, err := buildKubeConfig(conf.Current().GetKubeconfig())
	if err != nil {
		slog.Error("Error building kubeconfig", log.ErrAttr(err))
		os.Exit(1)
	}

	xasKubeClient, err := clientset.NewForConfig(restCfg)
	if err != nil {
		slog.Error("Error building xas clientset", log.ErrAttr(err))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go conf.Run(ctx, configPollInterval)

	if err := run(ctx, conf, xasKubeClient); err != nil {
		slog.Error("Core Cluster Metrics Provider exited with error", log.ErrAttr(err))
		os.Exit(1)
	}
}

// run starts the metrics server (if configured), wires the MetricProviderClass
// informer and Manager, waits for cache sync, and runs until ctx is cancelled.
func run(ctx context.Context, conf *config.Provider, xasKubeClient clientset.Interface) error {
	// Startup only: read once.
	initial := conf.Current()
	serverAddress := initial.GetServerAddress()
	clusterName := initial.GetClusterName()
	maxHTTPResponseSize := initial.GetMaxHttpResponseSize()

	if initial.HasMetricsPort() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		srv, err := startHTTPServer("metrics", int(initial.GetMetricsPort()), mux)
		if err != nil {
			return fmt.Errorf("starting metrics server: %w", err)
		}
		defer shutdownHTTPServer(srv)
	}

	grpcConn, err := grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connecting to xAS server %q: %w", serverAddress, err)
	}
	defer grpcConn.Close()
	xasServerClient := pb.NewXASServerClient(grpcConn)

	httpClient := httpclient.New(httpclient.Config{
		MaxResponseSize: maxHTTPResponseSize,
	})
	defer httpClient.CloseIdleConnections()

	factory := informers.NewSharedInformerFactory(xasKubeClient, informerResyncPeriod)
	providerInformer := factory.XAS().V1().MetricProviderClasses()

	mgr, err := manager.New(
		&manager.Options{
			ClusterName: clusterName,
			Config:      conf,
		},
		providerInformer,
		xasServerClient,
		httpClient,
	)
	if err != nil {
		return fmt.Errorf("initializing manager: %w", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	factory.Start(runCtx.Done())
	defer factory.Shutdown()
	defer cancel()

	syncCtx, cancelSync := context.WithTimeout(runCtx, informerCacheSyncTimeout)
	synced := cache.WaitForNamedCacheSyncWithContext(syncCtx, providerInformer.Informer().HasSynced)
	cancelSync()
	if !synced {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("timed out waiting for MetricProviderClass informer cache sync")
	}

	slog.Info("xAS Core Cluster Metrics Provider starting",
		"serverAddress", serverAddress,
		log.ClusterAttr(clusterName),
	)
	mgr.Run(runCtx)
	slog.Info("xAS Core Cluster Metrics Provider stopped")
	return nil
}

func buildKubeConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return rest.InClusterConfig()
}

func startHTTPServer(name string, port int, handler http.Handler) (*http.Server, error) {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return nil, err
	}
	srv := &http.Server{
		Addr:              lis.Addr().String(),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	slog.Info("Starting HTTP server", "name", name, "port", port)
	go func() {
		if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP server failed", "name", name, log.ErrAttr(err))
		}
	}()
	return srv, nil
}

func shutdownHTTPServer(srv *http.Server) {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), httpServerShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("HTTP server shutdown error", "addr", srv.Addr, log.ErrAttr(err))
	}
}
