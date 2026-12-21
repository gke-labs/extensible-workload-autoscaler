package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/config"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/config/configpb"
	servergrpc "github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/persistence"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/ui"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
)

const (
	// configPollInterval is how often the config file is re-read.
	configPollInterval   = 30 * time.Second
	grpcShutdownTimeout  = 5 * time.Second
	httpShutdownTimeout  = 5 * time.Second
	flushShutdownTimeout = 10 * time.Second
)

func main() {
	configPath := flag.String("config", "", "Path to the config file (YAML or JSON). Required.")
	flag.Parse()

	conf, err := config.Load(*configPath)
	if err != nil {
		slog.Error("Error loading the config", "error", err)
		os.Exit(1)
	}

	// The logger reads the level from the config on each log.
	log.Init(log.WithLevel(conf))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, conf); err != nil {
		slog.Error("xAS Server exited with error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, conf *config.Provider) error {
	go conf.Run(ctx, configPollInterval)

	// Startup only: read once.
	initial := conf.Current()
	port, metricsPort := initial.GetGrpcPort(), initial.GetMetricsPort()

	storeOpts := []store.StoreOption{
		store.WithRetentionConfig(conf),
	}
	if initial.HasPersistence() {
		storeOpts = append(storeOpts,
			store.WithNumShards(initial.GetPersistence().GetNumShards()),
		)
	}
	metricsStore := store.NewMemoryStore(storeOpts...)

	var (
		ready    atomic.Bool
		srvErrCh = make(chan error, 2)
	)
	servingCtx, cancelServing := context.WithCancel(ctx)
	defer cancelServing()

	// Start HTTP server (/healthz, /readyz, /metrics, /storez, UI) immediately
	// so Kubernetes readiness probes observe 503 while hydrating.
	mux := http.NewServeMux()
	ui.RegisterHandlers(mux, metricsStore)
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/storez", newStorezHandler(metricsStore))

	httpLis, err := net.Listen("tcp", fmt.Sprintf(":%d", metricsPort))
	if err != nil {
		return fmt.Errorf("listen on metrics port %d: %w", metricsPort, err)
	}
	httpServer := &http.Server{
		Handler: mux,
	}
	slog.Info("xAS Metrics starting", "port", metricsPort)
	go func() {
		if err := httpServer.Serve(httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			srvErrCh <- fmt.Errorf("metrics HTTP server failed: %w", err)
			cancelServing()
		}
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			slog.Error("HTTP server shutdown error", "error", err)
		}
	}()

	// Start gRPC server behind readiness interceptors so clients receive clean
	// Unavailable responses while hydrating or shutting down.
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return fmt.Errorf("listen on port %d: %w", port, err)
	}
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(servergrpc.UnaryReadinessInterceptor(&ready)),
		grpc.StreamInterceptor(servergrpc.StreamReadinessInterceptor(&ready)),
	)
	pb.RegisterXASServerServer(grpcServer, servergrpc.NewServer(metricsStore, clock.RealClock{}, servergrpc.WithServingContext(servingCtx)))
	reflection.Register(grpcServer)

	slog.Info("xAS Server gRPC starting", "port", port)
	go func() {
		if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) && servingCtx.Err() == nil {
			srvErrCh <- fmt.Errorf("gRPC server failed: %w", err)
			cancelServing()
		}
	}()

	var (
		persMgr *persistence.Manager
		cpDone  chan struct{}
	)

	if initial.HasPersistence() {
		// Use a background context so canceling servingCtx during shutdown does
		// not tear down the BlobStore client before the final flush completes.
		blob, err := buildBlobStore(context.Background(), initial.GetPersistence())
		if err != nil {
			grpcServer.Stop()
			return startupErr(ctx, srvErrCh, "initializing persistence backend", err)
		}
		if closer, ok := blob.(io.Closer); ok {
			defer func() {
				if err := closer.Close(); err != nil {
					slog.Warn("Error closing persistence backend", "error", err)
				}
			}()
		}

		persMgr = persistence.NewManager(blob, metricsStore, conf, clock.RealClock{})
		if err := persMgr.EnsureMetadata(servingCtx); err != nil {
			grpcServer.Stop()
			return startupErr(ctx, srvErrCh, "verifying store metadata", err)
		}

		stats, err := persMgr.Hydrate(servingCtx)
		if err != nil {
			grpcServer.Stop()
			return startupErr(ctx, srvErrCh, "hydrating durable state", err)
		}
		slog.Info("Hydrated durable state", "policies", stats.Policies, "histograms", stats.Histograms, "events", stats.Events)
	}

	if servingCtx.Err() == nil {
		if persMgr != nil {
			cpDone = make(chan struct{})
			go func() {
				defer close(cpDone)
				persMgr.RunCheckpointer(servingCtx)
			}()
		}

		go func() {
			// A timer re-armed after each run, rather than a ticker, so that a
			// reloaded interval takes effect.
			timer := time.NewTimer(conf.CalculateInterval())
			defer timer.Stop()
			for {
				select {
				case <-timer.C:
					metricsStore.CalculateAll()
					timer.Reset(conf.CalculateInterval())
				case <-servingCtx.Done():
					return
				}
			}
		}()

		ready.Store(true)
		slog.Info("xAS Server ready")
	}

	<-servingCtx.Done()
	slog.Info("Shutting down...")

	// Step 1: Reject new RPCs and terminate open Watch streams immediately.
	ready.Store(false)
	cancelServing()

	// Step 2: Drain in-flight unary RPCs with a bounded GracefulStop.
	stopGRPCBounded(grpcServer, grpcShutdownTimeout)

	// Step 3: Wait for periodic checkpointer to exit and run a final
	// synchronous checkpoint across all dirty vshards (only if the server
	// actually entered the serving state).
	if cpDone != nil {
		<-cpDone
		flushCtx, cancelFlush := context.WithTimeout(context.Background(), flushShutdownTimeout)
		if err := persMgr.CheckpointAll(flushCtx); err != nil {
			slog.Error("Final shutdown checkpoint failed", "error", err)
		}
		cancelFlush()
	}

	select {
	case err := <-srvErrCh:
		return err
	default:
	}
	slog.Info("Shutdown complete.")
	return nil
}

func startupErr(ctx context.Context, srvErrCh <-chan error, wrap string, err error) error {
	select {
	case sErr := <-srvErrCh:
		return sErr
	default:
	}
	if ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("%s: %w", wrap, err)
}

func stopGRPCBounded(s *grpc.Server, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		s.GracefulStop()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		slog.Warn("gRPC GracefulStop timed out, forcing Stop", "timeout", timeout)
		s.Stop()
		<-done
	}
}

func newStorezHandler(s store.ServerStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if !q.Has("cluster") && !q.Has("namespace") && !q.Has("name") {
			data, err := s.DumpJSON()
			if err != nil {
				slog.Error("Failed to encode store state", "error", err)
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(data)
			return
		}
		cluster, namespace, name := q.Get("cluster"), q.Get("namespace"), q.Get("name")
		if namespace == "" || name == "" {
			http.Error(w, "namespace and name query parameters are required when filtering /storez", http.StatusBadRequest)
			return
		}
		if cluster == "" {
			cluster = "default"
		}
		id := pb.PolicyId_builder{
			ClusterName: new(cluster),
			Namespace:   new(namespace),
			Name:        new(name),
		}.Build()
		data, ok, err := s.DumpPolicyJSON(id)
		if err != nil {
			slog.Error("Failed to encode policy store state", "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		if !ok {
			http.Error(w, "policy not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	}
}

func buildBlobStore(ctx context.Context, pc *configpb.Persistence) (persistence.BlobStore, error) {
	switch pc.WhichBackend() {
	case configpb.Persistence_Filesystem_case:
		return persistence.NewFileStore(pc.GetFilesystem().GetPath())
	case configpb.Persistence_Gcs_case:
		g := pc.GetGcs()
		return persistence.NewGCSStore(ctx, persistence.GCSConfig{
			Bucket:   g.GetBucket(),
			Prefix:   g.GetPrefix(),
			Endpoint: g.GetEndpoint(),
		})
	default:
		return nil, errors.New("unsupported persistence backend")
	}
}
