package main

import (
	"context"
	"encoding/json"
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
	"google.golang.org/grpc/reflection"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/config"
	servergrpc "github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/grpc"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/ui"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
)

// configPollInterval is how often the config file is re-read.
const configPollInterval = 30 * time.Second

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

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go conf.Run(ctx, configPollInterval)

	metricsStore := store.NewMemoryStore()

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
			case <-ctx.Done():
				return
			}
		}
	}()

	// Startup only: read once.
	initial := conf.Current()
	port, metricsPort := initial.GetGrpcPort(), initial.GetMetricsPort()

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		slog.Error("Failed to listen", log.ErrAttr(err))
		os.Exit(1)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterXASServerServer(grpcServer, servergrpc.NewServer(metricsStore, clock.RealClock{}))
	reflection.Register(grpcServer)

	slog.Info("xAS Server gRPC starting", "port", port)
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			slog.Error("gRPC server stopped", log.ErrAttr(err))
		}
	}()

	mux := http.NewServeMux()
	ui.RegisterHandlers(mux, metricsStore)
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/storez", func(w http.ResponseWriter, r *http.Request) {
		state := metricsStore.Dump()
		w.Header().Set("Content-Type", "application/json")
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(state); err != nil {
			log.OnceEvery(10*time.Minute).Error("Failed to encode store state", log.ErrAttr(err))
		}
	})

	httpServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", metricsPort),
		Handler: mux,
	}

	slog.Info("xAS Metrics starting", "port", metricsPort)
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("Metrics server failed", log.ErrAttr(err))
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	slog.Info("Shutting down...")

	grpcServer.GracefulStop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		slog.Error("HTTP server shutdown error", log.ErrAttr(err))
	}
	slog.Info("Shutdown complete")
}
