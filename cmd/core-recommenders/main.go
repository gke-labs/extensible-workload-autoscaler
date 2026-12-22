package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/config"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/engine"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	clientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned"
	informers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/informers/externalversions"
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

	// Startup only: read once.
	initial := conf.Current()
	serverAddress, clusterName, kubeconfig := initial.GetServerAddress(), initial.GetClusterName(), initial.GetKubeconfig()

	slog.Info("Starting Core Recommenders", "serverAddress", serverAddress, log.ClusterAttr(clusterName))

	var cfg *rest.Config
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		slog.Error("Error building kubeconfig", log.ErrAttr(err))
		os.Exit(1)
	}

	xasClient, err := clientset.NewForConfig(cfg)
	if err != nil {
		slog.Error("Error building xas clientset", log.ErrAttr(err))
		os.Exit(1)
	}

	factory := informers.NewSharedInformerFactory(xasClient, time.Second*30)
	recommenderLister := factory.XAS().V1().RecommenderClasses().Lister()

	eng := engine.NewEngine(conf, recommenderLister, serverAddress, clusterName)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go conf.Run(ctx, configPollInterval)

	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())

	eng.Run(ctx)
	slog.Info("Core Recommenders stopped")
}
