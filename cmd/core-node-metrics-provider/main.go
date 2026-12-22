package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	kubeinformers "k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	provider "github.com/gke-labs/extensible-workload-autoscaler/cmd/core-node-metrics-provider/internal"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-node-metrics-provider/internal/config"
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

	hostIP := os.Getenv("HOST_IP")
	nodeName := os.Getenv("NODE_NAME")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go conf.Run(ctx, configPollInterval)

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

	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		slog.Error("Error building kubernetes clientset", log.ErrAttr(err))
		os.Exit(1)
	}

	xasClient, err := clientset.NewForConfig(cfg)
	if err != nil {
		slog.Error("Error building xas clientset", log.ErrAttr(err))
		os.Exit(1)
	}

	if err := run(ctx, conf, kubeClient, xasClient, serverAddress, nodeName, hostIP, clusterName); err != nil {
		slog.Error("Error running the provider", log.ErrAttr(err))
		os.Exit(1)
	}
}

// run starts the informers, wires the provider's event handlers, waits for the
// caches to sync, and runs the provider until ctx is cancelled.
func run(ctx context.Context, conf provider.Config, kubeClient kubernetes.Interface, xasClient clientset.Interface, serverAddress, nodeName, hostIP, clusterName string) error {
	factory := informers.NewSharedInformerFactory(xasClient, time.Second*30)
	providerLister := factory.XAS().V1().MetricProviderClasses().Lister()

	// The pod informer only watches the pods of this node.
	// TODO: get the node name from the node if NODE_NAME isn't set, instead of
	// watching the pods of every node.
	if nodeName == "" {
		slog.Warn("NODE_NAME isn't set: watching the pods of every node")
	}
	kubeFactory := kubeinformers.NewSharedInformerFactoryWithOptions(kubeClient, time.Second*30,
		kubeinformers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			if nodeName != "" {
				opts.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", nodeName).String()
			}
		}),
	)
	podLister := kubeFactory.Core().V1().Pods().Lister()

	p, err := provider.NewCoreNodeMetricsProvider(conf, podLister, providerLister, serverAddress, nodeName, hostIP, clusterName)
	if err != nil {
		return fmt.Errorf("creating the provider: %w", err)
	}

	// Reconcile as soon as a pod or a MetricProviderClass changes.
	if _, err := kubeFactory.Core().V1().Pods().Informer().AddEventHandler(p.PodEventHandler()); err != nil {
		return fmt.Errorf("watching pods: %w", err)
	}
	if _, err := factory.XAS().V1().MetricProviderClasses().Informer().AddEventHandler(p.ClassEventHandler()); err != nil {
		return fmt.Errorf("watching MetricProviderClasses: %w", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	factory.Start(runCtx.Done())
	defer factory.Shutdown()
	kubeFactory.Start(runCtx.Done())
	defer kubeFactory.Shutdown()
	defer cancel()

	for informer, synced := range factory.WaitForCacheSync(runCtx.Done()) {
		if !synced {
			return fmt.Errorf("failed to sync informer cache %s", informer)
		}
	}
	for informer, synced := range kubeFactory.WaitForCacheSync(runCtx.Done()) {
		if !synced {
			return fmt.Errorf("failed to sync informer cache %s", informer)
		}
	}

	startAttrs := []any{"serverAddress", serverAddress, log.ClusterAttr(clusterName)}
	if nodeName != "" {
		startAttrs = append(startAttrs, "node", nodeName)
	}
	slog.Info("xAS Core Node Metrics Provider starting", startAttrs...)
	p.Run(runCtx)
	slog.Info("xAS Core Node Metrics Provider stopped")
	return nil
}
