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
	"github.com/gke-labs/extensible-workload-autoscaler/internal/logging"
	clientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned"
	informers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/informers/externalversions"
)

func main() {
	var serverAddress string
	var clusterName string
	var kubeconfig string
	var debug bool

	flag.StringVar(&serverAddress, "server-address", "xas-server:8080", "Address of the xAS Server (host:port)")
	flag.StringVar(&clusterName, "cluster-name", "default", "Name of the cluster this provider is running in")
	flag.StringVar(&kubeconfig, "kubeconfig", "", "Path to a kubeconfig. Only required if out-of-cluster.")
	flag.BoolVar(&debug, "debug", false, "Enable debug logging")
	flag.Parse()

	logging.Setup(debug)

	hostIP := os.Getenv("HOST_IP")
	nodeName := os.Getenv("NODE_NAME")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var cfg *rest.Config
	var err error
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		slog.Error("Error building kubeconfig", "error", err)
		os.Exit(1)
	}

	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		slog.Error("Error building kubernetes clientset", "error", err)
		os.Exit(1)
	}

	xasClient, err := clientset.NewForConfig(cfg)
	if err != nil {
		slog.Error("Error building xas clientset", "error", err)
		os.Exit(1)
	}

	if err := run(ctx, kubeClient, xasClient, serverAddress, nodeName, hostIP, clusterName); err != nil {
		slog.Error("Error running the provider", "error", err)
		os.Exit(1)
	}
}

// run starts the informers, wires the provider's event handlers, waits for the
// caches to sync, and runs the provider until ctx is cancelled.
func run(ctx context.Context, kubeClient kubernetes.Interface, xasClient clientset.Interface, serverAddress, nodeName, hostIP, clusterName string) error {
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

	p, err := provider.NewCoreNodeMetricsProvider(podLister, providerLister, serverAddress, nodeName, hostIP, clusterName)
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

	slog.Info("xAS Core Node Metrics Provider starting...")
	p.Run(runCtx)
	slog.Info("xAS Core Node Metrics Provider shutting down")
	return nil
}
