package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	kubeinformers "k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/scale"
	"k8s.io/client-go/tools/clientcmd"

	controller "github.com/gke-labs/extensible-workload-autoscaler/cmd/controller/internal"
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
	flag.StringVar(&clusterName, "cluster-name", "default", "Name of the cluster this controller is running in")
	flag.StringVar(&kubeconfig, "kubeconfig", "", "Path to a kubeconfig. Only required if out-of-cluster.")
	flag.BoolVar(&debug, "debug", false, "Enable debug logging")
	flag.Parse()

	logging.Setup(debug)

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

	// A discovery-backed scale client lets the controller read and update the
	// /scale subresource of any scalable workload (Deployments, StatefulSets,
	// CRDs) without depending on a specific typed client.
	cachedDiscovery := memory.NewMemCacheClient(kubeClient.Discovery())
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(cachedDiscovery)
	scaleClient, err := scale.NewForConfig(cfg, mapper, dynamic.LegacyAPIPathResolverFunc, scale.NewDiscoveryScaleKindResolver(cachedDiscovery))
	if err != nil {
		slog.Error("Error building scale client", "error", err)
		os.Exit(1)
	}

	kubeInformerFactory := kubeinformers.NewSharedInformerFactory(kubeClient, time.Second*30)
	xasInformerFactory := informers.NewSharedInformerFactory(xasClient, time.Second*30)

	ctl := controller.NewController(
		kubeClient,
		xasClient,
		scaleClient,
		mapper,
		xasInformerFactory.XAS().V1().ScalingPolicies(),
		xasInformerFactory.XAS().V1().MetricProviderClasses(),
		xasInformerFactory.XAS().V1().RecommenderClasses(),
		kubeInformerFactory.Core().V1().Nodes(),
		serverAddress,
		clusterName,
	)

	kubeInformerFactory.Start(ctx.Done())
	xasInformerFactory.Start(ctx.Done())

	if err = ctl.Run(2, ctx); err != nil {
		slog.Error("Error running controller", "error", err)
		os.Exit(1)
	}
}
