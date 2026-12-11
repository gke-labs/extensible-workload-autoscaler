package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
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
	var webhookBindAddress string
	var webhookCertFile string
	var webhookKeyFile string
	var debug bool

	flag.StringVar(&serverAddress, "server-address", "xas-server:8080", "Address of the xAS Server (host:port)")
	flag.StringVar(&clusterName, "cluster-name", "default", "Name of the cluster this controller is running in")
	flag.StringVar(&kubeconfig, "kubeconfig", "", "Path to a kubeconfig. Only required if out-of-cluster.")
	flag.StringVar(&webhookBindAddress, "webhook-bind-address", ":9443", "Address to serve the mutating admission webhook over HTTPS")
	flag.StringVar(&webhookCertFile, "webhook-cert-file", "", "Path to TLS certificate for the mutating admission webhook")
	flag.StringVar(&webhookKeyFile, "webhook-key-file", "", "Path to TLS private key for the mutating admission webhook")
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

	if (webhookCertFile != "") != (webhookKeyFile != "") {
		slog.Error("Both --webhook-cert-file and --webhook-key-file must be set to enable the webhook server")
		os.Exit(1)
	}
	if webhookCertFile != "" && webhookKeyFile != "" {
		srv := &http.Server{
			Addr:              webhookBindAddress,
			Handler:           ctl.WebhookHandler(),
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			slog.Info("Starting mutating admission webhook server", "addr", webhookBindAddress)
			if err := srv.ListenAndServeTLS(webhookCertFile, webhookKeyFile); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("Webhook server failed", "error", err)
			}
		}()
		go func() {
			<-ctx.Done()
			_ = srv.Shutdown(context.Background())
		}()
	}

	if err = ctl.Run(2, ctx); err != nil {
		slog.Error("Error running controller", "error", err)
		os.Exit(1)
	}
}
