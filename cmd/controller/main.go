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
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/controller/internal/config"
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

	// A discovery-backed scale client lets the controller read and update the
	// /scale subresource of any scalable workload (Deployments, StatefulSets,
	// CRDs) without depending on a specific typed client.
	cachedDiscovery := memory.NewMemCacheClient(kubeClient.Discovery())
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(cachedDiscovery)
	scaleClient, err := scale.NewForConfig(cfg, mapper, dynamic.LegacyAPIPathResolverFunc, scale.NewDiscoveryScaleKindResolver(cachedDiscovery))
	if err != nil {
		slog.Error("Error building scale client", log.ErrAttr(err))
		os.Exit(1)
	}

	kubeInformerFactory := kubeinformers.NewSharedInformerFactory(kubeClient, time.Second*30)
	xasInformerFactory := informers.NewSharedInformerFactory(xasClient, time.Second*30)

	ctl := controller.NewController(
		conf,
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

	if initial.HasWebhook() {
		webhook := initial.GetWebhook()
		srv := &http.Server{
			Addr:              webhook.GetBindAddress(),
			Handler:           ctl.WebhookHandler(),
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			slog.Info("Starting mutating admission webhook server", "addr", webhook.GetBindAddress())
			if err := srv.ListenAndServeTLS(webhook.GetCertFile(), webhook.GetKeyFile()); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("Webhook server failed", log.ErrAttr(err))
			}
		}()
		go func() {
			<-ctx.Done()
			_ = srv.Shutdown(context.Background())
		}()
	}

	if err = ctl.Run(2, ctx); err != nil {
		slog.Error("Error running controller", log.ErrAttr(err))
		os.Exit(1)
	}
}
