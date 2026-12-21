package conn

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	xasclientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned"
)

// CRDClient reads ScalingPolicy custom resources from Kubernetes so kubectl-xas
// can consolidate CRD state with xas-server state and surface sync drift.
type CRDClient interface {
	GetScalingPolicy(ctx context.Context, namespace, name string) (*xasv1.ScalingPolicy, error)
	ListScalingPolicies(ctx context.Context, namespace string) ([]xasv1.ScalingPolicy, error)
}

type kubeCRDClient struct {
	client xasclientset.Interface
}

// OpenCRDClient builds a Kubernetes ScalingPolicy client from kubeconfig. It
// returns (nil, nil) when direct --addr mode is used so direct gRPC invocations
// never depend on kubeconfig.
func OpenCRDClient(opts Options) (CRDClient, error) {
	if opts.Addr != "" {
		return nil, nil
	}
	restCfg, err := loadRestConfig(opts, "--addr")
	if err != nil {
		return nil, err
	}
	cs, err := xasclientset.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("creating xas CRD client: %w", err)
	}
	return &kubeCRDClient{client: cs}, nil
}

func (c *kubeCRDClient) GetScalingPolicy(ctx context.Context, namespace, name string) (*xasv1.ScalingPolicy, error) {
	return c.client.XASV1().ScalingPolicies(namespace).Get(ctx, name, metav1.GetOptions{})
}

func (c *kubeCRDClient) ListScalingPolicies(ctx context.Context, namespace string) ([]xasv1.ScalingPolicy, error) {
	list, err := c.client.XASV1().ScalingPolicies(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}
