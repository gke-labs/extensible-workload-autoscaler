package internal

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	corev1 "k8s.io/api/core/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
)

// An Exporter turns the metric families scraped from an endpoint into the
// metric batches of a metric, for a pod.
type Exporter interface {
	Export(families map[string]*dto.MetricFamily, pod corev1.Pod, m *pb.MetricDefinition, class *xasv1.MetricProviderClass) []*pb.MetricBatch
	// WantedFamilies returns the Prometheus metric family names needed from the
	// scrape response for the given metric definition.
	WantedFamilies(m *pb.MetricDefinition, class *xasv1.MetricProviderClass) []string
}

// unexpectedStatusError is returned by scrapeEndpoint for a response other
// than 200 OK.
type unexpectedStatusError struct {
	statusCode int
}

func (e *unexpectedStatusError) Error() string {
	return fmt.Sprintf("unexpected status code %d", e.statusCode)
}

// scrapeEndpoint fetches the metrics exposed at url and parses them in the
// Prometheus text format. When wanted is non-empty, only the requested metric
// families are parsed and reading stops early once all of them are seen. The
// token, if any, is sent as a Bearer token. A response other than 200 OK is an
// *unexpectedStatusError.
func scrapeEndpoint(ctx context.Context, client *http.Client, url, token string, wanted []string) (map[string]*dto.MetricFamily, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, &unexpectedStatusError{statusCode: resp.StatusCode}
	}

	var body io.Reader = resp.Body
	if len(wanted) > 0 {
		body = newFamilyFilterReader(resp.Body, wanted)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	return parser.TextToMetricFamilies(body)
}

// endpointURL returns the URL of an endpoint of host, falling back to the
// given default port and path.
func endpointURL(scheme, host, port, path, defaultPort, defaultPath string) string {
	if port == "" {
		port = defaultPort
	}
	if path == "" {
		path = defaultPath
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return fmt.Sprintf("%s://%s%s", scheme, net.JoinHostPort(host, port), path)
}

// param returns the value of a parameter of a metric: the metric's own params
// take precedence over the config of its MetricProviderClass.
func param(m *pb.MetricDefinition, class *xasv1.MetricProviderClass, key string) string {
	if val, ok := m.GetParams()[key]; ok {
		return val
	}
	if class != nil {
		if val, ok := class.Spec.Config[key]; ok {
			return val
		}
	}
	return ""
}
