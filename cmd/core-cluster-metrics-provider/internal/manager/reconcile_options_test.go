package manager

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/types/known/durationpb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter/externalexporter"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter/podexporter"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/fetcher/promqlfetcher"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/scraper"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

func TestBuildScrapingOptions(t *testing.T) {
	baseOpts := &Options{
		ClusterName: "cluster-a",
		ScraperOptions: &scraper.Options{
			Period:  15 * time.Second,
			Timeout: 10 * time.Second,
		},
	}
	policyRef := policy.ID{Cluster: "cluster-a", Namespace: "app-ns", Name: "web-scaler"}

	promqlClass := func(cfg map[string]string) *xasv1.MetricProviderClass {
		return &xasv1.MetricProviderClass{
			ObjectMeta: metav1.ObjectMeta{Name: "promql"},
			Spec: xasv1.MetricProviderClassSpec{
				Type:   providerTypePromQL,
				Config: cfg,
			},
		}
	}

	tests := []struct {
		name     string
		policyID policy.ID
		class    *xasv1.MetricProviderClass
		metric   *pb.MetricDefinition
		want     *scrapingOptions
		wantErr  bool
	}{
		{
			name:  "ignores_non_promql_provider_class",
			class: &xasv1.MetricProviderClass{ObjectMeta: metav1.ObjectMeta{Name: "kubelet"}, Spec: xasv1.MetricProviderClassSpec{Type: "Kubelet"}},
			metric: pb.MetricDefinition_builder{
				Name:     new("cpu"),
				Provider: new("kubelet"),
			}.Build(),
			want: nil,
		},
		{
			name:  "external_promql_metric_with_defaults",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("queue_depth"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(queue_depth)"},
			}.Build(),
			want: &scrapingOptions{
				Policy:  policyRef,
				Metric:  "queue_depth",
				Scraper: &scraper.Options{Period: 15 * time.Second, Timeout: 10 * time.Second},
				Fetcher: &promqlfetcher.Options{
					ClusterName: "cluster-a",
					Query:       "sum(queue_depth)",
					Backend:     "http://prom:9090",
				},
				Exporter: &externalexporter.Options{
					Type:       externalexporter.ExporterType,
					Policy:     policyRef,
					MetricName: "queue_depth",
				},
			},
		},
		{
			name: "pods_promql_metric_with_class_defaults_and_param_overrides",
			class: promqlClass(map[string]string{
				"url":            "https://prom.monitoring.svc:9090",
				"scrapeInterval": "30s",
				"scrapeTimeout":  "5s",
				"podLabel":       "pod_name",
				"namespaceLabel": "k8s_ns",
				"clusterLabel":   "k8s_cluster",
			}),
			metric: pb.MetricDefinition_builder{
				Name:     new("rps"),
				Owner:    new("linear"),
				Provider: new("promql"),
				Params: map[string]string{
					"query":    "rate(http_requests_total[1m])",
					"type":     "Pods",
					"podLabel": "exported_pod",
				},
			}.Build(),
			want: &scrapingOptions{
				Policy:  policyRef,
				Metric:  "rps",
				Owner:   "linear",
				Scraper: &scraper.Options{Period: 30 * time.Second, Timeout: 5 * time.Second},
				Fetcher: &promqlfetcher.Options{
					ClusterName: "cluster-a",
					Query:       "rate(http_requests_total[1m])",
					Backend:     "https://prom.monitoring.svc:9090",
					Pod: &promqlfetcher.PodOptions{
						Namespace: "app-ns",
						Labels: promqlfetcher.Labels{
							PodName:     "exported_pod",
							Namespace:   "k8s_ns",
							ClusterName: "k8s_cluster",
						},
					},
				},
				Exporter: &podexporter.Options{
					Type:       podexporter.ExporterType,
					Policy:     policyRef,
					MetricName: "rps",
					Owner:      "linear",
				},
			},
		},
		{
			name:  "scope_pod_defaults_type_to_pods_when_type_is_unset",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("pod_qps"),
				Provider: new("promql"),
				Scope:    new("Pod"),
				Params:   map[string]string{"query": "rate(req[1m])"},
			}.Build(),
			want: &scrapingOptions{
				Policy:  policyRef,
				Metric:  "pod_qps",
				Scraper: &scraper.Options{Period: 15 * time.Second, Timeout: 10 * time.Second},
				Fetcher: &promqlfetcher.Options{
					ClusterName: "cluster-a",
					Query:       "rate(req[1m])",
					Backend:     "http://prom:9090",
					Pod: &promqlfetcher.PodOptions{
						Namespace: "app-ns",
						Labels: promqlfetcher.Labels{
							PodName:     promqlfetcher.DefaultPodNameLabel,
							Namespace:   promqlfetcher.DefaultNamespaceLabel,
							ClusterName: promqlfetcher.DefaultClusterNameLabel,
						},
					},
				},
				Exporter: &podexporter.Options{
					Type:       podexporter.ExporterType,
					Policy:     policyRef,
					MetricName: "pod_qps",
				},
			},
		},
		{
			name:  "short_scrape_interval_clamps_default_scrape_timeout",
			class: promqlClass(map[string]string{"url": "http://prom:9090", "scrapeInterval": "5s"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("queue_depth"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(queue_depth)"},
			}.Build(),
			want: &scrapingOptions{
				Policy:  policyRef,
				Metric:  "queue_depth",
				Scraper: &scraper.Options{Period: 5 * time.Second, Timeout: 5 * time.Second},
				Fetcher: &promqlfetcher.Options{
					ClusterName: "cluster-a",
					Query:       "sum(queue_depth)",
					Backend:     "http://prom:9090",
				},
				Exporter: &externalexporter.Options{
					Type:       externalexporter.ExporterType,
					Policy:     policyRef,
					MetricName: "queue_depth",
				},
			},
		},
		{
			name: "explicit_empty_cluster_and_namespace_labels_disable_label_filtering",
			class: promqlClass(map[string]string{
				"url":            "http://prom:9090",
				"clusterLabel":   "k8s_cluster",
				"namespaceLabel": "",
			}),
			metric: pb.MetricDefinition_builder{
				Name:     new("pod_qps"),
				Provider: new("promql"),
				Params: map[string]string{
					"query":        "rate(req[1m])",
					"type":         "Pods",
					"clusterLabel": "",
				},
			}.Build(),
			want: &scrapingOptions{
				Policy:  policyRef,
				Metric:  "pod_qps",
				Scraper: &scraper.Options{Period: 15 * time.Second, Timeout: 10 * time.Second},
				Fetcher: &promqlfetcher.Options{
					ClusterName: "cluster-a",
					Query:       "rate(req[1m])",
					Backend:     "http://prom:9090",
					Pod: &promqlfetcher.PodOptions{
						Namespace: "app-ns",
						Labels: promqlfetcher.Labels{
							PodName:     promqlfetcher.DefaultPodNameLabel,
							Namespace:   "",
							ClusterName: "",
						},
					},
				},
				Exporter: &podexporter.Options{
					Type:       podexporter.ExporterType,
					Policy:     policyRef,
					MetricName: "pod_qps",
				},
			},
		},
		{
			name:  "allows_deprecated_decaying_distribution_without_rate",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("usage"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(usage)"},
				DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{
					HalfLife:   durationpb.New(time.Hour),
					BucketSize: new("0.1"),
					Percentile: new("p95"),
				}.Build(),
			}.Build(),
			want: &scrapingOptions{
				Policy:  policyRef,
				Metric:  "usage",
				Scraper: &scraper.Options{Period: 15 * time.Second, Timeout: 10 * time.Second},
				Fetcher: &promqlfetcher.Options{
					ClusterName: "cluster-a",
					Query:       "sum(usage)",
					Backend:     "http://prom:9090",
				},
				Exporter: &externalexporter.Options{
					Type:       externalexporter.ExporterType,
					Policy:     policyRef,
					MetricName: "usage",
				},
			},
		},
		{
			name:  "allows_aggregation_over_pod_label",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("pod_qps"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum by (pod) (qps)", "type": "Pods"},
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
			want: &scrapingOptions{
				Policy:  policyRef,
				Metric:  "pod_qps",
				Scraper: &scraper.Options{Period: 15 * time.Second, Timeout: 10 * time.Second},
				Fetcher: &promqlfetcher.Options{
					ClusterName: "cluster-a",
					Query:       "sum by (pod) (qps)",
					Backend:     "http://prom:9090",
					Pod: &promqlfetcher.PodOptions{
						Namespace: "app-ns",
						Labels: promqlfetcher.Labels{
							PodName:     promqlfetcher.DefaultPodNameLabel,
							Namespace:   promqlfetcher.DefaultNamespaceLabel,
							ClusterName: promqlfetcher.DefaultClusterNameLabel,
						},
					},
				},
				Exporter: &podexporter.Options{
					Type:       podexporter.ExporterType,
					Policy:     policyRef,
					MetricName: "pod_qps",
				},
			},
		},
		{
			name:  "aggregation_over_pod_label_infers_pods_type_when_type_is_unset",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("pod_qps"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum by (pod) (qps)"},
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
			want: &scrapingOptions{
				Policy:  policyRef,
				Metric:  "pod_qps",
				Scraper: &scraper.Options{Period: 15 * time.Second, Timeout: 10 * time.Second},
				Fetcher: &promqlfetcher.Options{
					ClusterName: "cluster-a",
					Query:       "sum by (pod) (qps)",
					Backend:     "http://prom:9090",
					Pod: &promqlfetcher.PodOptions{
						Namespace: "app-ns",
						Labels: promqlfetcher.Labels{
							PodName:     promqlfetcher.DefaultPodNameLabel,
							Namespace:   promqlfetcher.DefaultNamespaceLabel,
							ClusterName: promqlfetcher.DefaultClusterNameLabel,
						},
					},
				},
				Exporter: &podexporter.Options{
					Type:       podexporter.ExporterType,
					Policy:     policyRef,
					MetricName: "pod_qps",
				},
			},
		},
		{
			name:  "errors_when_aggregation_over_pod_label_is_combined_with_external_type",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("pod_qps"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(qps)", "type": "External"},
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Avg"), Label: new(label.Pod)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name:     "errors_when_policy_namespace_is_empty",
			policyID: policy.ID{Cluster: "cluster-a", Name: "web-scaler"},
			class:    promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric:   pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr:  true,
		},
		{
			name:     "errors_when_policy_name_is_empty",
			policyID: policy.ID{Cluster: "cluster-a", Namespace: "app-ns"},
			class:    promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric:   pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr:  true,
		},
		{
			name:    "errors_when_metric_name_is_empty",
			class:   promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric:  pb.MetricDefinition_builder{Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_distribution_intent_is_configured",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:         new("latency"),
				Provider:     new("promql"),
				Params:       map[string]string{"query": "histogram_quantile(0.99, req_bucket)"},
				Distribution: pb.Distribution_builder{Percentile: new("p99")}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_rate_intent_is_configured",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("qps"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(http_requests_total)"},
				Rate:     pb.Rate_builder{Window: durationpb.New(time.Minute)}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_deprecated_decaying_distribution_rate_is_configured",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("cpu"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(cpu_seconds_total)"},
				DeprecatedDecayingDistribution: pb.DeprecatedDecayingDistribution_builder{
					HalfLife:   durationpb.New(time.Hour),
					BucketSize: new("0.1"),
					Percentile: new("p95"),
					Rate:       durationpb.New(time.Minute),
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_aggregation_uses_utilization",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("cpu_util"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum by (pod) (cpu)", "type": "Pods"},
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Utilization"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_aggregation_uses_unsupported_label",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("qps"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum by (pod) (qps)", "type": "Pods"},
				Aggregation: pb.Aggregation_builder{
					Series: []*pb.SeriesAggregation{
						pb.SeriesAggregation_builder{Op: new("Sum"), Label: new(label.Container)}.Build(),
					},
				}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_metric_filter_is_configured",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("qps"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(qps)"},
				Label:    pb.LabelFiltering_builder{Filter: map[string]string{"env": "prod"}}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_metric_label_drop_is_configured",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("qps"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "sum(qps)"},
				Label:    pb.LabelFiltering_builder{Drop: []string{"env"}}.Build(),
			}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_class_url_is_missing",
			class:   promqlClass(map[string]string{}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_class_url_is_invalid",
			class:   promqlClass(map[string]string{"url": "not-a-url"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_class_url_has_empty_hostname",
			class:   promqlClass(map[string]string{"url": "http://:9090"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_class_url_has_trailing_question_mark",
			class:   promqlClass(map[string]string{"url": "http://prom:9090?"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_class_scrape_interval_is_invalid",
			class:   promqlClass(map[string]string{"url": "http://prom:9090", "scrapeInterval": "-5s"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_class_scrape_interval_is_below_minimum",
			class:   promqlClass(map[string]string{"url": "http://prom:9090", "scrapeInterval": "500ms"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_class_scrape_timeout_is_invalid",
			class:   promqlClass(map[string]string{"url": "http://prom:9090", "scrapeTimeout": "abc"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_class_scrape_timeout_exceeds_scrape_interval",
			class:   promqlClass(map[string]string{"url": "http://prom:9090", "scrapeInterval": "5s", "scrapeTimeout": "10s"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_on_unknown_class_config_key",
			class:   promqlClass(map[string]string{"url": "http://prom:9090", "scrape_interval": "10s"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_type_is_set_in_class_config",
			class:   promqlClass(map[string]string{"url": "http://prom:9090", "type": "Pods"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql"), Params: map[string]string{"query": "up"}}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_per_metric_params_attempts_to_override_class_only_url",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "up", "url": "http://evil:9090"},
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_per_metric_params_attempts_to_override_class_only_scrape_interval",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "up", "scrapeInterval": "1s"},
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_on_unknown_per_metric_param_key",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "up", "pod_label": "pod"},
			}.Build(),
			wantErr: true,
		},
		{
			name:    "errors_when_query_is_missing",
			class:   promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric:  pb.MetricDefinition_builder{Name: new("m"), Provider: new("promql")}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_on_unsupported_metric_type",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "up", "type": "Node"},
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_scope_pod_is_combined_with_type_external",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Scope:    new("Pod"),
				Params:   map[string]string{"query": "up", "type": "External"},
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_on_unsupported_scope_container",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Scope:    new("Container"),
				Params:   map[string]string{"query": "up", "type": "Pods"},
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_on_unsupported_scope_pod_container",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Scope:    new("PodContainer"),
				Params:   map[string]string{"query": "up", "type": "Pods"},
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_per_metric_label_param_is_set_on_external_metric",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "up", "type": "External", "podLabel": "pod"},
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_pod_label_is_explicitly_empty_in_params",
			class: promqlClass(map[string]string{"url": "http://prom:9090"}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "up", "type": "Pods", "podLabel": ""},
			}.Build(),
			wantErr: true,
		},
		{
			name:  "errors_when_pod_label_is_explicitly_empty_in_class_config",
			class: promqlClass(map[string]string{"url": "http://prom:9090", "podLabel": ""}),
			metric: pb.MetricDefinition_builder{
				Name:     new("m"),
				Provider: new("promql"),
				Params:   map[string]string{"query": "up", "type": "Pods"},
			}.Build(),
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pid := tc.policyID
			if pid == (policy.ID{}) {
				pid = policyRef
			}
			got, err := buildScrapingOptions(baseOpts, pid, tc.metric, tc.class)
			if tc.wantErr {
				if err == nil {
					t.Fatal("buildScrapingOptions() expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("buildScrapingOptions() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("buildScrapingOptions() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestScrapingOptionsKeyNormalization(t *testing.T) {
	baseOpts := &Options{
		ClusterName: "cluster-a",
		ScraperOptions: &scraper.Options{
			Period:  15 * time.Second,
			Timeout: 10 * time.Second,
		},
	}
	policyRef := policy.ID{Cluster: "cluster-a", Namespace: "default", Name: "pol"}
	class := &xasv1.MetricProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "promql"},
		Spec: xasv1.MetricProviderClassSpec{
			Type:   providerTypePromQL,
			Config: map[string]string{"url": "http://prom:9090"},
		},
	}

	implicitExternal, err := buildScrapingOptions(baseOpts, policyRef, pb.MetricDefinition_builder{
		Name:     new("m"),
		Provider: new("promql"),
		Params:   map[string]string{"query": "up"},
	}.Build(), class)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	explicitExternal, err := buildScrapingOptions(baseOpts, policyRef, pb.MetricDefinition_builder{
		Name:     new("m"),
		Provider: new("promql"),
		Params:   map[string]string{"query": "up", "type": "External"},
	}.Build(), class)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if implicitExternal.key() != explicitExternal.key() {
		t.Errorf("Implicit and explicit External keys differ: %q != %q", implicitExternal.key(), explicitExternal.key())
	}

	podsOpt, err := buildScrapingOptions(baseOpts, policyRef, pb.MetricDefinition_builder{
		Name:     new("m"),
		Provider: new("promql"),
		Params:   map[string]string{"query": "up", "type": "Pods"},
	}.Build(), class)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if implicitExternal.key() == podsOpt.key() {
		t.Error("External and Pods keys should differ")
	}

	differentQuery, err := buildScrapingOptions(baseOpts, policyRef, pb.MetricDefinition_builder{
		Name:     new("m"),
		Provider: new("promql"),
		Params:   map[string]string{"query": "up == 1"},
	}.Build(), class)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if implicitExternal.key() == differentQuery.key() {
		t.Error("Different queries should produce different keys")
	}
}

func TestValidatePromQLKeysDeterministic(t *testing.T) {
	classCfg := map[string]string{"url": "http://prom:9090", "zeta": "1", "alpha": "2", "mid": "3"}
	params := map[string]string{"query": "up"}

	firstErr := validatePromQLKeys("promql", "m", classCfg, params)
	if firstErr == nil {
		t.Fatal("Expected error for unknown keys, got nil")
	}
	for range 20 {
		err := validatePromQLKeys("promql", "m", classCfg, params)
		if err == nil || err.Error() != firstErr.Error() {
			t.Fatalf("Non-deterministic validation error: got %v, want %v", err, firstErr)
		}
	}
}

func TestInvalidURLRedaction(t *testing.T) {
	baseOpts := &Options{ClusterName: "cluster-a"}
	policyRef := policy.ID{Cluster: "cluster-a", Namespace: "default", Name: "pol"}
	metric := pb.MetricDefinition_builder{
		Name:     new("m"),
		Provider: new("promql"),
		Params:   map[string]string{"query": "up"},
	}.Build()

	for _, badURL := range []string{
		"ftp://user:supersecret@prom:9090/path?token=myquerytoken#myfrag",
		"https://user:supersecret@prom:9090",
		"https://supersecret@prom:9090",
		"http:supersecret",
		"https://prom:9090?token=myquerytoken",
		"https://prom:9090?",
		"https://prom:9090#myfrag",
		"http://prom:9090/\x7fsecret",
	} {
		class := &xasv1.MetricProviderClass{
			ObjectMeta: metav1.ObjectMeta{Name: "promql"},
			Spec: xasv1.MetricProviderClassSpec{
				Type:   providerTypePromQL,
				Config: map[string]string{"url": badURL},
			},
		}
		_, err := buildScrapingOptions(baseOpts, policyRef, metric, class)
		if err == nil {
			t.Fatalf("buildScrapingOptions(%q) expected error, got nil", badURL)
		}
		for _, secret := range []string{"supersecret", "myquerytoken", "myfrag", "\x7fsecret"} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("Error %q leaked sensitive substring %q", err.Error(), secret)
			}
		}
	}
}
