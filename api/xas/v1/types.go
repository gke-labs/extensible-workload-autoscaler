package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:subresource:status

// ScalingPolicy is the Schema for the scalingpolicies API.
type ScalingPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ScalingPolicySpec   `json:"spec,omitempty"`
	Status ScalingPolicyStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// ScalingPolicyList contains a list of ScalingPolicy.
type ScalingPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ScalingPolicy `json:"items"`
}

// ScalingPolicySpec defines the desired state of ScalingPolicy.
type ScalingPolicySpec struct {
	// ScaleTargetRef points to the target resource to scale.
	ScaleTargetRef CrossVersionObjectReference `json:"scaleTargetRef"`

	// Horizontal defines configuration for horizontal scaling.
	// Optional.
	Horizontal *HorizontalScaling `json:"horizontal,omitempty"`

	// Vertical defines configuration for vertical scaling.
	// Optional.
	Vertical *VerticalScaling `json:"vertical,omitempty"`

	// Metrics defines how to process the collected raw data into useful control metrics.
	// Optional.
	Metrics []MetricDefinition `json:"metrics,omitempty"`

	// Scaling defines the list of recommenders that determine the desired replica count.
	// Logic: Desired = Max(Recommender1.Replicas, Recommender2.Replicas ...).
	Scaling []RecommenderDefinition `json:"scaling,omitempty"`
}

// HorizontalScaling defines configuration for horizontal scaling.
type HorizontalScaling struct {
	// MinReplicas is the lower limit for the number of replicas.
	// +kubebuilder:default=1
	MinReplicas *int32 `json:"minReplicas,omitempty"`

	// MaxReplicas is the upper limit for the number of replicas.
	MaxReplicas int32 `json:"maxReplicas"`
}

// VerticalScaling defines configuration for vertical scaling.
type VerticalScaling struct {
	// ActuationPolicy defines how the controller should apply resource updates.
	ActuationPolicy *ActuationPolicy `json:"actuationPolicy,omitempty"`
}

type ActuationPolicy struct {
	// InPlaceFallback defines the action to take if an in-place pod resize fails or is infeasible.
	// Supported: "Ignore", "EvictOnFailure". Default: "Ignore".
	InPlaceFallback string `json:"inPlaceFallback,omitempty"`
}

type RecommenderDefinition struct {
	// Recommender points to a RecommenderClass by name.
	Recommender string `json:"recommender"`

	// Name is the unique identifier for this recommender instance within the policy.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z]([a-z0-9-_]*[a-z0-9])?$`
	Name string `json:"name"`

	// Mode defines if this recommender is "Active" (enforced) or "DryRun" (observed only).
	// Default: "Active".
	Mode string `json:"mode,omitempty"`

	// Params overrides the configuration from the RecommenderClass.
	Params map[string]string `json:"params,omitempty"`
}

// CrossVersionObjectReference contains enough information to let you identify the referred resource.
// The target resource MUST implement the /scale subresource (e.g. Deployment, StatefulSet, ReplicaSet).
type CrossVersionObjectReference struct {
	// Kind is the kind of the referent (e.g. Deployment, StatefulSet).
	Kind string `json:"kind"`

	// Name is the name of the referent (e.g. my-app).
	Name string `json:"name"`

	// APIVersion is the API version of the referent (e.g. apps/v1).
	APIVersion string `json:"apiVersion,omitempty"`
}

// MetricDefinition defines how to transform raw scraped data into a single control metric value.
type MetricDefinition struct {
	// Name is the unique identifier for this control metric (e.g. "total_rps").
	Name string `json:"name"`

	// Provider points to a MetricProviderClass by name.
	Provider string `json:"provider"`

	// Params overrides the configuration from the MetricProviderClass.
	Params map[string]string `json:"params,omitempty"`

	// Filter allows selecting specific samples based on labels.
	Filter map[string]string `json:"filter,omitempty"`

	// Gauge consumes raw scalar values and provides immediate spatial aggregation.
	Gauge *Gauge `json:"gauge,omitempty"`

	// Rate consumes raw counters and calculates Delta Value / Delta Time.
	Rate *Rate `json:"rate,omitempty"`

	// Distribution consumes native buckets and extracts a specific rank.
	Distribution *Distribution `json:"distribution,omitempty"`

	// DecayingDistribution builds a temporal distribution of scalar samples.
	DecayingDistribution *DecayingDistribution `json:"decayingDistribution,omitempty"`

	// Aggregation defines custom temporal and cross-series aggregation.
	Aggregation *Aggregation `json:"aggregation,omitempty"`

	// Scope defines the granularity of the metric.
	// "Global" (default) reports a single aggregated value for the whole workload.
	// "Pod" reports one value per pod; samples from individual containers are
	// summed into their pod's value.
	// "PodContainer" reports one value per pod and per container.
	// "Container" reports one value per container.
	Scope string `json:"scope,omitempty"`

	// Eligibility defines which pod samples the metric considers.
	Eligibility *Eligibility `json:"eligibility,omitempty"`
}

// Eligibility defines which pod samples a metric considers.
type Eligibility struct {
	// StartupSamples considers the samples emitted during the pod startup or
	// shutdown, which are ignored by default.
	StartupSamples bool `json:"startupSamples,omitempty"`

	// StartupGracePeriod ignores the samples emitted by a pod until this long
	// after it started, on top of the default rules, e.g. to ignore the usage
	// of a warm-up. Off by default. Incompatible with StartupSamples.
	StartupGracePeriod *metav1.Duration `json:"startupGracePeriod,omitempty"`
}

type Gauge struct {
	// Aggregation defines how to combine values from multiple pods.
	// Supported: "Avg", "Sum", "Max", "Min". Default: "Avg".
	Aggregation string `json:"aggregation,omitempty"`
}

type Rate struct {
	// Window defines the temporal period over which the rate is calculated.
	// Example: "1m", "5m". "0s" calculates the instantaneous rate, between
	// the last two samples.
	Window metav1.Duration `json:"window"`

	// Aggregation defines how to combine rates from multiple pods.
	// Supported: "Avg", "Sum", "Max", "Min". Default: "Sum".
	Aggregation string `json:"aggregation,omitempty"`
}

type Distribution struct {
	// Percentile is the percentile to calculate (e.g. "p99", "p95").
	Percentile string `json:"percentile"`

	// Aggregation defines how to combine percentiles from multiple pods.
	// Supported: "Avg", "Sum", "Max", "Min". Default: "Max".
	Aggregation string `json:"aggregation,omitempty"`
}

type DecayingDistribution struct {
	// HalfLife is the duration after which a sample's weight is halved.
	// Example: "24h".
	HalfLife metav1.Duration `json:"halfLife"`

	// BucketSize defines the resolution of the histogram.
	// Example: "0.1" (for CPU cores) or "100Mi" (for Memory).
	BucketSize string `json:"bucketSize"`

	// Percentile is the percentile to calculate (e.g. "p100", "p99").
	Percentile string `json:"percentile"`

	// Rate calculates a rate over the specified window before sampling.
	// If set, the input metric is treated as a Counter. "0s" calculates the
	// instantaneous rate, between the last two samples.
	Rate *metav1.Duration `json:"rate,omitempty"`
}

// Aggregation defines the temporal and cross-series aggregation. Aggregation
// turns metrics emitted by metric providers into a control metric.
//
// Temporal aggregation is applied first, per time-series. Cross-series
// aggregation is applied second.
type Aggregation struct {
	// Temporal defines aggregation over a time window.
	Temporal *TemporalAggregation `json:"temporal,omitempty"`
	// Series defines cross-series aggregation.
	Series []SeriesAggregation `json:"series,omitempty"`
}

// TemporalAggregation defines aggregation over a time window. Temporal
// aggregation is applied to each time-series.
//
// For example, the following takes the maximum value over a 1 minute window:
//
//	aggregation:
//	  temporal:
//	    op: "Max"
//	    window: "1m"
type TemporalAggregation struct {
	// Op is the time window aggregation operator. One of 'Avg', 'Last', or 'Max'.
	Op string `json:"op,omitempty"`
	// Window is the duration of the aggregation temporal window.
	// Example: "30s", "1m".
	Window metav1.Duration `json:"window,omitempty"`
}

// SeriesAggregation defines aggregation across timeseries. It is applied after
// temporal aggregation.
//
// For example, the following removes the label 'location', only keeping the
// entry with the maximum value.
//
//	aggregation:
//	  series:
//	  - label: "location"
//	    op: "Max"
//
// It turns timeseries:
//
//	foo{pod='a', location='us-west'} 3
//	foo{pod='a', location='us-east'} 4
//	foo{pod='b', location='us-west'} 2
//	foo{pod='b', location='us-east'} 5
//
// into:
//
//	foo{pod='a'} 4
//	foo{pod='b'} 5
type SeriesAggregation struct {
	// Op is the cross-series aggregation operator. One of 'Min', 'Max', 'Sum',
	// or 'Avg'.
	// +kubebuilder:validation:Enum=Sum;Avg;Min;Max
	// +kubebuilder:default="Sum"
	Op string `json:"op,omitempty"`
	// Label is a label to aggregate and remove. An empty string or "*"
	// aggregates and removes all remaining labels.
	Label string `json:"label,omitempty"`
}

// ScalingPolicyStatus defines the observed state of ScalingPolicy.
type ScalingPolicyStatus struct {
	// CurrentReplicas is the current number of replicas of the target workload.
	CurrentReplicas int32 `json:"currentReplicas"`

	// DesiredReplicas is the number of replicas calculated by the xAS Server.
	DesiredReplicas int32 `json:"desiredReplicas"`

	// Selector is the label selector resolved from the target workload.
	// Used by Agents to identify pods.
	Selector string `json:"selector,omitempty"`

	// LastUpdated is the timestamp of the last recommendation calculation (ISO8601).
	LastUpdated string `json:"lastUpdated"`

	// Recommendations lists the latest recommendation of each recommender.
	Recommendations []RecommendationStatus `json:"recommendations,omitempty"`

	// MetricStatuses lists the current value and status of each metric.
	MetricStatuses []MetricStatus `json:"metricStatuses,omitempty"`
}

type MetricStatus struct {
	Name string `json:"name"`
	// LastUpdated is the timestamp of the last update (ISO8601).
	LastUpdated string `json:"lastUpdated"`
	// Value is the float value represented as a string.
	Value string `json:"value"`
	Error string `json:"error,omitempty"`
}

type RecommendationStatus struct {
	RecommenderName   string                      `json:"recommenderName"`
	Type              string                      `json:"type"`
	Mode              string                      `json:"mode,omitempty"`
	Replicas          *int32                      `json:"replicas,omitempty"`
	Reason            string                      `json:"reason,omitempty"`
	Error             string                      `json:"error,omitempty"`
	WorkloadResources []ResourceRecommendation    `json:"workloadResources,omitempty"`
	PodResources      []PodResourceRecommendation `json:"podResources,omitempty"`
}

// ResourceRecommendation is a set of resource requests/limits for a container,
// or for the pod itself when ContainerName is empty.
type ResourceRecommendation struct {
	// ContainerName is the container this recommendation applies to.
	// Empty means the recommendation applies at the pod level.
	ContainerName string            `json:"containerName,omitempty"`
	Requests      map[string]string `json:"requests,omitempty"`
	Limits        map[string]string `json:"limits,omitempty"`
}

// PodResourceRecommendation targets a specific pod.
type PodResourceRecommendation struct {
	PodName string `json:"podName"`
	// Resources holds recommendations for a container of the pod, or for the pod
	// itself when ContainerName is empty.
	Resources *ResourceRecommendation `json:"resources,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:resource:scope=Cluster

// MetricProviderClass defines a reusable configuration for a metric source.
type MetricProviderClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec MetricProviderClassSpec `json:"spec,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MetricProviderClassList contains a list of MetricProviderClass.
type MetricProviderClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MetricProviderClass `json:"items"`
}

type MetricProviderClassSpec struct {
	// Type defines the provider implementation (e.g. "Prometheus", "Kubelet").
	Type string `json:"type"`

	// Config is a map of static configuration passed to the provider.
	Config map[string]string `json:"config,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:resource:scope=Cluster

// RecommenderClass defines a reusable configuration for a scaling algorithm.
type RecommenderClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec RecommenderClassSpec `json:"spec,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// RecommenderClassList contains a list of RecommenderClass.
type RecommenderClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RecommenderClass `json:"items"`
}

type RecommenderClassSpec struct {
	// Type defines the algorithm (e.g. "Linear", "Cron", "VPA").
	Type string `json:"type"`

	// Config is a map of default configuration passed to the recommender.
	Config map[string]string `json:"config,omitempty"`
}
