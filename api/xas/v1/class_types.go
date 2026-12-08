package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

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
