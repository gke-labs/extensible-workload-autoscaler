// Package label defines well-known metric label keys used across xAS.
package label

const (
	// nativePrefix is the label of native xAS labels.
	nativePrefix = "xas.dev/"
	// Pod is the label key identifying the pod a metric belongs to.
	Pod = nativePrefix + "pod"
	// Container is the label key identifying the container a metric belongs to.
	Container = nativePrefix + "container"
	// Hostname is the label key identifying the node a metric was measured
	// on: the well-known label of Kubernetes nodes.
	Hostname = "kubernetes.io/hostname"
)
