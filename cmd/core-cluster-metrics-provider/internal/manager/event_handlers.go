package manager

import (
	"log/slog"
	"maps"

	"k8s.io/client-go/tools/cache"

	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	xasinformers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/informers/externalversions/xas/v1"
)

func (m *Manager) registerEventHandlers(informer xasinformers.MetricProviderClassInformer) error {
	_, err := informer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    m.providerClassAdded,
		UpdateFunc: m.providerClassUpdated,
		DeleteFunc: m.providerClassDeleted,
	})
	return err
}

func (m *Manager) providerClassAdded(obj any) {
	class, ok := extractProviderClass(obj)
	if !ok {
		return
	}
	slog.Debug("MetricProviderClass added, scheduling reconcile", "providerClass", class.Name)
	m.enqueueReconcile()
}

func (m *Manager) providerClassUpdated(oldObj, newObj any) {
	oldClass, ok1 := extractProviderClass(oldObj)
	newClass, ok2 := extractProviderClass(newObj)
	if !ok1 || !ok2 {
		return
	}
	if shouldReconcileClassUpdate(oldClass, newClass) {
		slog.Debug("MetricProviderClass updated, scheduling reconcile", "providerClass", newClass.Name)
		m.enqueueReconcile()
	}
}

func (m *Manager) providerClassDeleted(obj any) {
	class, ok := extractProviderClass(obj)
	if !ok {
		return
	}
	slog.Debug("MetricProviderClass deleted, scheduling reconcile", "providerClass", class.Name)
	m.enqueueReconcile()
}

func shouldReconcileClassUpdate(oldClass, newClass *xasv1.MetricProviderClass) bool {
	return oldClass.Spec.Type != newClass.Spec.Type || !maps.Equal(oldClass.Spec.Config, newClass.Spec.Config)
}

func extractProviderClass(obj any) (*xasv1.MetricProviderClass, bool) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	class, ok := obj.(*xasv1.MetricProviderClass)
	return class, ok && class != nil
}
