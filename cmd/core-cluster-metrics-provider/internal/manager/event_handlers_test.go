package manager

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
)

func TestProviderClassEventHandlers(t *testing.T) {
	newTestManager := func() *Manager {
		return newManager(
			&Options{
				ClusterName:         "default",
				ReconciliationDelay: 0,
				PolicySyncInterval:  time.Minute,
			},
			newFakeProviderClassLister(),
			&fakeXASClient{},
			nil,
		)
	}

	class := &xasv1.MetricProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "promql", ResourceVersion: "1"},
		Spec: xasv1.MetricProviderClassSpec{
			Type:   providerTypePromQL,
			Config: map[string]string{"url": "http://prom:9090"},
		},
	}

	t.Run("add_enqueues_reconcile", func(t *testing.T) {
		m := newTestManager()
		defer m.queue.ShutDown()

		m.providerClassAdded(class)
		if m.queue.Len() != 1 {
			t.Fatalf("queue.Len() = %d, want 1", m.queue.Len())
		}
	})

	t.Run("metadata_only_update_does_not_enqueue_reconcile", func(t *testing.T) {
		m := newTestManager()
		defer m.queue.ShutDown()

		updated := class.DeepCopy()
		updated.ResourceVersion = "2"
		updated.Labels = map[string]string{"owner": "team"}
		m.providerClassUpdated(class, updated)
		if m.queue.Len() != 0 {
			t.Fatalf("queue.Len() = %d, want 0", m.queue.Len())
		}
	})

	t.Run("config_update_enqueues_reconcile", func(t *testing.T) {
		m := newTestManager()
		defer m.queue.ShutDown()

		updated := class.DeepCopy()
		updated.Spec.Config["scrapeInterval"] = "30s"
		m.providerClassUpdated(class, updated)
		if m.queue.Len() != 1 {
			t.Fatalf("queue.Len() = %d, want 1", m.queue.Len())
		}
	})

	t.Run("type_update_enqueues_reconcile", func(t *testing.T) {
		m := newTestManager()
		defer m.queue.ShutDown()

		updated := class.DeepCopy()
		updated.Spec.Type = "Other"
		m.providerClassUpdated(class, updated)
		if m.queue.Len() != 1 {
			t.Fatalf("queue.Len() = %d, want 1", m.queue.Len())
		}
	})

	t.Run("delete_with_tombstone_enqueues_reconcile", func(t *testing.T) {
		m := newTestManager()
		defer m.queue.ShutDown()

		m.providerClassDeleted(cache.DeletedFinalStateUnknown{Key: "promql", Obj: class})
		if m.queue.Len() != 1 {
			t.Fatalf("queue.Len() = %d, want 1", m.queue.Len())
		}
	})

	t.Run("unexpected_and_typed_nil_objects_are_ignored", func(t *testing.T) {
		m := newTestManager()
		defer m.queue.ShutDown()

		var typedNil *xasv1.MetricProviderClass
		m.providerClassAdded("not-a-class")
		m.providerClassAdded(typedNil)
		m.providerClassUpdated(typedNil, class)
		m.providerClassDeleted(cache.DeletedFinalStateUnknown{Key: "bad", Obj: "not-a-class"})
		m.providerClassDeleted(cache.DeletedFinalStateUnknown{Key: "nil", Obj: typedNil})
		if m.queue.Len() != 0 {
			t.Fatalf("queue.Len() = %d, want 0", m.queue.Len())
		}
	})
}
