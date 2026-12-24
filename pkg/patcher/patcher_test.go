package patcher

import (
	"testing"

	"gotest.tools/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
)

func TestCacheRebase(t *testing.T) {
	key := types.NamespacedName{Name: "cm", Namespace: "ns"}
	configMap := func(resourceVersion string, data map[string]string) *corev1.ConfigMap {
		return &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, ResourceVersion: resourceVersion},
			Data:       data,
		}
	}

	// last synced state
	cached := configMap("1", map[string]string{"a": "1"})
	// read at the start of the sync, with a change made on this side that is not synced yet
	before := configMap("2", map[string]string{"a": "1", "own": "x"})
	// written by the sync, with a value copied from the other side
	written := configMap("3", map[string]string{"a": "1", "own": "x", "copied": "y"})

	tests := []struct {
		name   string
		cached *corev1.ConfigMap
		write  bool
		// expected cache entry, nil if there should be none
		expected *corev1.ConfigMap
	}{
		{
			name:     "keeps own changes unsynced and adopts what the syncer wrote",
			cached:   cached,
			write:    true,
			expected: configMap("3", map[string]string{"a": "1", "copied": "y"}),
		},
		{
			name:     "leaves the cache entry alone if nothing was written",
			cached:   cached,
			expected: cached,
		},
		{
			name:  "removes the cache entry if there was none before",
			write: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := synccontext.NewBidirectionalObjectCache(&corev1.ConfigMap{}, nil).Virtual()
			if tt.cached != nil {
				cache.Put(tt.cached.DeepCopy())
			}

			rebase := newCacheRebase(cache, before.DeepCopy())
			if tt.write {
				cache.Put(written.DeepCopy())
			}
			rebase.apply(&synccontext.SyncContext{})

			got, rebased, ok := cache.GetWithRebased(key)
			if tt.expected == nil {
				assert.Assert(t, !ok && !rebased, "expected no cache entry, got %v", got)
				return
			}
			assert.Assert(t, ok, "expected a cache entry")
			assert.Equal(t, rebased, tt.write)
			assert.Equal(t, got.GetResourceVersion(), tt.expected.ResourceVersion)
			assert.DeepEqual(t, got.(*corev1.ConfigMap).Data, tt.expected.Data)
		})
	}

	t.Run("pod conditions only reflect changes written by the syncer", func(t *testing.T) {
		pod := func(rv string, conditions ...corev1.PodCondition) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, ResourceVersion: rv},
				Status:     corev1.PodStatus{Conditions: conditions},
			}
		}
		notReady := corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse}
		ready := corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue}
		initialized := corev1.PodCondition{Type: corev1.PodInitialized, Status: corev1.ConditionTrue}
		added := corev1.PodCondition{Type: "example.com/Added", Status: corev1.ConditionTrue}
		original := corev1.PodCondition{Type: "example.com/Changed", Status: corev1.ConditionFalse}
		changed := corev1.PodCondition{Type: original.Type, Status: corev1.ConditionTrue}
		deleted := corev1.PodCondition{Type: "example.com/Deleted", Status: corev1.ConditionTrue}
		host := corev1.PodCondition{Type: "example.com/Host", Status: corev1.ConditionTrue}
		hostUpdated := host
		hostUpdated.Reason = "Rechecked"
		hostDeleted := corev1.PodCondition{Type: "example.com/HostDeleted", Status: corev1.ConditionFalse}

		cache := synccontext.NewBidirectionalObjectCache(&corev1.Pod{}, nil).Virtual()
		cache.Put(pod("1", notReady, original, deleted, host, hostDeleted))
		rebase := newCacheRebase(cache, pod("2", notReady, changed, added, host, hostDeleted))
		cache.Put(pod("3", ready, changed, added, hostUpdated, initialized))
		rebase.apply(&synccontext.SyncContext{})

		got, rebased, ok := cache.GetWithRebased(key)
		assert.Assert(t, ok && rebased)
		assert.Equal(t, got.GetResourceVersion(), "3")
		assert.DeepEqual(t, got.(*corev1.Pod).Status.Conditions, []corev1.PodCondition{ready, original, deleted, hostUpdated, initialized})
	})

	t.Run("first pod condition of each type wins", func(t *testing.T) {
		ready := corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue}
		gate := corev1.PodCondition{Type: "example.com/Gate", Status: corev1.ConditionTrue}
		duplicate := gate
		duplicate.Status = corev1.ConditionFalse
		meta := metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}
		before := &corev1.Pod{ObjectMeta: meta, Status: corev1.PodStatus{Conditions: []corev1.PodCondition{ready, ready}}}
		cache := synccontext.NewBidirectionalObjectCache(&corev1.Pod{}, nil).Virtual()
		cache.Put(before.DeepCopy())
		rebase := newCacheRebase(cache, before)
		cache.Put(&corev1.Pod{ObjectMeta: meta, Status: corev1.PodStatus{Conditions: []corev1.PodCondition{ready, gate, duplicate}}})
		rebase.apply(&synccontext.SyncContext{})
		got, ok := cache.Get(key)
		assert.Assert(t, ok)
		assert.DeepEqual(t, got.(*corev1.Pod).Status.Conditions, []corev1.PodCondition{ready, gate})
	})
}
