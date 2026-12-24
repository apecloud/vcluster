package synccontext

import (
	"context"
	"testing"

	"gotest.tools/v3/assert"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type gcMapper struct {
	Mapper
	vName, pName types.NamespacedName
}

func (m gcMapper) VirtualToHost(*SyncContext, types.NamespacedName, client.Object) types.NamespacedName {
	return m.pName
}

func (m gcMapper) HostToVirtual(*SyncContext, types.NamespacedName, client.Object) types.NamespacedName {
	return m.vName
}

type gcManager struct {
	ctrl.Manager
	c client.Client
}

func (m gcManager) GetClient() client.Client    { return m.c }
func (m gcManager) GetAPIReader() client.Reader { return m.c }

type gcClient struct {
	client.Client
	pod      *corev1.Pod
	err      error
	afterGet func()
}

func (c *gcClient) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	if c.err != nil {
		return c.err
	}
	if c.pod == nil || client.ObjectKeyFromObject(c.pod) != key {
		return kerrors.NewNotFound(corev1.Resource("pods"), key.Name)
	}
	c.pod.DeepCopyInto(obj.(*corev1.Pod))
	if c.afterGet != nil {
		c.afterGet()
	}
	return nil
}

func TestObjectCacheGC(t *testing.T) {
	v := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pod", UID: "v1"}}
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "host", Name: "pod-x-default-x-vcluster", UID: "p1"}}
	mapper := gcMapper{vName: client.ObjectKeyFromObject(v), pName: client.ObjectKeyFromObject(p)}
	newV, newP := v.DeepCopy(), p.DeepCopy()
	newV.UID, newP.UID = "v2", "p2"

	newCache := func() *BidirectionalObjectCache {
		cache := NewBidirectionalObjectCache(&corev1.Pod{}, mapper)
		cache.Virtual().Put(v)
		cache.Host().Put(p)
		return cache
	}
	runGC := func(t *testing.T, cache *BidirectionalObjectCache, virtual, host *gcClient) {
		t.Helper()
		ctx := &RegisterContext{
			Context:        t.Context(),
			VirtualManager: gcManager{c: virtual},
			HostManager:    gcManager{c: host},
		}
		cache.gc(ctx, corev1.SchemeGroupVersion.WithKind("Pod"))
	}

	for _, tc := range []struct {
		name          string
		virtual, host *corev1.Pod
		keepV, keepP  bool
	}{
		{"virtual UID changed with live host", newV, p, false, true},
		{"host UID changed with live virtual", v, newP, true, false},
		{"virtual UID changed without host", newV, nil, false, false},
		{"host UID changed without virtual", nil, newP, false, false},
		{"both UIDs changed", newV, newP, false, false},
		{"ordinary host deletion", v, nil, true, true},
		{"ordinary virtual deletion", nil, p, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := newCache()
			runGC(t, cache, &gcClient{pod: tc.virtual}, &gcClient{pod: tc.host})
			_, vOK := cache.Virtual().Get(mapper.vName)
			_, pOK := cache.Host().Get(mapper.pName)
			assert.Equal(t, vOK, tc.keepV)
			assert.Equal(t, pOK, tc.keepP)
		})
	}

	t.Run("host disappears between host and virtual passes", func(t *testing.T) {
		cache := newCache()
		host := &gcClient{pod: p}
		// Only the virtual pass sees both objects missing. It must delete the mapped host key.
		host.afterGet = func() { host.pod = nil }
		runGC(t, cache, &gcClient{}, host)
		assert.Assert(t, host.pod == nil)
		_, vOK := cache.Virtual().Get(mapper.vName)
		_, pOK := cache.Host().Get(mapper.pName)
		assert.Assert(t, !vOK && !pOK)
	})

	t.Run("read error preserves both baselines", func(t *testing.T) {
		cache := newCache()
		runGC(t, cache, &gcClient{err: context.DeadlineExceeded}, &gcClient{})
		gotV, _ := cache.Virtual().Get(mapper.vName)
		gotP, _ := cache.Host().Get(mapper.pName)
		assert.Assert(t, gotV == v && gotP == p)
	})

	t.Run("concurrent replacement survives", func(t *testing.T) {
		cache := newCache()
		host := &gcClient{pod: newP, afterGet: func() { cache.Host().Put(newP) }}
		runGC(t, cache, &gcClient{pod: v}, host)
		gotP, _ := cache.Host().Get(mapper.pName)
		assert.Assert(t, gotP == newP)
	})
}
