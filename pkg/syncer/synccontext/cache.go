package synccontext

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/loft-sh/vcluster/pkg/scheme"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

func NewBidirectionalObjectCache(obj client.Object, mapper Mapper) *BidirectionalObjectCache {
	return &BidirectionalObjectCache{
		vCache: newObjectCache(),
		pCache: newObjectCache(),

		obj: obj,

		mapper: mapper,
	}
}

type BidirectionalObjectCache struct {
	vCache *ObjectCache
	pCache *ObjectCache

	mapper Mapper

	obj client.Object
}

func (o *BidirectionalObjectCache) Virtual() *ObjectCache {
	return o.vCache
}

func (o *BidirectionalObjectCache) Host() *ObjectCache {
	return o.pCache
}

func (o *BidirectionalObjectCache) Start(ctx *RegisterContext) error {
	gvk, err := apiutil.GVKForObject(o.obj, scheme.Scheme)
	if err != nil {
		return fmt.Errorf("gvk for object: %w", err)
	}

	go wait.Until(func() { o.gc(ctx, gvk) }, time.Minute, ctx.Done())
	return nil
}

func (o *BidirectionalObjectCache) gc(ctx *RegisterContext, gvk schema.GroupVersionKind) {
	syncCtx := ctx.ToSyncContext("bidirectional-object-cache")
	sweep := func(cache, peer *ObjectCache, localClient, peerClient client.Client,
		mapPeer func(*SyncContext, types.NamespacedName, client.Object) types.NamespacedName) {
		cache.cache.Range(func(key, val any) bool {
			name := key.(types.NamespacedName)
			state := o.checkCachedObject(ctx, localClient, name, val.(*cacheEntry))
			if state == cacheKeep {
				return true
			}

			// A replacement invalidates this entry even if its peer still exists.
			if state == cacheUIDMismatch && !cache.cache.CompareAndDelete(key, val) {
				return true
			}
			peerName := mapPeer(syncCtx, name, nil)
			var peerEntry *cacheEntry
			if peerName.Name != "" {
				peerEntry = peer.getEntry(peerName)
				if o.checkCachedObject(ctx, peerClient, peerName, peerEntry) != cacheNotFound {
					// Preserve ordinary single-sided deletions for the syncer.
					return true
				}
			}

			if state == cacheNotFound && !cache.cache.CompareAndDelete(key, val) {
				return true
			}
			if peerEntry != nil {
				peer.cache.CompareAndDelete(peerName, peerEntry)
			}
			klog.FromContext(ctx).V(1).Info("Delete from object cache", "gvk", gvk.String(), "key", name.String())
			return true
		})
	}
	sweep(o.pCache, o.vCache, syncCtx.HostClient, syncCtx.VirtualClient, o.mapper.HostToVirtual)
	sweep(o.vCache, o.pCache, syncCtx.VirtualClient, syncCtx.HostClient, o.mapper.VirtualToHost)
}

type cacheState int

const (
	cacheKeep cacheState = iota
	cacheNotFound
	cacheUIDMismatch
)

func (o *BidirectionalObjectCache) checkCachedObject(ctx context.Context, kubeClient client.Client, key types.NamespacedName, cached *cacheEntry) cacheState {
	obj := o.obj.DeepCopyObject().(client.Object)
	err := kubeClient.Get(ctx, key, obj)
	if kerrors.IsNotFound(err) {
		return cacheNotFound
	}
	if err != nil {
		klog.FromContext(ctx).Error(err, "error getting object in object cache garbage collection")
		return cacheKeep
	}
	if cached != nil && cached.obj.GetUID() != "" && obj.GetUID() != "" && cached.obj.GetUID() != obj.GetUID() {
		return cacheUIDMismatch
	}
	return cacheKeep
}

func newObjectCache() *ObjectCache {
	return &ObjectCache{
		cache: sync.Map{},
	}
}

type ObjectCache struct {
	cache sync.Map
}

// Each write stores a new pointer so GC can compare and delete the exact entry it checked.
type cacheEntry struct {
	obj     client.Object
	rebased bool
}

func (o *ObjectCache) Delete(obj client.Object) {
	o.cache.Delete(client.ObjectKeyFromObject(obj))
}

func (o *ObjectCache) Put(obj client.Object) {
	o.cache.Store(client.ObjectKeyFromObject(obj), &cacheEntry{obj: obj})
}

// PutRebased records a partial sync whose baseline can differ from the object
// at the same resource version until the retry succeeds.
func (o *ObjectCache) PutRebased(obj client.Object) {
	o.cache.Store(client.ObjectKeyFromObject(obj), &cacheEntry{obj: obj, rebased: true})
}

func (o *ObjectCache) Get(key types.NamespacedName) (client.Object, bool) {
	obj, _, ok := o.GetWithRebased(key)
	return obj, ok
}

// GetWithRebased reads the object and its rebase flag from the same cache entry.
func (o *ObjectCache) GetWithRebased(key types.NamespacedName) (obj client.Object, rebased, ok bool) {
	entry := o.getEntry(key)
	if entry == nil {
		return nil, false, false
	}
	return entry.obj, entry.rebased, true
}

func (o *ObjectCache) getEntry(key types.NamespacedName) *cacheEntry {
	val, ok := o.cache.Load(key)
	if !ok {
		return nil
	}
	return val.(*cacheEntry)
}
