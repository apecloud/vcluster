package configmaps

import (
	"context"
	"testing"

	"github.com/loft-sh/vcluster/pkg/constants"
	"github.com/loft-sh/vcluster/pkg/syncer"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	syncertesting "github.com/loft-sh/vcluster/pkg/syncer/testing"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	"gotest.tools/assert"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestSync(t *testing.T) {
	baseConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-configmap",
			Namespace: "test",
		},
	}
	updatedConfigMap := &corev1.ConfigMap{
		ObjectMeta: baseConfigMap.ObjectMeta,
		Data: map[string]string{
			"test": "test",
		},
	}
	syncedConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      translate.Default.HostName(nil, baseConfigMap.Name, baseConfigMap.Namespace).Name,
			Namespace: "test",
			Annotations: map[string]string{
				translate.NameAnnotation:          baseConfigMap.Name,
				translate.NamespaceAnnotation:     baseConfigMap.Namespace,
				translate.UIDAnnotation:           "",
				translate.KindAnnotation:          corev1.SchemeGroupVersion.WithKind("ConfigMap").String(),
				translate.HostNamespaceAnnotation: "test",
				translate.HostNameAnnotation:      translate.Default.HostName(nil, baseConfigMap.Name, baseConfigMap.Namespace).Name,
			},
			Labels: map[string]string{
				translate.NamespaceLabel: baseConfigMap.Namespace,
			},
		},
	}
	updatedSyncedConfigMap := &corev1.ConfigMap{
		ObjectMeta: syncedConfigMap.ObjectMeta,
		Data:       updatedConfigMap.Data,
	}
	basePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test",
			Namespace: baseConfigMap.Namespace,
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{
					Name: "test",
					VolumeSource: corev1.VolumeSource{
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{
								Name: baseConfigMap.Name,
							},
						},
					},
				},
			},
		},
	}

	syncertesting.RunTests(t, []*syncertesting.SyncTest{
		{
			Name: "Unused config map",
			InitialVirtualState: []runtime.Object{
				baseConfigMap,
			},
			ExpectedPhysicalState: map[schema.GroupVersionKind][]runtime.Object{
				corev1.SchemeGroupVersion.WithKind("ConfigMap"): {},
			},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncCtx, syncer := syncertesting.FakeStartSyncer(t, ctx, New)
				_, err := syncer.(*configMapSyncer).SyncToHost(syncCtx, synccontext.NewSyncToHostEvent(baseConfigMap))
				assert.NilError(t, err)
			},
		},
		{
			Name: "Used config map",
			InitialVirtualState: []runtime.Object{
				baseConfigMap,
				basePod,
			},
			ExpectedPhysicalState: map[schema.GroupVersionKind][]runtime.Object{
				corev1.SchemeGroupVersion.WithKind("ConfigMap"): {
					syncedConfigMap,
				},
			},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncCtx, syncer := syncertesting.FakeStartSyncer(t, ctx, New)
				_, err := syncer.(*configMapSyncer).SyncToHost(syncCtx, synccontext.NewSyncToHostEvent(baseConfigMap))
				assert.NilError(t, err)
			},
		},
		{
			Name: "Update used config map",
			InitialVirtualState: []runtime.Object{
				updatedConfigMap,
				basePod,
			},
			InitialPhysicalState: []runtime.Object{
				syncedConfigMap,
			},
			ExpectedPhysicalState: map[schema.GroupVersionKind][]runtime.Object{
				corev1.SchemeGroupVersion.WithKind("ConfigMap"): {
					updatedSyncedConfigMap,
				},
			},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncCtx, syncer := syncertesting.FakeStartSyncer(t, ctx, New)
				_, err := syncer.(*configMapSyncer).Sync(syncCtx, synccontext.NewSyncEventWithOld(syncedConfigMap, syncedConfigMap, baseConfigMap, updatedConfigMap))
				assert.NilError(t, err)
			},
		},
		{
			Name: "Remove unused config map",
			InitialVirtualState: []runtime.Object{
				updatedConfigMap,
			},
			InitialPhysicalState: []runtime.Object{
				syncedConfigMap,
			},
			ExpectedPhysicalState: map[schema.GroupVersionKind][]runtime.Object{
				corev1.SchemeGroupVersion.WithKind("ConfigMap"): {},
			},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncCtx, syncer := syncertesting.FakeStartSyncer(t, ctx, New)
				_, err := syncer.(*configMapSyncer).Sync(syncCtx, synccontext.NewSyncEventWithOld(syncedConfigMap, syncedConfigMap, updatedConfigMap, updatedConfigMap))
				assert.NilError(t, err)
			},
		},
	})
}

const (
	configTypeLabel    = "config.kubeblocks.io/config-type"
	revisionAnnotation = "config.kubeblocks.io/configuration-revision"
)

func virtualConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: "mysql-replication-config", Namespace: "mysql", UID: "config-uid",
			Labels: map[string]string{
				configTypeLabel:                             "instance",
				"app.kubernetes.io/instance":                "demo",
				"apps.kubeblocks.io/component-name":         "mysql",
				"config.kubeblocks.io/config-spec":          "replication",
				"config.kubeblocks.io/config-template-name": "mysql-config",
			},
			Annotations: map[string]string{
				revisionAnnotation:               "6",
				constants.SyncResourceAnnotation: "true",
			},
		},
		Data:       map[string]string{"my.cnf": "port=3306"},
		BinaryData: map[string][]byte{"binary": {1, 2, 3}},
	}
}

func configMapTestContext(t *testing.T, virtual ...runtime.Object) *synccontext.RegisterContext {
	t.Helper()
	previous := translate.Default
	t.Cleanup(func() { translate.Default = previous })
	test := &syncertesting.SyncTest{InitialVirtualState: virtual}
	host, guest, cfg := test.Setup()
	return syncertesting.NewFakeRegisterContext(cfg, host, guest)
}

func startConfigMapSyncer(t *testing.T, register *synccontext.RegisterContext) (*synccontext.SyncContext, *configMapSyncer) {
	t.Helper()
	ctx, obj := syncertesting.FakeStartSyncer(t, register, New)
	return ctx, obj.(*configMapSyncer)
}

func getConfigMap(t *testing.T, c client.Client, key client.ObjectKey) *corev1.ConfigMap {
	t.Helper()
	cm := &corev1.ConfigMap{}
	assert.NilError(t, c.Get(t.Context(), key, cm))
	return cm
}

func syncConfigMapToHost(t *testing.T, ctx *synccontext.SyncContext, s *configMapSyncer, vObj *corev1.ConfigMap) *corev1.ConfigMap {
	t.Helper()
	_, err := s.SyncToHost(ctx, synccontext.NewSyncToHostEvent(vObj))
	assert.NilError(t, err)
	return getConfigMap(t, ctx.HostClient, s.VirtualToHost(ctx, client.ObjectKeyFromObject(vObj), vObj))
}

func assertIsolatedMetadata(t *testing.T, vObj, pObj *corev1.ConfigMap, controller string) {
	t.Helper()
	labels := map[string]string{
		translate.MarkerLabel:    translate.VClusterName,
		translate.NamespaceLabel: vObj.Namespace,
	}
	if controller != "" {
		labels[translate.ControllerLabel] = controller
	}
	assert.DeepEqual(t, pObj.Labels, labels)
	assert.DeepEqual(t, pObj.Annotations, map[string]string{
		translate.NameAnnotation:          vObj.Name,
		translate.NamespaceAnnotation:     vObj.Namespace,
		translate.UIDAnnotation:           string(vObj.UID),
		translate.KindAnnotation:          corev1.SchemeGroupVersion.WithKind("ConfigMap").String(),
		translate.HostNameAnnotation:      pObj.Name,
		translate.HostNamespaceAnnotation: pObj.Namespace,
	})
}

func TestConfigMapDefaultBidirectionalSync(t *testing.T) {
	ctx, s := startConfigMapSyncer(t, configMapTestContext(t))
	vObj := virtualConfigMap()
	assert.NilError(t, ctx.VirtualClient.Create(ctx, vObj))
	pObj := syncConfigMapToHost(t, ctx, s, vObj)
	assert.Equal(t, pObj.Labels[configTypeLabel], "instance")
	assert.Equal(t, pObj.Annotations[revisionAnnotation], "6")

	old := pObj.DeepCopy()
	pObj.Labels[configTypeLabel] = "updated"
	pObj.Annotations[revisionAnnotation] = "7"
	assert.NilError(t, ctx.HostClient.Update(ctx, pObj))
	_, err := s.Sync(ctx, synccontext.NewSyncEventWithOld(old, pObj, vObj.DeepCopy(), vObj))
	assert.NilError(t, err)
	stored := getConfigMap(t, ctx.VirtualClient, client.ObjectKeyFromObject(vObj))
	assert.Equal(t, stored.Labels[configTypeLabel], "updated")
	assert.Equal(t, stored.Annotations[revisionAnnotation], "7")
}

func TestIsolatedConfigMapCreation(t *testing.T) {
	register := configMapTestContext(t)
	register.Config.Sync.ToHost.ConfigMaps.IsolateHost = true
	ctx, s := startConfigMapSyncer(t, register)
	previous := translate.Owner
	t.Cleanup(func() { translate.Owner = previous })
	translate.Owner = &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: "owner", UID: "owner-uid", Namespace: ctx.Config.HostNamespace},
	}

	vObj := virtualConfigMap()
	vObj.Immutable = ptr.To(true)
	before := vObj.DeepCopy()
	pObj := syncConfigMapToHost(t, ctx, s, vObj)
	assert.DeepEqual(t, vObj, before)
	assertIsolatedMetadata(t, vObj, pObj, "")
	assert.DeepEqual(t, pObj.OwnerReferences, []metav1.OwnerReference{{
		APIVersion: "v1", Kind: "ConfigMap", Name: "owner", UID: "owner-uid", Controller: ptr.To(false),
	}})
	assert.DeepEqual(t, pObj.Data, vObj.Data)
	assert.DeepEqual(t, pObj.BinaryData, vObj.BinaryData)
	assert.DeepEqual(t, pObj.Immutable, vObj.Immutable)
	assert.Assert(t, translate.Default.IsManaged(ctx, pObj))
}

type configMapWriteClient struct {
	client.Client
	writes int
}

func (c *configMapWriteClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	c.writes++
	return c.Client.Create(ctx, obj, opts...)
}

func (c *configMapWriteClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	c.writes++
	return c.Client.Delete(ctx, obj, opts...)
}

func (c *configMapWriteClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	c.writes++
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *configMapWriteClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	c.writes++
	stored := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), stored); err != nil {
		return err
	}
	cm := obj.(*corev1.ConfigMap)
	if ptr.Deref(stored.Immutable, false) && (!apiequality.Semantic.DeepEqual(stored.Data, cm.Data) ||
		!apiequality.Semantic.DeepEqual(stored.BinaryData, cm.BinaryData)) {
		return kerrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, cm.Name, field.ErrorList{
			field.Forbidden(field.NewPath("data"), "cannot change data on an immutable ConfigMap"),
		})
	}
	return c.Client.Update(ctx, obj, opts...)
}

func TestIsolatedConfigMapSync(t *testing.T) {
	register := configMapTestContext(t)
	register.Config.Sync.ToHost.ConfigMaps.IsolateHost = true
	ctx, s := startConfigMapSyncer(t, register)
	vObj := virtualConfigMap()
	assert.NilError(t, ctx.VirtualClient.Create(ctx, vObj))
	pObj := syncConfigMapToHost(t, ctx, s, vObj)
	oldHost, oldVirtual := pObj.DeepCopy(), vObj.DeepCopy()

	pObj.Labels[translate.ControllerLabel] = "controller"
	pObj.Labels[configTypeLabel] = "instance"
	pObj.Annotations["config.kubeblocks.io/revision-reconcile-phase-6"] = "skip reconfigure"
	pObj.Data["my.cnf"] = "changed"
	pObj.BinaryData["binary"][0] = 42
	assert.NilError(t, ctx.HostClient.Update(ctx, pObj))

	host := &configMapWriteClient{Client: ctx.HostClient}
	virtual := &configMapWriteClient{Client: ctx.VirtualClient}
	ctx.HostClient, ctx.VirtualClient = host, virtual
	event := synccontext.NewSyncEventWithOld(oldHost, pObj, oldVirtual, vObj)
	_, err := s.Sync(ctx, event)
	assert.NilError(t, err)
	assert.Equal(t, virtual.writes, 0)
	assert.Equal(t, host.writes, 1)
	assert.DeepEqual(t, event.Virtual, oldVirtual)
	assert.DeepEqual(t, getConfigMap(t, virtual, client.ObjectKeyFromObject(vObj)), oldVirtual)
	stored := getConfigMap(t, host, client.ObjectKeyFromObject(pObj))
	assertIsolatedMetadata(t, vObj, stored, "controller")
	assert.DeepEqual(t, stored.Data, oldVirtual.Data)
	assert.DeepEqual(t, stored.BinaryData, oldVirtual.BinaryData)
	event.Host.Data["my.cnf"] = "mutated"
	event.Host.BinaryData["binary"][0] = 99
	assert.DeepEqual(t, event.Virtual, oldVirtual)

	// Only virtual business metadata changed since the last sync.
	vObj.Labels[configTypeLabel] = "updated"
	vObj.Annotations[revisionAnnotation] = "7"
	assert.NilError(t, virtual.Update(ctx, vObj))
	host.writes, virtual.writes = 0, 0
	before := vObj.DeepCopy()
	_, err = s.Sync(ctx, synccontext.NewSyncEventWithOld(stored.DeepCopy(), stored, oldVirtual, vObj))
	assert.NilError(t, err)
	assert.Equal(t, host.writes, 0)
	assert.Equal(t, virtual.writes, 0)
	assert.DeepEqual(t, vObj, before)
}

func TestIsolatedConfigMapMigration(t *testing.T) {
	ctx, s := startConfigMapSyncer(t, configMapTestContext(t))
	vObj := virtualConfigMap()
	vObj.Labels["release"] = "old"
	pObj := syncConfigMapToHost(t, ctx, s, vObj)
	assert.Equal(t, pObj.Labels[translate.HostLabel("release")], "old")
	assert.Equal(t, pObj.Labels[configTypeLabel], "instance")
	assert.Equal(t, pObj.Annotations[revisionAnnotation], "6")
	assert.Assert(t, pObj.Annotations[translate.ManagedAnnotationsAnnotation] != "")

	ctx.Config.Sync.ToHost.ConfigMaps.IsolateHost = true
	_, err := s.Sync(ctx, synccontext.NewSyncEventWithOld(pObj.DeepCopy(), pObj, vObj.DeepCopy(), vObj))
	assert.NilError(t, err)
	assertIsolatedMetadata(t, vObj, getConfigMap(t, ctx.HostClient, client.ObjectKeyFromObject(pObj)), "")
}

func TestIsolatedImmutableConfigMap(t *testing.T) {
	register := configMapTestContext(t)
	register.Config.Sync.ToHost.ConfigMaps.IsolateHost = true
	ctx, s := startConfigMapSyncer(t, register)
	vObj := virtualConfigMap()
	pObj := syncConfigMapToHost(t, ctx, s, vObj)
	oldHost := pObj.DeepCopy()
	pObj.Immutable = ptr.To(true)
	pObj.Labels[configTypeLabel] = "instance"
	pObj.Data["my.cnf"] = "immutable"
	pObj.BinaryData["binary"][0] = 42
	assert.NilError(t, ctx.HostClient.Update(ctx, pObj))

	host := &configMapWriteClient{Client: ctx.HostClient}
	ctx.HostClient = host
	before := pObj.DeepCopy()
	_, err := s.Sync(ctx, synccontext.NewSyncEventWithOld(oldHost, pObj, vObj.DeepCopy(), vObj))
	assert.NilError(t, err)
	assert.Equal(t, host.writes, 1)
	stored := getConfigMap(t, host, client.ObjectKeyFromObject(pObj))
	assertIsolatedMetadata(t, vObj, stored, "")
	assert.DeepEqual(t, stored.Immutable, before.Immutable)
	assert.DeepEqual(t, stored.Data, before.Data)
	assert.DeepEqual(t, stored.BinaryData, before.BinaryData)
}

func TestIsolatedConfigMapDeletion(t *testing.T) {
	register := configMapTestContext(t)
	register.Config.Sync.ToHost.ConfigMaps.IsolateHost = true
	ctx, s := startConfigMapSyncer(t, register)
	vObj := virtualConfigMap()
	pObj := syncConfigMapToHost(t, ctx, s, vObj)
	pObj.Annotations = nil
	assert.NilError(t, ctx.HostClient.Update(ctx, pObj))
	event := synccontext.NewSyncToVirtualEvent(pObj)
	event.VirtualOld = vObj
	_, err := s.SyncToVirtual(ctx, event)
	assert.NilError(t, err)
	assert.Assert(t, kerrors.IsNotFound(ctx.HostClient.Get(ctx, client.ObjectKeyFromObject(pObj), &corev1.ConfigMap{})))
}

func TestIsolatedConfigMapSkipsImport(t *testing.T) {
	register := configMapTestContext(t)
	register.Config.Sync.ToHost.ConfigMaps.All = true
	register.Config.Sync.ToHost.ConfigMaps.IsolateHost = true
	ctx, s := startConfigMapSyncer(t, register)
	assert.DeepEqual(t, s.Importer, syncer.NewNoopImporter())

	vKey := client.ObjectKey{Name: "unknown", Namespace: "mysql"}
	pObj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: "unknown-host", Namespace: ctx.Config.HostNamespace,
		Annotations: map[string]string{
			translate.NameAnnotation:      vKey.Name,
			translate.NamespaceAnnotation: vKey.Namespace,
		},
	}}
	assert.NilError(t, ctx.HostClient.Create(ctx, pObj))
	pKey := client.ObjectKeyFromObject(pObj)
	assert.Equal(t, s.HostToVirtual(ctx, pKey, pObj), vKey)
	_, err := s.SyncToVirtual(ctx, synccontext.NewSyncToVirtualEvent(pObj))
	assert.NilError(t, err)
	assert.Assert(t, kerrors.IsNotFound(ctx.VirtualClient.Get(ctx, vKey, &corev1.ConfigMap{})))
	assert.NilError(t, ctx.HostClient.Get(ctx, pKey, &corev1.ConfigMap{}))
}

type keepNameTranslator struct{ translate.Translator }

func (tr keepNameTranslator) HostName(ctx *synccontext.SyncContext, name, namespace string) client.ObjectKey {
	return client.ObjectKey{Name: name, Namespace: tr.HostNamespace(ctx, namespace)}
}

func TestIsolatedRootCAConfigMapColdStart(t *testing.T) {
	register := configMapTestContext(t)
	register.Config.Sync.ToHost.ConfigMaps.IsolateHost = true
	ctx, s := startConfigMapSyncer(t, register)
	// Exercise the special mapping when the translator leaves the original name intact.
	translate.Default = keepNameTranslator{translate.Default}
	vObj := virtualConfigMap()
	vObj.Name = "kube-root-ca.crt"
	pObj := syncConfigMapToHost(t, ctx, s, vObj)
	assert.Equal(t, pObj.Name, "vcluster-kube-root-ca.crt-x-"+translate.VClusterName)
	assertIsolatedMetadata(t, vObj, pObj, "")
	pKey := client.ObjectKeyFromObject(pObj)
	assert.Equal(t, s.HostToVirtual(ctx, pKey, pObj), client.ObjectKeyFromObject(vObj))
	assert.Assert(t, translate.ShouldDeleteHostObject(pObj))
	_, err := s.SyncToVirtual(ctx, synccontext.NewSyncToVirtualEvent(pObj))
	assert.NilError(t, err)
	assert.Assert(t, kerrors.IsNotFound(ctx.HostClient.Get(ctx, pKey, &corev1.ConfigMap{})))
}

func TestIsolatedConfigMapPodReferences(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "mysql"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "mysql",
				EnvFrom: []corev1.EnvFromSource{{
					ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "env"}},
				}},
			}},
			Volumes: []corev1.Volume{{
				Name: "config",
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "volume"}},
				},
			}},
		},
	}
	register := configMapTestContext(t, pod)
	register.Config.Sync.ToHost.ConfigMaps.IsolateHost = true
	ctx, s := startConfigMapSyncer(t, register)
	store := ctx.Mappings.Store()
	for _, name := range []string{"env", "volume"} {
		vObj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: pod.Namespace}}
		pObj := syncConfigMapToHost(t, ctx, s, vObj)
		assertIsolatedMetadata(t, vObj, pObj, "")
		mapping, err := synccontext.NewNameMappingFrom(pObj, vObj)
		assert.NilError(t, err)
		refs := store.ReferencesTo(ctx, mapping.Virtual())
		assert.Equal(t, len(refs), 1)
		assert.Equal(t, refs[0].VirtualName, client.ObjectKeyFromObject(pod))
		assert.NilError(t, store.DeleteReferenceAndSave(ctx, mapping, refs[0]))
		_, err = s.Sync(ctx, synccontext.NewSyncEventWithOld(pObj.DeepCopy(), pObj, vObj.DeepCopy(), vObj))
		assert.NilError(t, err)
		assert.Assert(t, kerrors.IsNotFound(ctx.HostClient.Get(ctx, mapping.HostName, &corev1.ConfigMap{})))
	}
}
