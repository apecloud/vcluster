package syncer

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/loft-sh/vcluster/pkg/mappings"
	"github.com/loft-sh/vcluster/pkg/patcher"
	"github.com/loft-sh/vcluster/pkg/scheme"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	syncertesting "github.com/loft-sh/vcluster/pkg/syncer/testing"
	"github.com/loft-sh/vcluster/pkg/syncer/translator"
	syncertypes "github.com/loft-sh/vcluster/pkg/syncer/types"
	"github.com/loft-sh/vcluster/pkg/util/loghelper"
	testingutil "github.com/loft-sh/vcluster/pkg/util/testing"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	"gotest.tools/v3/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// named mock instead of fake because there's a real "fake" syncer that syncs fake objects
type mockSyncer struct {
	syncertypes.GenericTranslator
}

func NewMockSyncer(ctx *synccontext.RegisterContext) (syncertypes.Syncer, error) {
	mapper, err := ctx.Mappings.ByGVK(mappings.Secrets())
	if err != nil {
		return nil, err
	}

	return &mockSyncer{
		GenericTranslator: translator.NewGenericTranslator(ctx, "secrets", &corev1.Secret{}, mapper),
	}, nil
}

func (s *mockSyncer) Syncer() syncertypes.Sync[client.Object] {
	return ToGenericSyncer[*corev1.Secret](s)
}

// SyncToHost is called when a virtual object was created and needs to be synced down to the physical cluster
func (s *mockSyncer) SyncToHost(ctx *synccontext.SyncContext, event *synccontext.SyncToHostEvent[*corev1.Secret]) (ctrl.Result, error) {
	pObj := translate.HostMetadata(event.Virtual, s.VirtualToHost(ctx, types.NamespacedName{Name: event.Virtual.GetName(), Namespace: event.Virtual.GetNamespace()}, event.Virtual))
	if pObj == nil {
		return ctrl.Result{}, errors.New("naive translate create failed")
	}

	return patcher.CreateHostObject(ctx, event.Virtual, pObj, s.EventRecorder(), false)
}

// Sync is called to sync a virtual object with a physical object
func (s *mockSyncer) Sync(ctx *synccontext.SyncContext, event *synccontext.SyncEvent[*corev1.Secret]) (_ ctrl.Result, retErr error) {
	patch, err := patcher.NewSyncerPatcher(ctx, event.Host, event.Virtual)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("new syncer patcher: %w", err)
	}
	defer func() {
		if err := patch.Patch(ctx, event.Host, event.Virtual); err != nil {
			retErr = utilerrors.NewAggregate([]error{retErr, err})
		}
	}()

	event.Host.Annotations = translate.HostAnnotations(event.Virtual, event.Host)
	event.Host.Labels = translate.HostLabels(event.Virtual, event.Host)

	// check data
	event.Virtual.Data, event.Host.Data = patcher.CopyBidirectional(
		event.VirtualOld.Data,
		event.Virtual.Data,
		event.HostOld.Data,
		event.Host.Data,
	)

	return ctrl.Result{}, nil
}

func (s *mockSyncer) SyncToVirtual(ctx *synccontext.SyncContext, event *synccontext.SyncToVirtualEvent[*corev1.Secret]) (_ ctrl.Result, retErr error) {
	// virtual object is not here anymore, so we delete
	return patcher.DeleteHostObject(ctx, event.Host, event.VirtualOld, "virtual object was deleted")
}

var _ syncertypes.Syncer = &mockSyncer{}

var (
	namespaceInVClusterA = "default"
)

type fakeSource struct {
	m sync.Mutex

	queue workqueue.TypedRateLimitingInterface[ctrl.Request]
}

func (f *fakeSource) String() string {
	return "fake-source"
}

func (f *fakeSource) Add(request reconcile.Request) {
	f.m.Lock()
	defer f.m.Unlock()

	f.queue.Add(request)
}

func (f *fakeSource) Start(_ context.Context, queue workqueue.TypedRateLimitingInterface[ctrl.Request]) error {
	f.m.Lock()
	defer f.m.Unlock()

	f.queue = queue
	return nil
}

func TestController(t *testing.T) {
	translator := translate.NewSingleNamespaceTranslator(testingutil.DefaultTestTargetNamespace)

	type testCase struct {
		Name string

		EnqueueObjs []types.NamespacedName

		InitialPhysicalState []runtime.Object
		InitialVirtualState  []runtime.Object

		ExpectedPhysicalState map[schema.GroupVersionKind][]runtime.Object
		ExpectedVirtualState  map[schema.GroupVersionKind][]runtime.Object

		Compare syncertesting.Compare
	}

	testCases := []testCase{
		{
			Name: "should sync down",

			EnqueueObjs: []types.NamespacedName{
				{Name: "a", Namespace: namespaceInVClusterA},
			},

			InitialVirtualState: []runtime.Object{
				// secret that might be created by ingress controller or cert managers
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "a",
						Namespace: namespaceInVClusterA,
						UID:       "123",
					},
				},
			},

			InitialPhysicalState: []runtime.Object{
				// secret that might be created by ingress controller or cert managers
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "a",
						Namespace: testingutil.DefaultTestTargetNamespace,
						UID:       "123",
					},
				},
			},

			ExpectedVirtualState: map[schema.GroupVersionKind][]runtime.Object{
				// existing secret should remain
				corev1.SchemeGroupVersion.WithKind("Secret"): {
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "a",
							Namespace: namespaceInVClusterA,
							UID:       "123",
						},
					},
				},
			},

			ExpectedPhysicalState: map[schema.GroupVersionKind][]runtime.Object{
				// existing secret should remain
				corev1.SchemeGroupVersion.WithKind("Secret"): {
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "a",
							Namespace: testingutil.DefaultTestTargetNamespace,
							UID:       "123",
						},
					},
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      translator.HostName(nil, "a", namespaceInVClusterA).Name,
							Namespace: testingutil.DefaultTestTargetNamespace,
							Annotations: map[string]string{
								translate.NameAnnotation:          "a",
								translate.NamespaceAnnotation:     namespaceInVClusterA,
								translate.UIDAnnotation:           "123",
								translate.KindAnnotation:          corev1.SchemeGroupVersion.WithKind("Secret").String(),
								translate.HostNameAnnotation:      translator.HostName(nil, "a", namespaceInVClusterA).Name,
								translate.HostNamespaceAnnotation: testingutil.DefaultTestTargetNamespace,
							},
							Labels: map[string]string{
								translate.NamespaceLabel: namespaceInVClusterA,
							},
						},
					},
				},
			},
		},
	}

	for i, tc := range testCases {
		t.Logf("running test #%d: %s", i, tc.Name)

		// setup mocks
		ctx := context.Background()
		pClient := testingutil.NewFakeClient(scheme.Scheme, tc.InitialPhysicalState...)
		vClient := testingutil.NewFakeClient(scheme.Scheme, tc.InitialVirtualState...)

		fakeContext := syncertesting.NewFakeRegisterContext(testingutil.NewFakeConfig(), pClient, vClient)
		syncer, err := NewMockSyncer(fakeContext)
		assert.NilError(t, err)

		assert.Check(t, fakeContext.Config.HostConfig != nil)

		syncController, err := NewSyncController(fakeContext, syncer)
		assert.NilError(t, err)

		genericController, err := syncController.Build(fakeContext)
		assert.NilError(t, err)

		source := &fakeSource{}
		err = genericController.Watch(source)
		assert.NilError(t, err)

		go func() {
			err = genericController.Start(fakeContext)
			assert.NilError(t, err)
		}()

		time.Sleep(time.Second)

		// execute
		for _, req := range tc.EnqueueObjs {
			source.Add(ctrl.Request{NamespacedName: req})
		}

		time.Sleep(time.Second)

		// assert expected result
		// Compare states
		if tc.ExpectedPhysicalState != nil {
			for gvk, objs := range tc.ExpectedPhysicalState {
				err := syncertesting.CompareObjs(ctx, t, tc.Name+" physical state", fakeContext.HostManager.GetClient(), gvk, scheme.Scheme, objs, tc.Compare)
				if err != nil {
					t.Fatalf("%s - Physical State mismatch: %v", tc.Name, err)
				}
			}
		}
		if tc.ExpectedVirtualState != nil {
			for gvk, objs := range tc.ExpectedVirtualState {
				err := syncertesting.CompareObjs(ctx, t, tc.Name+" virtual state", fakeContext.VirtualManager.GetClient(), gvk, scheme.Scheme, objs, tc.Compare)
				if err != nil {
					t.Fatalf("%s - Virtual State mismatch: %v", tc.Name, err)
				}
			}
		}
	}
}

func TestReconcile(t *testing.T) {
	translator := translate.NewSingleNamespaceTranslator(testingutil.DefaultTestTargetNamespace)

	type testCase struct {
		Name  string
		Focus bool

		Syncer func(ctx *synccontext.RegisterContext) (syncertypes.Syncer, error)

		EnqueueObjs []types.NamespacedName

		InitialPhysicalState []runtime.Object
		InitialVirtualState  []runtime.Object

		CreatePhysicalObjects []client.Object
		CreateVirtualObjects  []client.Object

		ExpectedPhysicalState map[schema.GroupVersionKind][]runtime.Object
		ExpectedVirtualState  map[schema.GroupVersionKind][]runtime.Object

		Compare syncertesting.Compare

		shouldErr bool
		errMsg    string
	}

	testCases := []testCase{
		{
			Name:   "should sync down",
			Syncer: NewMockSyncer,

			EnqueueObjs: []types.NamespacedName{
				{Name: "a", Namespace: namespaceInVClusterA},
			},

			InitialVirtualState: []runtime.Object{
				// secret that might be created by ingress controller or cert managers
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "a",
						Namespace: namespaceInVClusterA,
						UID:       "123",
					},
				},
			},

			InitialPhysicalState: []runtime.Object{
				// secret that might be created by ingress controller or cert managers
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "a",
						Namespace: testingutil.DefaultTestTargetNamespace,
						UID:       "123",
					},
				},
			},

			ExpectedVirtualState: map[schema.GroupVersionKind][]runtime.Object{
				// existing secret should remain
				corev1.SchemeGroupVersion.WithKind("Secret"): {
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "a",
							Namespace: namespaceInVClusterA,
							UID:       "123",
						},
					},
				},
			},

			ExpectedPhysicalState: map[schema.GroupVersionKind][]runtime.Object{
				// existing secret should remain
				corev1.SchemeGroupVersion.WithKind("Secret"): {
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "a",
							Namespace: testingutil.DefaultTestTargetNamespace,
							UID:       "123",
						},
					},
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      translator.HostName(nil, "a", namespaceInVClusterA).Name,
							Namespace: testingutil.DefaultTestTargetNamespace,
							Annotations: map[string]string{
								translate.NameAnnotation:          "a",
								translate.NamespaceAnnotation:     namespaceInVClusterA,
								translate.UIDAnnotation:           "123",
								translate.KindAnnotation:          corev1.SchemeGroupVersion.WithKind("Secret").String(),
								translate.HostNamespaceAnnotation: testingutil.DefaultTestTargetNamespace,
								translate.HostNameAnnotation:      translator.HostName(nil, "a", namespaceInVClusterA).Name,
							},
							Labels: map[string]string{
								translate.NamespaceLabel: namespaceInVClusterA,
							},
						},
					},
				},
			},

			shouldErr: false,
		},
		{
			Name:   "should adopt object of desired name when already exists",
			Syncer: NewMockSyncer,

			EnqueueObjs: []types.NamespacedName{
				{Name: "a", Namespace: namespaceInVClusterA},
			},

			InitialVirtualState: []runtime.Object{
				// secret that might be created by ingress controller or cert managers
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "a",
						Namespace: namespaceInVClusterA,
						UID:       "123",
					},
					Data: map[string][]byte{
						"datakey1": []byte("datavalue1"),
					},
				},
			},

			InitialPhysicalState: []runtime.Object{
				// existing object doesn't have annotations/labels indicating it is owned, but has the name of the synced object
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      translator.HostName(nil, "a", namespaceInVClusterA).Name,
						Namespace: testingutil.DefaultTestTargetNamespace,
						Annotations: map[string]string{
							"app": "existing",
						},
						Labels: map[string]string{
							"app": "existing",
						},
					},
					Data: map[string][]byte{
						"datakey1": []byte("datavalue1"),
					},
				},
			},

			ExpectedVirtualState: map[schema.GroupVersionKind][]runtime.Object{
				// existing secret should remain
				corev1.SchemeGroupVersion.WithKind("Secret"): {
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "a",
							Namespace: namespaceInVClusterA,
							UID:       "123",
						},
						Data: map[string][]byte{
							"datakey1": []byte("datavalue1"),
						},
					},
				},
			},

			ExpectedPhysicalState: map[schema.GroupVersionKind][]runtime.Object{
				// existing secret should remain
				corev1.SchemeGroupVersion.WithKind("Secret"): {
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      translator.HostName(nil, "a", namespaceInVClusterA).Name,
							Namespace: testingutil.DefaultTestTargetNamespace,
							Annotations: map[string]string{
								"app":                             "existing",
								translate.NameAnnotation:          "a",
								translate.NamespaceAnnotation:     namespaceInVClusterA,
								translate.UIDAnnotation:           "123",
								translate.KindAnnotation:          corev1.SchemeGroupVersion.WithKind("Secret").String(),
								translate.HostNameAnnotation:      translator.HostName(nil, "a", namespaceInVClusterA).Name,
								translate.HostNamespaceAnnotation: testingutil.DefaultTestTargetNamespace,
							},
							Labels: map[string]string{
								translate.NamespaceLabel: namespaceInVClusterA,
							},
						},
						Data: map[string][]byte{
							"datakey1": []byte("datavalue1"),
						},
					},
				},
			},
		},
		{
			Name:   "should not adopt virtual object",
			Syncer: NewMockSyncer,

			EnqueueObjs: []types.NamespacedName{
				{Name: "abc", Namespace: testingutil.DefaultTestTargetNamespace},
			},

			CreateVirtualObjects: []client.Object{
				// secret that might be created by ingress controller or cert managers
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "abc",
						Namespace: namespaceInVClusterA,
						UID:       "123",
					},
				},
			},

			CreatePhysicalObjects: []client.Object{
				// existing object doesn't have annotations/labels indicating it is owned, but has the name of the synced object
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "abc",
						Namespace: testingutil.DefaultTestTargetNamespace,
						Annotations: map[string]string{
							translate.NameAnnotation:      "abc",
							translate.NamespaceAnnotation: namespaceInVClusterA,
						},
						Labels: map[string]string{
							translate.MarkerLabel: translate.VClusterName,
						},
					},
					Data: map[string][]byte{
						"datakey1": []byte("datavalue1"),
					},
				},
			},

			ExpectedVirtualState: map[schema.GroupVersionKind][]runtime.Object{
				// existing secret should remain
				corev1.SchemeGroupVersion.WithKind("Secret"): {
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "abc",
							Namespace: namespaceInVClusterA,
							UID:       "123",
						},
					},
				},
			},

			ExpectedPhysicalState: map[schema.GroupVersionKind][]runtime.Object{
				// existing secret should remain
				corev1.SchemeGroupVersion.WithKind("Secret"): {
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "abc",
							Namespace: testingutil.DefaultTestTargetNamespace,
							Annotations: map[string]string{
								translate.NameAnnotation:      "abc",
								translate.NamespaceAnnotation: namespaceInVClusterA,
							},
							Labels: map[string]string{
								translate.MarkerLabel: translate.VClusterName,
							},
						},
						Data: map[string][]byte{
							"datakey1": []byte("datavalue1"),
						},
					},
				},
			},
		},
	}
	sort.SliceStable(testCases, func(i, j int) bool {
		// place focused tests first
		return testCases[i].Focus && !testCases[j].Focus
	})
	// record if any tests were focused
	hasFocus := false
	for i, tc := range testCases {
		t.Logf("running test #%d: %s", i, tc.Name)
		if tc.Focus {
			hasFocus = true
			t.Log("test is focused")
		} else if hasFocus { // fail if any tests were focused
			t.Fatal("some tests are focused")
		}

		// testing scenario:
		// virt object queued (existing, nonexisting)
		// corresponding physical object (nil, not-nil)

		// setup mocks
		options := &syncertypes.Options{}
		ctx := context.Background()
		pClient := testingutil.NewFakeClient(scheme.Scheme, tc.InitialPhysicalState...)
		vClient := testingutil.NewFakeClient(scheme.Scheme, tc.InitialVirtualState...)

		fakeContext := syncertesting.NewFakeRegisterContext(testingutil.NewFakeConfig(), pClient, vClient)
		syncer, err := tc.Syncer(fakeContext)
		assert.NilError(t, err)

		controller := &SyncController{
			syncer: syncer,

			genericSyncer: syncer.Syncer(),

			log:            loghelper.New(syncer.Name()),
			vEventRecorder: &testingutil.FakeEventRecorder{},
			physicalClient: pClient,

			hostNameRequestLookup: map[ctrl.Request]ctrl.Request{},

			currentNamespace:       fakeContext.CurrentNamespace,
			currentNamespaceClient: fakeContext.CurrentNamespaceClient,

			mappings: fakeContext.Mappings,

			virtualClient: vClient,
			options:       options,

			objectCache: synccontext.NewBidirectionalObjectCache(syncer.Resource(), syncer),
			config:      fakeContext.Config,
		}

		// create objects
		for _, pObj := range tc.CreatePhysicalObjects {
			err = fakeContext.HostManager.GetClient().Create(ctx, pObj)
			assert.NilError(t, err)
		}
		for _, vObj := range tc.CreateVirtualObjects {
			err = fakeContext.VirtualManager.GetClient().Create(ctx, vObj)
			assert.NilError(t, err)
		}

		// execute
		for _, req := range tc.EnqueueObjs {
			_, err = controller.Reconcile(ctx, ctrl.Request{NamespacedName: req})
		}
		if tc.shouldErr {
			assert.ErrorContains(t, err, tc.errMsg)
		} else {
			assert.NilError(t, err)
		}

		// assert expected result
		// Compare states
		if tc.ExpectedPhysicalState != nil {
			for gvk, objs := range tc.ExpectedPhysicalState {
				err := syncertesting.CompareObjs(ctx, t, tc.Name+" physical state", fakeContext.HostManager.GetClient(), gvk, scheme.Scheme, objs, tc.Compare)
				if err != nil {
					t.Fatalf("%s - Physical State mismatch: %v", tc.Name, err)
				}
			}
		}
		if tc.ExpectedVirtualState != nil {
			for gvk, objs := range tc.ExpectedVirtualState {
				err := syncertesting.CompareObjs(ctx, t, tc.Name+" virtual state", fakeContext.VirtualManager.GetClient(), gvk, scheme.Scheme, objs, tc.Compare)
				if err != nil {
					t.Fatalf("%s - Virtual State mismatch: %v", tc.Name, err)
				}
			}
		}
	}
}

// Record the actual old objects passed by Reconcile. In particular a stale HostOld
// would cause the pod syncer to delete the new virtual pod instead of creating its peer.
type cachePodSyncer struct {
	syncertypes.GenericTranslator
	event     *synccontext.SyncEvent[*corev1.Pod]
	toHost    *synccontext.SyncToHostEvent[*corev1.Pod]
	toVirtual *synccontext.SyncToVirtualEvent[*corev1.Pod]
}

func (s *cachePodSyncer) Syncer() syncertypes.Sync[client.Object] {
	return ToGenericSyncer[*corev1.Pod](s)
}

func (s *cachePodSyncer) Sync(_ *synccontext.SyncContext, event *synccontext.SyncEvent[*corev1.Pod]) (ctrl.Result, error) {
	s.event = event
	return ctrl.Result{}, nil
}

func (s *cachePodSyncer) SyncToHost(ctx *synccontext.SyncContext, event *synccontext.SyncToHostEvent[*corev1.Pod]) (ctrl.Result, error) {
	s.toHost = event
	if event.HostOld != nil {
		return ctrl.Result{}, nil
	}
	key := s.VirtualToHost(ctx, client.ObjectKeyFromObject(event.Virtual), event.Virtual)
	return patcher.CreateHostObject(ctx, event.Virtual, translate.HostMetadata(event.Virtual, key), s.EventRecorder(), true)
}

func (s *cachePodSyncer) SyncToVirtual(_ *synccontext.SyncContext, event *synccontext.SyncToVirtualEvent[*corev1.Pod]) (ctrl.Result, error) {
	s.toVirtual = event
	return ctrl.Result{}, nil
}

func TestReconcileRecreatedPods(t *testing.T) {
	vKey := types.NamespacedName{Namespace: "default", Name: "pod"}
	pKey := translate.NewSingleNamespaceTranslator(testingutil.DefaultTestTargetNamespace).HostName(nil, vKey.Name, vKey.Namespace)
	req := ctrl.Request{NamespacedName: vKey}
	v1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: vKey.Namespace, Name: vKey.Name, UID: "v1", ResourceVersion: "99",
			Labels: map[string]string{"old": "label"}, Annotations: map[string]string{"old": "annotation"},
		},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	p1 := translate.HostMetadata(v1, pKey)
	p1.UID, p1.ResourceVersion = "p1", "99"
	v2 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: vKey.Namespace, Name: vKey.Name, UID: "v2", ResourceVersion: "2",
		Labels: map[string]string{"new": "label"}, Annotations: map[string]string{"new": "annotation"},
	}}
	p2 := translate.HostMetadata(v2, pKey)
	p2.UID, p2.ResourceVersion = "p2", "3"

	newClient := func(pod *corev1.Pod) *testingutil.FakeIndexClient {
		if pod == nil {
			return testingutil.NewFakeClient(scheme.Scheme)
		}
		return testingutil.NewFakeClient(scheme.Scheme, pod.DeepCopy())
	}
	setup := func(t *testing.T, v, p *corev1.Pod) (*SyncController, *cachePodSyncer) {
		t.Helper()
		ctx := syncertesting.NewFakeRegisterContext(testingutil.NewFakeConfig(), newClient(p), newClient(v))
		mapper, err := ctx.Mappings.ByGVK(mappings.Pods())
		assert.NilError(t, err)
		s := &cachePodSyncer{GenericTranslator: translator.NewGenericTranslator(ctx, "pods", &corev1.Pod{}, mapper)}
		r, err := NewSyncController(ctx, s)
		assert.NilError(t, err)
		r.objectCache = synccontext.NewBidirectionalObjectCache(s.Resource(), s)
		r.objectCache.Virtual().Put(v1.DeepCopy())
		r.objectCache.Host().Put(p1.DeepCopy())
		return r, s
	}
	reconcile := func(t *testing.T, r *SyncController) {
		t.Helper()
		result, err := r.Reconcile(t.Context(), req)
		assert.NilError(t, err)
		assert.Equal(t, result, ctrl.Result{})
	}

	t.Run("new UIDs ignore old higher versions and metadata", func(t *testing.T) {
		r, s := setup(t, v2, p2)
		reconcile(t, r)
		assert.Assert(t, s.event != nil)
		want := v2.DeepCopy()
		want.Labels, want.ResourceVersion = nil, "1"
		assert.DeepEqual(t, s.event.VirtualOld, want)
		assert.DeepEqual(t, s.event.HostOld, p2)
		s.event.Host.Annotations["new"] = "modified"
		cached, _ := r.objectCache.Host().Get(pKey)
		assert.Equal(t, cached.GetAnnotations()["new"], "annotation")
	})

	for _, terminating := range []bool{false, true} {
		t.Run(fmt.Sprintf("new virtual pod after host disappears, terminating=%t", terminating), func(t *testing.T) {
			var host *corev1.Pod
			if terminating {
				host = p1.DeepCopy()
				now := metav1.Now()
				host.DeletionTimestamp = &now
				host.Finalizers = []string{"example.com/cleanup"}
			}
			r, s := setup(t, v2, host)
			if terminating {
				result, err := r.Reconcile(t.Context(), req)
				assert.NilError(t, err)
				assert.Equal(t, result, ctrl.Result{RequeueAfter: time.Second})
				cached, _ := r.objectCache.Virtual().Get(vKey)
				assert.Equal(t, cached.GetUID(), v2.UID)
				_, ok := r.objectCache.Host().Get(pKey)
				assert.Assert(t, ok)
				host.Finalizers = nil
				assert.NilError(t, r.physicalClient.Update(t.Context(), host))
			} else {
				// No annotation is available to help identify this orphan.
				old := p1.DeepCopy()
				delete(old.Annotations, translate.UIDAnnotation)
				r.objectCache.Host().Put(old)
			}
			reconcile(t, r)
			assert.Assert(t, s.toHost != nil && s.toHost.HostOld == nil)
			created := &corev1.Pod{}
			assert.NilError(t, r.physicalClient.Get(t.Context(), pKey, created))
			assert.Equal(t, created.Annotations[translate.UIDAnnotation], string(v2.UID))
			assert.NilError(t, r.virtualClient.Get(t.Context(), vKey, &corev1.Pod{}))
		})
	}

	t.Run("new host pod without virtual peer", func(t *testing.T) {
		r, s := setup(t, nil, p2)
		reconcile(t, r)
		assert.Assert(t, s.toVirtual != nil && s.toVirtual.VirtualOld == nil)
		_, ok := r.objectCache.Virtual().Get(vKey)
		assert.Assert(t, !ok)
	})

	t.Run("recreating virtual resource keeps live host baseline", func(t *testing.T) {
		host := p1.DeepCopy()
		host.ResourceVersion = "100"
		host.Annotations["new"] = "changed"
		r, s := setup(t, v2, host)
		r.options.DisableUIDDeletion = true
		reconcile(t, r)
		assert.Assert(t, s.event != nil)
		assert.Equal(t, s.event.VirtualOld.UID, v2.UID)
		assert.DeepEqual(t, s.event.HostOld, p1)
	})

	for _, tc := range []struct {
		name                  string
		cachedUID, currentUID types.UID
		kind                  string
		disabled, keepHost    bool
	}{
		{"same UID preserves normal deletion", "v1", "v1", "", false, true},
		{"empty current UID", "v1", "", "", false, true},
		{"empty cached UID", "", "v1", "", false, true},
		{"different kind", "v2", "v2", "another kind", false, true},
		{"disabled UID deletion", "v2", "v2", "", true, true},
		{"old host without kind", "v2", "v2", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := v2.DeepCopy()
			current.UID = tc.currentUID
			r, _ := setup(t, current, nil)
			r.options.DisableUIDDeletion = tc.disabled
			oldV, oldP := v1.DeepCopy(), p1.DeepCopy()
			oldV.UID = tc.cachedUID
			oldP.Annotations[translate.KindAnnotation] = tc.kind
			r.objectCache.Virtual().Put(oldV)
			r.objectCache.Host().Put(oldP)
			v, _, p, _, err := r.getObjects(r.newSyncContext(t.Context(), req.Name), req, ctrl.Request{})
			assert.NilError(t, err)
			assert.Assert(t, v == oldV)
			assert.Equal(t, p == oldP, tc.keepHost)
		})
	}

	t.Run("both gone", func(t *testing.T) {
		r, _ := setup(t, nil, nil)
		reconcile(t, r)
		_, vOK := r.objectCache.Virtual().Get(vKey)
		_, pOK := r.objectCache.Host().Get(pKey)
		assert.Assert(t, !vOK && !pOK)
	})

	t.Run("late cache write cannot replace a new UID at the same version", func(t *testing.T) {
		r, _ := setup(t, nil, nil)
		v, p := v2.DeepCopy(), p2.DeepCopy()
		v.ResourceVersion, p.ResourceVersion = "99", "99"
		r.objectCache.Virtual().Put(v)
		r.objectCache.Host().Put(p)
		currentV, currentP := v1.DeepCopy(), p1.DeepCopy()
		currentV.ResourceVersion, currentP.ResourceVersion = "100", "100"
		r.updateObjectCache(v1, currentV, p1, currentP)
		gotV, _ := r.objectCache.Virtual().Get(vKey)
		gotP, _ := r.objectCache.Host().Get(pKey)
		assert.Assert(t, gotV == v && gotP == p)
	})
}

func TestUpdateObjectCache(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		cachedRV, objRV             string
		rebased, newUID, wantUpdate bool
	}{
		{name: "same version after rebase", cachedRV: "10", objRV: "10", rebased: true, wantUpdate: true},
		{name: "same version without rebase", cachedRV: "10", objRV: "10"},
		{name: "newer object", cachedRV: "10", objRV: "11", wantUpdate: true},
		{name: "newer object after rebase", cachedRV: "10", objRV: "11", rebased: true, wantUpdate: true},
		{name: "older object after rebase", cachedRV: "10", objRV: "9", rebased: true},
		{name: "cache advanced during retry", cachedRV: "11", objRV: "10", rebased: true},
		{name: "cache advanced past newer object", cachedRV: "12", objRV: "11"},
		{name: "UID changed during retry", cachedRV: "10", objRV: "10", rebased: true, newUID: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := synccontext.NewBidirectionalObjectCache(&corev1.Pod{}, nil)
			r := &SyncController{objectCache: cache}
			setup := func(side *synccontext.ObjectCache, name string) (old, obj, cached *corev1.Pod) {
				old = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name), ResourceVersion: "10"}}
				obj, cached = old.DeepCopy(), old.DeepCopy()
				obj.ResourceVersion, cached.ResourceVersion = tc.objRV, tc.cachedRV
				if tc.newUID {
					cached.UID = "replacement"
				}
				if tc.rebased {
					side.PutRebased(cached)
				} else {
					side.Put(cached)
				}
				return old, obj, cached
			}
			check := func(side *synccontext.ObjectCache, obj, cached *corev1.Pod) {
				t.Helper()
				got, rebased, ok := side.GetWithRebased(client.ObjectKeyFromObject(obj))
				assert.Assert(t, ok)
				if tc.wantUpdate {
					assert.Assert(t, got == obj && !rebased)
				} else {
					assert.Assert(t, got == cached)
					assert.Equal(t, rebased, tc.rebased)
				}
			}

			oldV, v, cachedV := setup(cache.Virtual(), "virtual")
			oldP, p, cachedP := setup(cache.Host(), "host")
			r.updateObjectCache(oldV, v, oldP, p)
			check(cache.Virtual(), v, cachedV)
			check(cache.Host(), p, cachedP)
		})
	}
}
