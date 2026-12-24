package pods

import (
	"context"
	"errors"
	"testing"

	"gotest.tools/assert"
	"gotest.tools/assert/cmp"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	translatepods "github.com/loft-sh/vcluster/pkg/controllers/resources/pods/translate"
	"github.com/loft-sh/vcluster/pkg/syncer"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	syncertesting "github.com/loft-sh/vcluster/pkg/syncer/testing"
	testingutil "github.com/loft-sh/vcluster/pkg/util/testing"
	"github.com/loft-sh/vcluster/pkg/util/translate"
)

const (
	doneCondition corev1.PodConditionType = "example.com/Done"
	gateCondition corev1.PodConditionType = "example.com/Gate"
)

// conflictFixture is a virtual and host pod that were last synced successfully, with the
// object cache holding that state.
type conflictFixture struct {
	t       *testing.T
	regCtx  *synccontext.RegisterContext
	syncCtx *synccontext.SyncContext
	syncer  *podSyncer
	vClient client.Client
	pClient client.Client
	vKey    types.NamespacedName
	pKey    types.NamespacedName
}

func newConflictFixture(t *testing.T) *conflictFixture {
	vPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default", UID: "virtual", Labels: map[string]string{}},
		Spec: corev1.PodSpec{
			Containers:     []corev1.Container{{Name: "c1", Image: "nginx"}},
			ReadinessGates: []corev1.PodReadinessGate{{ConditionType: doneCondition}, {ConditionType: gateCondition}},
		},
		Status: corev1.PodStatus{
			Phase:    corev1.PodPending,
			QOSClass: corev1.PodQOSBestEffort,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionFalse},
				{Type: doneCondition, Status: corev1.ConditionFalse, Reason: "InProgress"},
			},
		},
	}
	pKey := translate.NewSingleNamespaceTranslator(testingutil.DefaultTestTargetNamespace).HostName(nil, vPod.Name, vPod.Namespace)
	pPod := translate.HostMetadata(vPod, pKey)
	pPod.UID = "host"

	test := syncertesting.SyncTest{
		InitialVirtualState:  []runtime.Object{&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}, vPod.DeepCopy()},
		InitialPhysicalState: []runtime.Object{pVclusterService.DeepCopy(), pDNSService.DeepCopy(), pPod.DeepCopy()},
	}
	pClient, vClient, vConfig := test.Setup()
	registerContext := syncertesting.NewFakeRegisterContext(vConfig, pClient, vClient)
	syncCtx, s := syncertesting.FakeStartSyncer(t, registerContext, New)

	f := &conflictFixture{
		t:       t,
		regCtx:  registerContext,
		syncCtx: syncCtx,
		syncer:  s.(*podSyncer),
		vClient: vClient,
		pClient: pClient,
		vKey:    types.NamespacedName{Name: vPod.Name, Namespace: vPod.Namespace},
		pKey:    pKey,
	}
	syncCtx.ObjectCache.Virtual().Put(f.virtual())
	syncCtx.ObjectCache.Host().Put(f.host())
	return f
}

func (f *conflictFixture) virtual() *corev1.Pod {
	pod := &corev1.Pod{}
	assert.NilError(f.t, f.vClient.Get(f.syncCtx, f.vKey, pod))
	return pod
}

func (f *conflictFixture) host() *corev1.Pod {
	pod := &corev1.Pod{}
	assert.NilError(f.t, f.pClient.Get(f.syncCtx, f.pKey, pod))
	return pod
}

// sync runs Sync like the controller does, with the old objects taken from the object cache.
func (f *conflictFixture) sync(host, virtual *corev1.Pod) error {
	vOld, _ := f.syncCtx.ObjectCache.Virtual().Get(f.vKey)
	pOld, _ := f.syncCtx.ObjectCache.Host().Get(f.pKey)
	_, err := f.syncer.Sync(f.syncCtx, synccontext.NewSyncEventWithOld(
		pOld.DeepCopyObject().(*corev1.Pod), host, vOld.DeepCopyObject().(*corev1.Pod), virtual,
	))
	return err
}

func (f *conflictFixture) updateStatus(c client.Client, pod *corev1.Pod) {
	assert.NilError(f.t, c.Status().Update(f.syncCtx, pod))
}

func (f *conflictFixture) update(c client.Client, pod *corev1.Pod) {
	assert.NilError(f.t, c.Update(f.syncCtx, pod))
}

func setCondition(pod *corev1.Pod, condition corev1.PodCondition) {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == condition.Type {
			pod.Status.Conditions[i] = condition
			return
		}
	}
	pod.Status.Conditions = append(pod.Status.Conditions, condition)
}

func conditionStatus(pod *corev1.Pod, conditionType corev1.PodConditionType) corev1.ConditionStatus {
	for _, c := range pod.Status.Conditions {
		if c.Type == conditionType {
			return c.Status
		}
	}
	return ""
}

func assertHostConflict(t *testing.T, err error, operation string) {
	t.Helper()
	assert.ErrorContains(t, err, "patch host object: "+operation+":")
	var aggregate utilerrors.Aggregate
	assert.Assert(t, errors.As(err, &aggregate))
	assert.Equal(t, len(aggregate.Errors()), 1)
	assert.Assert(t, kerrors.IsConflict(aggregate.Errors()[0]), "expected a 409, got %v", err)
}

func TestSyncBindDoesNotWriteHost(t *testing.T) {
	f := newConflictFixture(t)
	assert.NilError(t, f.sync(f.host(), f.virtual()))
	// Bind requeues without advancing the empty virtual baseline.
	v := f.virtual()
	v.Status.Conditions = nil
	f.syncCtx.ObjectCache.Virtual().Put(v.DeepCopy())
	setCondition(v, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, Reason: "Bound"})
	f.updateStatus(f.vClient, v)
	p := f.host()
	setCondition(p, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, Reason: "Scheduled"})
	setCondition(p, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
	f.updateStatus(f.pClient, p)

	f.syncCtx.HostClient = rejectingClient{Client: f.syncCtx.HostClient}
	assert.NilError(t, f.sync(f.host(), f.virtual()))
	assert.DeepEqual(t, f.virtual().Status.Conditions, p.Status.Conditions)
	assert.NilError(t, f.sync(f.host(), f.virtual()))
	assert.Equal(t, f.host().ResourceVersion, p.ResourceVersion)
}

func TestSyncConcurrentConditionsAfterHostConflict(t *testing.T) {
	ready := corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue}
	initialized := corev1.PodCondition{Type: corev1.PodInitialized, Status: corev1.ConditionTrue}
	containers := corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionTrue}
	pending := corev1.PodCondition{Type: doneCondition, Status: corev1.ConditionFalse, Reason: "InProgress"}
	done := corev1.PodCondition{Type: doneCondition, Status: corev1.ConditionTrue, Reason: "Done"}
	gate := corev1.PodCondition{Type: gateCondition, Status: corev1.ConditionTrue}
	hostConditions := []corev1.PodCondition{ready, pending, initialized, containers}
	for _, tc := range []struct {
		name          string
		virtual, want []corev1.PodCondition
	}{
		{"add", []corev1.PodCondition{pending, gate}, []corev1.PodCondition{ready, pending, initialized, containers, gate}},
		{"update", []corev1.PodCondition{done}, []corev1.PodCondition{ready, done, initialized, containers}},
		{"delete", nil, []corev1.PodCondition{ready, initialized, containers}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newConflictFixture(t)
			// Populate host annotations first so only the status write can conflict.
			assert.NilError(t, f.sync(f.host(), f.virtual()))
			v := f.virtual()
			v.Status.Conditions = append(v.Status.Conditions[:1], tc.virtual...)
			f.updateStatus(f.vClient, v)
			seen := f.host()
			seen.Status.Conditions = hostConditions
			f.updateStatus(f.pClient, seen)
			latest := seen.DeepCopy()
			latest.Status.Phase = corev1.PodRunning
			f.updateStatus(f.pClient, latest)

			assertHostConflict(t, f.sync(seen.DeepCopy(), f.virtual()), "update object status")
			written := f.virtual()
			assert.DeepEqual(t, written.Status.Conditions, tc.want)
			assert.DeepEqual(t, f.host().Status.Conditions, hostConditions)
			cached, ok := f.syncCtx.ObjectCache.Virtual().Get(f.vKey)
			assert.Assert(t, ok)
			assert.Equal(t, cached.GetResourceVersion(), written.ResourceVersion)
			assert.DeepEqual(t, cached.(*corev1.Pod).Status.Conditions, hostConditions)

			assert.NilError(t, f.sync(f.host(), f.virtual()))
			assert.DeepEqual(t, f.host().Status.Conditions, tc.want)
			assert.DeepEqual(t, f.virtual().Status.Conditions, tc.want)
			assert.Equal(t, f.virtual().Status.Phase, corev1.PodRunning)
		})
	}
}

// Change only host metadata after the controller read the pod. The status write
// conflicts, but retrying does not require another write to the virtual pod.
type hostAnnotationConflict struct {
	translatepods.Translator
	virtualCache *synccontext.ObjectCache
}

func (c *hostAnnotationConflict) Diff(ctx *synccontext.SyncContext, event *synccontext.SyncEvent[*corev1.Pod]) error {
	c.virtualCache = ctx.ObjectCache.Virtual()
	latest := event.Host.DeepCopy()
	latest.Annotations[translatepods.ClusterAutoScalerAnnotation] = "true"
	if err := ctx.HostClient.Update(ctx, latest); err != nil {
		return err
	}
	return c.Translator.Diff(ctx, event)
}

func TestReconcilePodConditionsAfterHostConflict(t *testing.T) {
	ready := corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue}
	pending := corev1.PodCondition{Type: doneCondition, Status: corev1.ConditionFalse, Reason: "InProgress"}
	done := corev1.PodCondition{Type: doneCondition, Status: corev1.ConditionTrue, Reason: "Done"}
	gate := corev1.PodCondition{Type: gateCondition, Status: corev1.ConditionTrue}
	changedGate := corev1.PodCondition{Type: gateCondition, Status: corev1.ConditionFalse}
	for _, tc := range []struct {
		name              string
		virtual, nextHost []corev1.PodCondition
	}{
		{"update", []corev1.PodCondition{done}, []corev1.PodCondition{ready}},
		{"add", []corev1.PodCondition{pending, gate}, []corev1.PodCondition{ready, pending, changedGate}},
		{"delete", nil, []corev1.PodCondition{ready, done}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newConflictFixture(t)
			controller, err := syncer.NewSyncController(f.regCtx, f.syncer)
			assert.NilError(t, err)
			req := ctrl.Request{NamespacedName: f.vKey}
			reconcile := func() {
				t.Helper()
				result, err := controller.Reconcile(t.Context(), req)
				assert.NilError(t, err)
				assert.Equal(t, result, ctrl.Result{})
			}
			reconcile() // Establish the controller's cache and host metadata.

			v, p := f.virtual(), f.host()
			v.Status.Conditions = append(v.Status.Conditions[:1], tc.virtual...)
			f.updateStatus(f.vClient, v)
			setCondition(p, ready)
			f.updateStatus(f.pClient, p)
			want := append([]corev1.PodCondition{ready}, tc.virtual...)

			conflict := &hostAnnotationConflict{Translator: f.syncer.podTranslator}
			f.syncer.podTranslator = conflict
			_, err = controller.Reconcile(t.Context(), req)
			f.syncer.podTranslator = conflict.Translator
			assertHostConflict(t, err, "update object status")
			written := f.virtual()
			assert.Assert(t, written.ResourceVersion != v.ResourceVersion)
			assert.DeepEqual(t, written.Status.Conditions, want)
			assert.DeepEqual(t, f.host().Status.Conditions, p.Status.Conditions)
			cached, rebased, ok := conflict.virtualCache.GetWithRebased(f.vKey)
			assert.Assert(t, ok && rebased)
			assert.Equal(t, cached.GetResourceVersion(), written.ResourceVersion)
			assert.DeepEqual(t, cached.(*corev1.Pod).Status.Conditions, p.Status.Conditions)

			// Only the host needs a write. The virtual baseline must still advance.
			reconcile()
			assert.Equal(t, f.virtual().ResourceVersion, written.ResourceVersion)
			assert.DeepEqual(t, f.host().Status.Conditions, want)
			cached, rebased, ok = conflict.virtualCache.GetWithRebased(f.vKey)
			assert.Assert(t, ok)
			assert.Check(t, !rebased)
			assert.Equal(t, cached.GetResourceVersion(), written.ResourceVersion)
			assert.Check(t, cmp.DeepEqual(cached.(*corev1.Pod).Status.Conditions, want))

			// The next host edit must reach the virtual pod without being undone.
			p = f.host()
			p.Status.Conditions = tc.nextHost
			f.updateStatus(f.pClient, p)
			reconcile()
			assert.Check(t, cmp.DeepEqual(f.virtual().Status.Conditions, tc.nextHost))
			host := f.host()
			assert.Check(t, cmp.DeepEqual(host.Status.Conditions, tc.nextHost))
			assert.Equal(t, host.ResourceVersion, p.ResourceVersion)
		})
	}
}

func TestSyncDoesNotRestoreTransientHostGateAfterConflict(t *testing.T) {
	f := newConflictFixture(t)
	assert.NilError(t, f.sync(f.host(), f.virtual()))
	v := f.virtual()
	metav1.SetMetaDataLabel(&v.ObjectMeta, "app", "web")
	f.update(f.vClient, v)

	// The host removes the gate before the virtual label can be written.
	original := f.host()
	seen := original.DeepCopy()
	gate := corev1.PodCondition{Type: gateCondition, Status: corev1.ConditionTrue}
	setCondition(seen, gate)
	f.updateStatus(f.pClient, seen)
	latest := seen.DeepCopy()
	latest.Status.Conditions = original.Status.Conditions
	f.updateStatus(f.pClient, latest)

	assertHostConflict(t, f.sync(seen.DeepCopy(), f.virtual()), "update object")
	cached, ok := f.syncCtx.ObjectCache.Virtual().Get(f.vKey)
	assert.Assert(t, ok)
	assert.DeepEqual(t, cached.(*corev1.Pod).Status.Conditions, seen.Status.Conditions)
	assert.DeepEqual(t, f.virtual().Status.Conditions, seen.Status.Conditions)
	assert.NilError(t, f.sync(f.host(), f.virtual()))
	assert.DeepEqual(t, f.host().Status.Conditions, original.Status.Conditions)
	assert.DeepEqual(t, f.virtual().Status.Conditions, original.Status.Conditions)
	assert.Equal(t, f.host().Labels["app"], "web")
}

// A custom condition set on the virtual pod must reach the host pod even when the host
// write conflicts, and must not be overwritten by the older host value (issue #4199).
func TestSyncKeepsVirtualConditionAfterHostConflict(t *testing.T) {
	f := newConflictFixture(t)

	// an in-cluster controller marks the custom condition done
	vNew := f.virtual()
	setCondition(vNew, corev1.PodCondition{Type: doneCondition, Status: corev1.ConditionTrue, Reason: "Done"})
	f.updateStatus(f.vClient, vNew)

	// the kubelet updates the host pod twice, the syncer only sees the first update
	pSeen := f.host()
	pSeen.Status.PodIP = "10.0.0.1"
	f.updateStatus(f.pClient, pSeen)
	pLatest := pSeen.DeepCopy()
	pLatest.Status.Phase = corev1.PodRunning
	f.updateStatus(f.pClient, pLatest)

	assert.ErrorContains(t, f.sync(pSeen.DeepCopy(), f.virtual()), "patch host object")
	assert.NilError(t, f.sync(f.host(), f.virtual()))

	assert.Equal(t, conditionStatus(f.virtual(), doneCondition), corev1.ConditionTrue, "virtual condition was reverted")
	assert.Equal(t, conditionStatus(f.host(), doneCondition), corev1.ConditionTrue, "host condition never received the update")
}

// The mirror case: a host label must reach the virtual pod even when the virtual write
// conflicts.
func TestSyncKeepsHostLabelAfterVirtualConflict(t *testing.T) {
	f := newConflictFixture(t)

	// a host-side actor labels the host pod
	pNew := f.host()
	metav1.SetMetaDataLabel(&pNew.ObjectMeta, "team", "a")
	f.update(f.pClient, pNew)

	// an in-cluster controller marks the condition done, then a user annotates the virtual
	// pod, which the syncer doesn't see yet
	vSeen := f.virtual()
	setCondition(vSeen, corev1.PodCondition{Type: doneCondition, Status: corev1.ConditionTrue, Reason: "Done"})
	f.updateStatus(f.vClient, vSeen)
	vLatest := vSeen.DeepCopy()
	vLatest.Annotations = map[string]string{"user": "x"}
	f.update(f.vClient, vLatest)

	assert.ErrorContains(t, f.sync(f.host(), vSeen.DeepCopy()), "patch virtual object")
	assert.NilError(t, f.sync(f.host(), f.virtual()))

	assert.Equal(t, f.virtual().Labels["team"], "a", "host label never reached the virtual pod")
	assert.Equal(t, conditionStatus(f.host(), doneCondition), corev1.ConditionTrue)
}

// When the host keeps rejecting updates (for example a host admission webhook), the host
// status must still reach the virtual pod.
func TestSyncUpdatesVirtualStatusWhenHostRejectsUpdates(t *testing.T) {
	f := newConflictFixture(t)

	pNew := f.host()
	pNew.Status.PodIP = "10.0.0.1"
	pNew.Status.Phase = corev1.PodRunning
	f.updateStatus(f.pClient, pNew)

	// a user labels the virtual pod, which needs a host update
	vNew := f.virtual()
	metav1.SetMetaDataLabel(&vNew.ObjectMeta, "app", "web")
	f.update(f.vClient, vNew)

	f.syncCtx.HostClient = rejectingClient{Client: f.syncCtx.HostClient}
	assert.ErrorContains(t, f.sync(f.host(), f.virtual()), "patch host object")

	assert.Equal(t, f.virtual().Status.PodIP, "10.0.0.1", "host status did not reach the virtual pod")
	assert.Equal(t, f.virtual().Status.Phase, corev1.PodRunning)
}

// A host condition the syncer copied to the virtual pod in a reconcile whose host write
// failed must not be treated as a virtual change and written back over a newer host value.
// The virtual label from the same reconcile must still reach the host.
func TestSyncDoesNotPushCopiedHostConditionBack(t *testing.T) {
	f := newConflictFixture(t)

	// the kubelet marks the host pod ready
	pSeen := f.host()
	setCondition(pSeen, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
	pSeen.Status.PodIP = "10.0.0.1"
	f.updateStatus(f.pClient, pSeen)

	// a user labels the virtual pod
	vNew := f.virtual()
	metav1.SetMetaDataLabel(&vNew.ObjectMeta, "app", "web")
	f.update(f.vClient, vNew)

	// the readiness probe fails right after, before the syncer writes the host pod
	pLatest := pSeen.DeepCopy()
	setCondition(pLatest, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse})
	f.updateStatus(f.pClient, pLatest)

	assert.ErrorContains(t, f.sync(pSeen.DeepCopy(), f.virtual()), "patch host object")
	assert.NilError(t, f.sync(f.host(), f.virtual()))

	assert.Equal(t, conditionStatus(f.host(), corev1.PodReady), corev1.ConditionFalse, "stale host condition was written back to the host")
	assert.Equal(t, conditionStatus(f.virtual(), corev1.PodReady), corev1.ConditionFalse)
	assert.Equal(t, f.host().Labels["app"], "web", "virtual label never reached the host pod")
}

// rejectingClient rejects all updates, like a host admission webhook that denies them.
type rejectingClient struct {
	client.Client
}

func (c rejectingClient) Update(_ context.Context, obj client.Object, _ ...client.UpdateOption) error {
	return kerrors.NewForbidden(schema.GroupResource{Resource: "pods"}, obj.GetName(), errors.New("denied by admission webhook"))
}

func (c rejectingClient) Status() client.SubResourceWriter {
	return rejectingStatusWriter{SubResourceWriter: c.Client.Status()}
}

type rejectingStatusWriter struct {
	client.SubResourceWriter
}

func (w rejectingStatusWriter) Update(_ context.Context, obj client.Object, _ ...client.SubResourceUpdateOption) error {
	return kerrors.NewForbidden(schema.GroupResource{Resource: "pods"}, obj.GetName(), errors.New("denied by admission webhook"))
}
