package translate

import (
	"slices"
	"testing"
	"time"

	"github.com/loft-sh/vcluster/pkg/scheme"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	generictesting "github.com/loft-sh/vcluster/pkg/syncer/testing"
	"github.com/loft-sh/vcluster/pkg/util/loghelper"
	testingutil "github.com/loft-sh/vcluster/pkg/util/testing"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	"gotest.tools/v3/assert"
	"gotest.tools/v3/assert/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDiffPodConditions(t *testing.T) {
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "testns", Labels: map[string]string{corev1.LabelMetadataName: "testns"},
	}}
	vClient := testingutil.NewFakeClient(scheme.Scheme, namespace)
	pClient := testingutil.NewFakeClient(scheme.Scheme)
	ctx := generictesting.NewFakeRegisterContext(testingutil.NewFakeConfig(), pClient, vClient).ToSyncContext("test")
	tr := &translator{vClient: vClient}

	type conditions = []corev1.PodCondition
	scheduled := corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Unix(10, 0))}
	bound := scheduled
	bound.LastTransitionTime = metav1.NewTime(time.Unix(20, 0))
	ready := corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue}
	restarting := corev1.PodCondition{Type: corev1.AllContainersRestarting, Status: corev1.ConditionTrue}
	builtins := conditions{
		{Type: corev1.PodReadyToStartContainers, Status: corev1.ConditionTrue},
		{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
		ready,
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		scheduled,
		{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue},
		{Type: corev1.PodResizePending, Status: corev1.ConditionTrue},
		{Type: corev1.PodResizeInProgress, Status: corev1.ConditionTrue},
		restarting,
	}
	virtualBuiltins := slices.Clone(builtins)
	for i := range virtualBuiltins {
		virtualBuiltins[i].Status = corev1.ConditionFalse
	}
	gate := corev1.PodCondition{Type: "example.com/Gate", Status: corev1.ConditionFalse}
	done := corev1.PodCondition{Type: gate.Type, Status: corev1.ConditionTrue}
	other := corev1.PodCondition{Type: "example.com/Other", Status: corev1.ConditionTrue}
	timedGate := gate
	timedGate.LastTransitionTime = metav1.NewTime(time.Unix(10, 0).UTC())
	sameGate := timedGate
	sameGate.LastTransitionTime = metav1.NewTime(time.Unix(10, 0).In(time.FixedZone("CST", 8*3600)))

	for _, tc := range []struct {
		name                     string
		old, virtual, host, want conditions
	}{
		{"all built-ins come from host in host order", nil, virtualBuiltins, builtins, builtins},
		{"bind after requeue", conditions{}, conditions{bound}, builtins, builtins},
		{"steady state", builtins, builtins, builtins, builtins},
		{"host removes transient conditions", builtins, builtins, conditions{ready}, conditions{ready}},
		{"virtual adds gates in order", nil, conditions{other, gate}, conditions{ready}, conditions{ready, other, gate}},
		{"virtual updates in place", conditions{gate}, conditions{done}, conditions{scheduled, gate, ready}, conditions{scheduled, done, ready}},
		{"virtual deletes", conditions{gate}, nil, conditions{ready, gate}, conditions{ready}},
		{"host adds", nil, nil, conditions{gate}, conditions{gate}},
		{"host updates", conditions{gate}, conditions{gate}, conditions{done}, conditions{done}},
		{"host deletes", conditions{gate}, conditions{gate}, nil, nil},
		{"equivalent timestamps preserve host deletion", conditions{timedGate}, conditions{sameGate}, nil, nil},
		{"concurrent updates", conditions{gate, other}, conditions{done}, conditions{ready, gate, restarting, other}, conditions{ready, done, restarting}},
		{"virtual wins conflict", conditions{gate}, conditions{done}, conditions{{Type: gate.Type, Status: corev1.ConditionUnknown}}, conditions{done}},
		{"first custom occurrence wins", nil, conditions{done, gate, other, other}, conditions{gate, gate, ready, ready}, conditions{done, ready, ready, other}},
		{"empty", nil, conditions{}, conditions{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vOld := &corev1.Pod{Status: corev1.PodStatus{Conditions: tc.old}}
			v := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: "testns"},
				Status:     corev1.PodStatus{Conditions: slices.Clone(tc.virtual), QOSClass: corev1.PodQOSGuaranteed},
			}
			p := &corev1.Pod{Status: corev1.PodStatus{Conditions: slices.Clone(tc.host)}}
			assert.NilError(t, tr.Diff(ctx, synccontext.NewSyncEventWithOld(vOld.DeepCopy(), p, vOld, v)))
			assert.DeepEqual(t, p.Status.Conditions, tc.want)
			assert.DeepEqual(t, v.Status.Conditions, tc.want)
			assert.Equal(t, v.Status.QOSClass, corev1.PodQOSGuaranteed)
		})
	}

	t.Run("no old objects", func(t *testing.T) {
		v := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "testns"}, Status: corev1.PodStatus{Conditions: conditions{bound, gate}}}
		p := &corev1.Pod{Status: corev1.PodStatus{Conditions: conditions{ready, scheduled}}}
		event := synccontext.NewSyncEvent(p, v)
		assert.NilError(t, tr.Diff(ctx, event))
		assert.DeepEqual(t, p.Status.Conditions, conditions{ready, scheduled, gate})
		assert.DeepEqual(t, v.Status.Conditions, p.Status.Conditions)
		assert.Assert(t, event.VirtualOld == nil && event.HostOld == nil)
		assert.Equal(t, p.Labels[translate.HostLabelNamespace(corev1.LabelMetadataName)], "testns")
	})
}

// TestDiffTolerationSync verifies toleration reconciliation in calcSpecDiff, which runs
// unconditionally on every reconcile. The algorithm: (1) start with virtual pod's tolerations,
// (2) carry forward any host tolerations not already present (full-equality check), (3) append
// each enforced toleration if not already present — ensuring enforced tolerations are always
// in the final set without introducing duplicates.
func TestDiffTolerationSync(t *testing.T) {
	pClient := testingutil.NewFakeClient(scheme.Scheme)
	vClient := testingutil.NewFakeClient(scheme.Scheme)

	imageTranslator, err := NewImageTranslator(map[string]string{})
	assert.NilError(t, err)

	enforcedToleration := corev1.Toleration{Key: "vcluster-enforced", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute}

	tr := &translator{
		vClient:             vClient,
		imageTranslator:     imageTranslator,
		log:                 loghelper.New("diff-test"),
		enforcedTolerations: []corev1.Toleration{enforcedToleration},
	}

	registerCtx := generictesting.NewFakeRegisterContext(testingutil.NewFakeConfig(), pClient, vClient)
	syncCtx := registerCtx.ToSyncContext("test")

	// Create the namespace in the virtual cluster (required by Diff's namespace label sync)
	vNamespace := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "testns"},
	}
	assert.NilError(t, vClient.Create(syncCtx.Context, vNamespace))

	initialToleration := corev1.Toleration{Key: "initial", Operator: corev1.TolerationOpEqual, Value: "v1", Effect: corev1.TaintEffectNoSchedule}
	newToleration := corev1.Toleration{Key: "new-key", Operator: corev1.TolerationOpExists}
	admissionToleration := corev1.Toleration{Key: "admission-injected", Operator: corev1.TolerationOpExists}
	lateToleration := corev1.Toleration{Key: "late-webhook", Operator: corev1.TolerationOpExists}

	tests := []struct {
		name                string
		virtualOldTols      []corev1.Toleration
		virtualNewTols      []corev1.Toleration
		hostTols            []corev1.Toleration // live host tolerations (event.Host); also seeds pOld
		hostLiveTols        []corev1.Toleration // overrides pNew only for race-condition scenarios
		expectedHostNewTols []corev1.Toleration
	}{
		{
			name:                "add toleration: new virtual toleration propagated and enforced toleration applied",
			virtualOldTols:      []corev1.Toleration{initialToleration},
			virtualNewTols:      []corev1.Toleration{initialToleration, newToleration},
			hostTols:            []corev1.Toleration{initialToleration, enforcedToleration},
			expectedHostNewTols: []corev1.Toleration{initialToleration, newToleration, enforcedToleration},
		},
		{
			name:           "remove toleration: virtual toleration removed but preserved on host (additive-only constraint)",
			virtualOldTols: []corev1.Toleration{initialToleration, newToleration},
			virtualNewTols: []corev1.Toleration{initialToleration},
			hostTols:       []corev1.Toleration{initialToleration, newToleration, enforcedToleration},
			// newToleration stays: Kubernetes additive-only constraint prevents removal from a scheduled pod
			expectedHostNewTols: []corev1.Toleration{initialToleration, newToleration, enforcedToleration},
		},
		{
			name:                "enforced toleration re-applied even if missing from physical pod",
			virtualOldTols:      []corev1.Toleration{initialToleration},
			virtualNewTols:      []corev1.Toleration{initialToleration, newToleration},
			hostTols:            []corev1.Toleration{initialToleration}, // enforced toleration somehow missing
			expectedHostNewTols: []corev1.Toleration{initialToleration, newToleration, enforcedToleration},
		},
		{
			name:           "admission webhook toleration preserved when virtual tolerations change",
			virtualOldTols: []corev1.Toleration{initialToleration},
			virtualNewTols: []corev1.Toleration{initialToleration, newToleration},
			hostTols:       []corev1.Toleration{initialToleration, enforcedToleration, admissionToleration},
			// admissionToleration must be kept: it was added by a host admission webhook, not by the
			// virtual pod or vcluster config; removing it would be rejected by the Kubernetes API server
			expectedHostNewTols: []corev1.Toleration{initialToleration, newToleration, enforcedToleration, admissionToleration},
		},
		{
			name:                "drift recovery: enforced toleration missing from host is re-added even when virtual tolerations unchanged",
			virtualOldTols:      []corev1.Toleration{initialToleration},
			virtualNewTols:      []corev1.Toleration{initialToleration}, // VirtualOld == Virtual (synthesized after restart)
			hostTols:            []corev1.Toleration{initialToleration}, // enforced toleration missing due to drift
			expectedHostNewTols: []corev1.Toleration{initialToleration, enforcedToleration},
		},
		{
			name:                "drift recovery: virtual toleration missing from host is re-added even when virtual tolerations unchanged",
			virtualOldTols:      []corev1.Toleration{initialToleration, newToleration},
			virtualNewTols:      []corev1.Toleration{initialToleration, newToleration},      // VirtualOld == Virtual (synthesized after restart)
			hostTols:            []corev1.Toleration{initialToleration, enforcedToleration}, // newToleration missing from host
			expectedHostNewTols: []corev1.Toleration{initialToleration, newToleration, enforcedToleration},
		},
		{
			name:           "race: toleration added to host after HostOld snapshot is preserved",
			virtualOldTols: []corev1.Toleration{initialToleration},
			virtualNewTols: []corev1.Toleration{initialToleration, newToleration},
			hostTols:       []corev1.Toleration{initialToleration, enforcedToleration},
			// lateToleration was added by a webhook after the HostOld snapshot was taken
			hostLiveTols: []corev1.Toleration{initialToleration, enforcedToleration, lateToleration},
			// lateToleration must survive: it's in event.Host but not event.HostOld
			expectedHostNewTols: []corev1.Toleration{initialToleration, newToleration, enforcedToleration, lateToleration},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vOld := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "testpod", Namespace: "testns"},
				Spec:       corev1.PodSpec{Tolerations: tc.virtualOldTols},
			}
			vNew := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "testpod", Namespace: "testns"},
				Spec:       corev1.PodSpec{Tolerations: tc.virtualNewTols},
			}
			liveTols := tc.hostLiveTols
			if liveTols == nil {
				liveTols = tc.hostTols
			}
			pOld := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "testpod-x-testns", Namespace: "test"},
				Spec:       corev1.PodSpec{Tolerations: tc.hostTols},
			}
			pNew := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "testpod-x-testns", Namespace: "test"},
				Spec:       corev1.PodSpec{Tolerations: liveTols},
			}

			event := synccontext.NewSyncEventWithOld(pOld, pNew, vOld, vNew)
			assert.NilError(t, tr.Diff(syncCtx, event))

			assert.Assert(t, cmp.DeepEqual(pNew.Spec.Tolerations, tc.expectedHostNewTols),
				"test case %q: unexpected host tolerations after Diff", tc.name)
		})
	}
}
