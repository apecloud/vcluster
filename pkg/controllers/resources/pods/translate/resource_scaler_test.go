package translate

import (
	"testing"

	"github.com/loft-sh/vcluster/config"
	"github.com/loft-sh/vcluster/pkg/scheme"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	generictesting "github.com/loft-sh/vcluster/pkg/syncer/testing"
	"github.com/loft-sh/vcluster/pkg/util/loghelper"
	testingutil "github.com/loft-sh/vcluster/pkg/util/testing"
	"gotest.tools/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
)

func mustResourceScaler(t *testing.T, cfg config.SyncPodResourceScaler) *ResourceScaler {
	t.Helper()
	scaler, err := NewResourceScaler(cfg, loghelper.New("resource-scaler-test"))
	assert.NilError(t, err)
	return scaler
}

func assertQtyEqual(t *testing.T, got corev1.ResourceList, name corev1.ResourceName, want string) {
	t.Helper()
	q, ok := got[name]
	assert.Assert(t, ok, "expected resource %s to exist, got %v", name, got)
	wantQ := resource.MustParse(want)
	assert.Assert(t, q.Cmp(wantQ) == 0, "resource %s: got %s (%d), want %s (%d)", name, q.String(), q.MilliValue(), wantQ.String(), wantQ.MilliValue())
}

func TestResourceScaler_ScalePod_CoreScenarios(t *testing.T) {
	scaler := mustResourceScaler(t, config.SyncPodResourceScaler{
		Enabled:            true,
		CPURequestRatio:    0.2,
		MemoryRequestRatio: 0.4,
		MinCPU:             "50m",
		MinMemory:          "128Mi",
		ExcludeNamespaces:  []string{"kube-system"},
	})

	t.Run("scales containers and initContainers while preserving limits and virtual pod", func(t *testing.T) {
		vPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mysql-0",
				Namespace: "default",
			},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{
					{
						Name:  "init-db",
						Image: "busybox",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("2"),
								corev1.ResourceMemory: resource.MustParse("2Gi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("2"),
								corev1.ResourceMemory: resource.MustParse("2Gi"),
							},
						},
					},
					{
						Name:          "sidecar-init",
						Image:         "busybox",
						RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways),
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("500m"),
								corev1.ResourceMemory: resource.MustParse("512Mi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
						},
					},
				},
				Containers: []corev1.Container{
					{
						Name:  "mysql",
						Image: "mysql:8",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:              resource.MustParse("8"),
								corev1.ResourceMemory:           resource.MustParse("8Gi"),
								corev1.ResourceEphemeralStorage: resource.MustParse("10Gi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:              resource.MustParse("8"),
								corev1.ResourceMemory:           resource.MustParse("8Gi"),
								corev1.ResourceEphemeralStorage: resource.MustParse("20Gi"),
							},
						},
					},
					{
						Name:  "exporter",
						Image: "exporter:v1",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("100m"),
								corev1.ResourceMemory: resource.MustParse("256Mi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("500m"),
								corev1.ResourceMemory: resource.MustParse("512Mi"),
							},
						},
					},
					{
						Name:  "tiny",
						Image: "busybox",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("30m"),
								corev1.ResourceMemory: resource.MustParse("64Mi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("100m"),
								corev1.ResourceMemory: resource.MustParse("128Mi"),
							},
						},
					},
				},
			},
		}
		vPodSnapshot := vPod.DeepCopy()
		pPod := vPod.DeepCopy()

		scaler.ScalePod(vPod, pPod)

		// Virtual pod must never be modified.
		assert.DeepEqual(t, vPod, vPodSnapshot)

		// mysql: 8C/8Gi -> 1600m/3277Mi; limits & ephemeral-storage unchanged.
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "1600m")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "3277Mi")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceEphemeralStorage, "10Gi")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Limits, corev1.ResourceCPU, "8")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Limits, corev1.ResourceMemory, "8Gi")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Limits, corev1.ResourceEphemeralStorage, "20Gi")

		// exporter: 100m*0.2=20m -> floored to 50m; 256Mi*0.4=102.4Mi -> floored to 128Mi.
		assertQtyEqual(t, pPod.Spec.Containers[1].Resources.Requests, corev1.ResourceCPU, "50m")
		assertQtyEqual(t, pPod.Spec.Containers[1].Resources.Requests, corev1.ResourceMemory, "128Mi")
		assertQtyEqual(t, pPod.Spec.Containers[1].Resources.Limits, corev1.ResourceCPU, "500m")
		assertQtyEqual(t, pPod.Spec.Containers[1].Resources.Limits, corev1.ResourceMemory, "512Mi")

		// tiny: 30m/64Mi below floors (50m/128Mi) -> preserved, never scaled up.
		assertQtyEqual(t, pPod.Spec.Containers[2].Resources.Requests, corev1.ResourceCPU, "30m")
		assertQtyEqual(t, pPod.Spec.Containers[2].Resources.Requests, corev1.ResourceMemory, "64Mi")

		// init-db: 2C/2Gi -> 400m/819Mi.
		assertQtyEqual(t, pPod.Spec.InitContainers[0].Resources.Requests, corev1.ResourceCPU, "400m")
		assertQtyEqual(t, pPod.Spec.InitContainers[0].Resources.Requests, corev1.ResourceMemory, "819Mi")
		assertQtyEqual(t, pPod.Spec.InitContainers[0].Resources.Limits, corev1.ResourceCPU, "2")
		assertQtyEqual(t, pPod.Spec.InitContainers[0].Resources.Limits, corev1.ResourceMemory, "2Gi")

		// sidecar-init: 500m/512Mi -> 100m/205Mi.
		assertQtyEqual(t, pPod.Spec.InitContainers[1].Resources.Requests, corev1.ResourceCPU, "100m")
		assertQtyEqual(t, pPod.Spec.InitContainers[1].Resources.Requests, corev1.ResourceMemory, "205Mi")

		assert.Equal(t, pPod.Annotations[ResourceScalerAppliedAnnotation], "cpu=0.2,mem=0.4")
	})

	t.Run("handles limits-only, BestEffort, explicit zero request, and sub-MiB memory safely", func(t *testing.T) {
		vPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "edge-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						// Only limits set: requests must be populated with scaled values to prevent host defaulting back to full limits.
						Name:  "limits-only",
						Image: "nginx",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("500m"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
						},
					},
					{
						// BestEffort container: must not gain synthetic requests.
						Name:  "best-effort",
						Image: "nginx",
					},
					{
						// Explicit 0 CPU request with non-zero limit: keep 0 request untouched.
						Name:  "explicit-zero-req",
						Image: "nginx",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("0"),
								corev1.ResourceMemory: resource.MustParse("512Ki"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("1Mi"),
							},
						},
					},
				},
			},
		}
		pPod := vPod.DeepCopy()

		scaler.ScalePod(vPod, pPod)

		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "100m")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "410Mi")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Limits, corev1.ResourceCPU, "500m")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Limits, corev1.ResourceMemory, "1Gi")

		assert.Assert(t, len(pPod.Spec.Containers[1].Resources.Requests) == 0)
		assert.Assert(t, len(pPod.Spec.Containers[1].Resources.Limits) == 0)

		assertQtyEqual(t, pPod.Spec.Containers[2].Resources.Requests, corev1.ResourceCPU, "0")
		// 512Ki < 128Mi floor -> preserved at 512Ki, never scaled up.
		assertQtyEqual(t, pPod.Spec.Containers[2].Resources.Requests, corev1.ResourceMemory, "512Ki")
	})

	t.Run("skips vcluster-rewrite-hosts injected init container", func(t *testing.T) {
		vPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "sts-0", Namespace: "default"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name: "app",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
						},
					},
				},
			},
		}
		pPod := vPod.DeepCopy()
		pPod.Annotations = map[string]string{HostsRewrittenAnnotation: "true"}
		pPod.Spec.InitContainers = []corev1.Container{
			{
				Name: HostsRewriteContainerName,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("512Mi"),
					},
				},
			},
		}

		scaler.ScalePod(vPod, pPod)

		assertQtyEqual(t, pPod.Spec.InitContainers[0].Resources.Requests, corev1.ResourceCPU, "500m")
		assertQtyEqual(t, pPod.Spec.InitContainers[0].Resources.Requests, corev1.ResourceMemory, "512Mi")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "200m")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "410Mi")
	})
}

func TestResourceScaler_ExclusionsAndOverrides(t *testing.T) {
	scaler := mustResourceScaler(t, config.SyncPodResourceScaler{
		Enabled:            true,
		CPURequestRatio:    0.2,
		MemoryRequestRatio: 0.4,
		MinCPU:             "50m",
		MinMemory:          "128Mi",
		ExcludeNamespaces:  []string{"kube-system"},
	})

	makePod := func(ns string, annotations map[string]string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "app-0",
				Namespace:   ns,
				Annotations: annotations,
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name: "app",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
						},
					},
				},
			},
		}
	}

	t.Run("skips excluded namespace by default", func(t *testing.T) {
		vPod := makePod("kube-system", nil)
		pPod := vPod.DeepCopy()
		scaler.ScalePod(vPod, pPod)

		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "1")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "1Gi")
		assert.Equal(t, pPod.Annotations[ResourceScalerAppliedAnnotation], "")
	})

	t.Run("annotation enabled overrides namespace exclusion", func(t *testing.T) {
		vPod := makePod("kube-system", map[string]string{ResourceScalerAnnotation: "enabled"})
		pPod := vPod.DeepCopy()
		scaler.ScalePod(vPod, pPod)

		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "200m")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "410Mi")
		assert.Equal(t, pPod.Annotations[ResourceScalerAppliedAnnotation], "cpu=0.2,mem=0.4")
	})

	t.Run("annotation disabled exempts pod", func(t *testing.T) {
		vPod := makePod("default", map[string]string{ResourceScalerAnnotation: "disabled"})
		pPod := vPod.DeepCopy()
		scaler.ScalePod(vPod, pPod)

		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "1")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "1Gi")
		assert.Equal(t, pPod.Annotations[ResourceScalerAppliedAnnotation], "")
	})

	t.Run("per-pod ratio override annotations work and invalid values fall back safely", func(t *testing.T) {
		vPod := makePod("default", map[string]string{
			ResourceScalerCPURatioAnnotation:    "0.5",
			ResourceScalerMemoryRatioAnnotation: "1",
		})
		pPod := vPod.DeepCopy()
		scaler.ScalePod(vPod, pPod)

		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "500m")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "1Gi")
		assert.Equal(t, pPod.Annotations[ResourceScalerAppliedAnnotation], "cpu=0.5")

		// Invalid ratios (>1 or non-numeric) must fall back to global ratios rather than failing.
		vPodBad := makePod("default", map[string]string{
			ResourceScalerCPURatioAnnotation:    "1.5",
			ResourceScalerMemoryRatioAnnotation: "not-a-number",
		})
		pPodBad := vPodBad.DeepCopy()
		scaler.ScalePod(vPodBad, pPodBad)

		assertQtyEqual(t, pPodBad.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "200m")
		assertQtyEqual(t, pPodBad.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "410Mi")
		assert.Equal(t, pPodBad.Annotations[ResourceScalerAppliedAnnotation], "cpu=0.2,mem=0.4")
	})

	t.Run("disabled scaler is a no-op", func(t *testing.T) {
		disabled := mustResourceScaler(t, config.SyncPodResourceScaler{
			Enabled:            false,
			CPURequestRatio:    0.2,
			MemoryRequestRatio: 0.4,
		})
		vPod := makePod("default", nil)
		pPod := vPod.DeepCopy()
		disabled.ScalePod(vPod, pPod)

		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "1")
		assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "1Gi")
	})
}

func TestResourceScaler_PodLevelResourcesClamping(t *testing.T) {
	scaler := mustResourceScaler(t, config.SyncPodResourceScaler{
		Enabled:            true,
		CPURequestRatio:    0.2,
		MemoryRequestRatio: 0.4,
		MinCPU:             "50m",
		MinMemory:          "128Mi",
	})

	// Pod-level request is 200m, two containers each 100m:
	// Container requests scale 100m*0.2=20m -> floored to 50m each (sum = 100m).
	// Pod-level request 200m*0.2=40m -> floored to 50m, then clamped up to container sum 100m (still <= orig 200m).
	vPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-res", Namespace: "default"},
		Spec: corev1.PodSpec{
			Resources: &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("200m"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("1Gi"),
				},
			},
			Containers: []corev1.Container{
				{
					Name: "c1",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("100m"),
							corev1.ResourceMemory: resource.MustParse("256Mi"),
						},
					},
				},
				{
					Name: "c2",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("100m"),
							corev1.ResourceMemory: resource.MustParse("256Mi"),
						},
					},
				},
			},
		},
	}
	pPod := vPod.DeepCopy()

	scaler.ScalePod(vPod, pPod)

	assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "50m")
	assertQtyEqual(t, pPod.Spec.Containers[1].Resources.Requests, corev1.ResourceCPU, "50m")
	assertQtyEqual(t, pPod.Spec.Resources.Requests, corev1.ResourceCPU, "100m")

	// Memory: containers each 256Mi -> 128Mi (sum 256Mi); pod 512Mi*0.4=205Mi -> clamped up to 256Mi (still <= orig 512Mi).
	assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "128Mi")
	assertQtyEqual(t, pPod.Spec.Containers[1].Resources.Requests, corev1.ResourceMemory, "128Mi")
	assertQtyEqual(t, pPod.Spec.Resources.Requests, corev1.ResourceMemory, "256Mi")

	t.Run("limits-only pod resources account for unscaled limits-only containers and omit no-op request", func(t *testing.T) {
		vPodLimOnly := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pod-lim-only",
				Namespace:   "default",
				Annotations: map[string]string{ResourceScalerAppliedAnnotation: "spoofed"},
			},
			Spec: corev1.PodSpec{
				Resources: &corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("80m"),
					},
				},
				Containers: []corev1.Container{
					{
						// 40m limit <= 50m minCpu, so container stays limits-only (host defaults request to 40m).
						Name: "c1",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("40m"),
							},
						},
					},
					{
						Name: "c2",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("40m"),
							},
						},
					},
				},
			},
		}
		pPodLimOnly := vPodLimOnly.DeepCopy()
		scaler.ScalePod(vPodLimOnly, pPodLimOnly)

		// Effective container CPU requests sum to 80m == pod limit, so pod-level requests remain nil and no applied annotation is written.
		assert.Assert(t, pPodLimOnly.Spec.Resources.Requests == nil)
		_, hasApplied := pPodLimOnly.Annotations[ResourceScalerAppliedAnnotation]
		assert.Assert(t, !hasApplied)
	})

	t.Run("sub-milli CPU quantity is never scaled up and spoofed applied annotation is stripped", func(t *testing.T) {
		vPodTiny := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "sub-milli",
				Namespace:   "default",
				Annotations: map[string]string{ResourceScalerAppliedAnnotation: "spoofed"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name: "c1",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("500u"),
							},
						},
					},
				},
			},
		}
		pPodTiny := vPodTiny.DeepCopy()
		scaler.ScalePod(vPodTiny, pPodTiny)

		assertQtyEqual(t, pPodTiny.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "500u")
		_, hasApplied := pPodTiny.Annotations[ResourceScalerAppliedAnnotation]
		assert.Assert(t, !hasApplied)
	})
}

func TestTranslateAndDiff_ResourceScalerStability(t *testing.T) {
	pClient := testingutil.NewFakeClient(scheme.Scheme)
	vClient := testingutil.NewFakeClient(scheme.Scheme)
	fakeRecorder := events.NewFakeRecorder(10)

	vConfig := testingutil.NewFakeConfig()
	vConfig.Sync.ToHost.Pods.ResourceScaler = config.SyncPodResourceScaler{
		Enabled:            true,
		CPURequestRatio:    0.2,
		MemoryRequestRatio: 0.4,
		MinCPU:             "50m",
		MinMemory:          "128Mi",
		ExcludeNamespaces:  []string{"kube-system"},
	}

	registerCtx := generictesting.NewFakeRegisterContext(vConfig, pClient, vClient)
	syncCtx := registerCtx.ToSyncContext("test")

	vNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	assert.NilError(t, vClient.Create(syncCtx.Context, vNamespace))

	tr, err := NewTranslator(registerCtx, fakeRecorder)
	assert.NilError(t, err)

	vPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mysql-0",
			Namespace: "default",
			Labels:    map[string]string{"app": "mysql"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "mysql",
					Image: "mysql:8.0",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("2Gi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("2Gi"),
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			QOSClass: corev1.PodQOSGuaranteed,
		},
	}

	pPod, err := tr.Translate(syncCtx, vPod, nil, "10.96.0.10", "10.96.0.1")
	assert.NilError(t, err)

	// Host pod is scaled; virtual pod remains untouched.
	assertQtyEqual(t, vPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "1")
	assertQtyEqual(t, vPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "2Gi")
	assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "200m")
	assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "819Mi")
	assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Limits, corev1.ResourceCPU, "1")
	assertQtyEqual(t, pPod.Spec.Containers[0].Resources.Limits, corev1.ResourceMemory, "2Gi")
	assert.Equal(t, pPod.Annotations[ResourceScalerAppliedAnnotation], "cpu=0.2,mem=0.4")

	// Simulate host pod running as Burstable due to reduced requests, plus a subsequent virtual image update.
	pPod.Status.QOSClass = corev1.PodQOSBurstable
	vPodOld := vPod.DeepCopy()
	pPodOld := pPod.DeepCopy()
	vPod.Spec.Containers[0].Image = "mysql:8.4"

	syncEvent := synccontext.NewSyncEventWithOld(pPodOld, pPod, vPodOld, vPod)
	assert.NilError(t, tr.Diff(syncCtx, syncEvent))

	// Host pod image updated, scaled requests preserved, applied annotation kept on host only.
	assert.Equal(t, syncEvent.Host.Spec.Containers[0].Image, "mysql:8.4")
	assertQtyEqual(t, syncEvent.Host.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "200m")
	assertQtyEqual(t, syncEvent.Host.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "819Mi")
	assert.Equal(t, syncEvent.Host.Annotations[ResourceScalerAppliedAnnotation], "cpu=0.2,mem=0.4")

	// Virtual pod must NOT receive the host-only applied annotation and must preserve Guaranteed QOSClass & original requests.
	_, leaked := syncEvent.Virtual.Annotations[ResourceScalerAppliedAnnotation]
	assert.Assert(t, !leaked, "host-only applied annotation must not sync back to virtual pod")
	assert.Equal(t, syncEvent.Virtual.Status.QOSClass, corev1.PodQOSGuaranteed)
	assertQtyEqual(t, syncEvent.Virtual.Spec.Containers[0].Resources.Requests, corev1.ResourceCPU, "1")
	assertQtyEqual(t, syncEvent.Virtual.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory, "2Gi")
}
