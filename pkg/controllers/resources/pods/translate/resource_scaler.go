package translate

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/loft-sh/vcluster/config"
	"github.com/loft-sh/vcluster/pkg/util/loghelper"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	// ResourceScalerAnnotation enables or disables host-side request scaling for an individual pod.
	// Supported values: "disabled"/"false" to skip scaling, "enabled"/"true" to force scaling even in excluded namespaces.
	ResourceScalerAnnotation = "ct.apecloud.io/resource-scaler"

	// ResourceScalerCPURatioAnnotation overrides cpuRequestRatio for an individual pod (0 < ratio <= 1).
	ResourceScalerCPURatioAnnotation = "ct.apecloud.io/resource-scaler-cpu-ratio"

	// ResourceScalerMemoryRatioAnnotation overrides memoryRequestRatio for an individual pod (0 < ratio <= 1).
	ResourceScalerMemoryRatioAnnotation = "ct.apecloud.io/resource-scaler-memory-ratio"

	// ResourceScalerAppliedAnnotation is set on host pods whose requests were scaled.
	// It is excluded from bidirectional annotation sync so virtual pods remain unmodified.
	ResourceScalerAppliedAnnotation = "ct.apecloud.io/resource-scaler-applied"

	memoryMiB = int64(1024 * 1024)
)

// ResourceScaler scales host-side pod CPU and memory requests while keeping virtual pod specs intact.
type ResourceScaler struct {
	enabled           bool
	cpuRatio          float64
	memoryRatio       float64
	minCPUMilli       int64
	minMemoryBytes    int64
	excludeNamespaces map[string]struct{}
	log               loghelper.Logger
}

// NewResourceScaler parses and validates the pod request scaler configuration.
func NewResourceScaler(cfg config.SyncPodResourceScaler, log loghelper.Logger) (*ResourceScaler, error) {
	cpuRatio := float64(cfg.CPURequestRatio)
	memoryRatio := float64(cfg.MemoryRequestRatio)
	if err := validateRatio("cpuRequestRatio", cpuRatio); err != nil {
		return nil, err
	}
	if err := validateRatio("memoryRequestRatio", memoryRatio); err != nil {
		return nil, err
	}

	var minCPUMilli int64
	if strings.TrimSpace(cfg.MinCPU) != "" {
		q, err := resource.ParseQuantity(strings.TrimSpace(cfg.MinCPU))
		if err != nil {
			return nil, fmt.Errorf("parse sync.toHost.pods.resourceScaler.minCpu %q: %w", cfg.MinCPU, err)
		}
		if q.Sign() < 0 {
			return nil, fmt.Errorf("sync.toHost.pods.resourceScaler.minCpu %q must be non-negative", cfg.MinCPU)
		}
		minCPUMilli = q.MilliValue()
	}

	var minMemoryBytes int64
	if strings.TrimSpace(cfg.MinMemory) != "" {
		q, err := resource.ParseQuantity(strings.TrimSpace(cfg.MinMemory))
		if err != nil {
			return nil, fmt.Errorf("parse sync.toHost.pods.resourceScaler.minMemory %q: %w", cfg.MinMemory, err)
		}
		if q.Sign() < 0 {
			return nil, fmt.Errorf("sync.toHost.pods.resourceScaler.minMemory %q must be non-negative", cfg.MinMemory)
		}
		minMemoryBytes = q.Value()
	}

	excludeNS := make(map[string]struct{}, len(cfg.ExcludeNamespaces))
	for _, ns := range cfg.ExcludeNamespaces {
		if trimmed := strings.TrimSpace(ns); trimmed != "" {
			excludeNS[trimmed] = struct{}{}
		}
	}

	if cpuRatio == 0 {
		cpuRatio = 1
	}
	if memoryRatio == 0 {
		memoryRatio = 1
	}

	return &ResourceScaler{
		enabled:           cfg.Enabled,
		cpuRatio:          cpuRatio,
		memoryRatio:       memoryRatio,
		minCPUMilli:       minCPUMilli,
		minMemoryBytes:    minMemoryBytes,
		excludeNamespaces: excludeNS,
		log:               log,
	}, nil
}

func validateRatio(name string, ratio float64) error {
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 || ratio > 1 {
		return fmt.Errorf("sync.toHost.pods.resourceScaler.%s must be in [0, 1], got %v", name, ratio)
	}
	return nil
}

// ScalePod applies request scaling to pPod based on vPod metadata and scaler configuration.
// vPod is never modified.
func (s *ResourceScaler) ScalePod(vPod, pPod *corev1.Pod) {
	if pPod != nil && pPod.Annotations != nil {
		// Never trust or preserve a pre-existing applied annotation copied from the virtual pod.
		delete(pPod.Annotations, ResourceScalerAppliedAnnotation)
	}
	if s == nil || !s.enabled || vPod == nil || pPod == nil {
		return
	}

	cpuRatio, memRatio, active := s.effectiveRatios(vPod)
	if !active {
		return
	}

	var cpuScaled, memScaled bool

	for i := range pPod.Spec.Containers {
		res, cChanged, mChanged := s.scaleResourceRequirements(pPod.Spec.Containers[i].Resources, cpuRatio, memRatio)
		pPod.Spec.Containers[i].Resources = res
		cpuScaled = cpuScaled || cChanged
		memScaled = memScaled || mChanged
	}

	hostsRewritten := pPod.Annotations != nil && pPod.Annotations[HostsRewrittenAnnotation] == "true"
	for i := range pPod.Spec.InitContainers {
		if hostsRewritten && pPod.Spec.InitContainers[i].Name == HostsRewriteContainerName {
			continue
		}
		res, cChanged, mChanged := s.scaleResourceRequirements(pPod.Spec.InitContainers[i].Resources, cpuRatio, memRatio)
		pPod.Spec.InitContainers[i].Resources = res
		cpuScaled = cpuScaled || cChanged
		memScaled = memScaled || mChanged
	}

	if pPod.Spec.Resources != nil {
		origPodRes := *pPod.Spec.Resources.DeepCopy()
		scaledPodRes, cChanged, mChanged := s.scaleResourceRequirements(origPodRes, cpuRatio, memRatio)
		clampPodLevelRequestsToContainers(pPod, &scaledPodRes, origPodRes)
		pPod.Spec.Resources = &scaledPodRes
		if cChanged && !sameQuantity(origPodRes.Requests, scaledPodRes.Requests, corev1.ResourceCPU) {
			cpuScaled = true
		}
		if mChanged && !sameQuantity(origPodRes.Requests, scaledPodRes.Requests, corev1.ResourceMemory) {
			memScaled = true
		}
	}

	if !cpuScaled && !memScaled {
		return
	}

	if pPod.Annotations == nil {
		pPod.Annotations = map[string]string{}
	}
	parts := make([]string, 0, 2)
	if cpuScaled {
		parts = append(parts, "cpu="+formatRatio(cpuRatio))
	}
	if memScaled {
		parts = append(parts, "mem="+formatRatio(memRatio))
	}
	pPod.Annotations[ResourceScalerAppliedAnnotation] = strings.Join(parts, ",")
}

// ScaleContainerResourcesForPod returns the expected host container ResourceRequirements for a virtual pod container.
// The input ResourceRequirements is never mutated in place.
func (s *ResourceScaler) ScaleContainerResourcesForPod(vPod *corev1.Pod, resources corev1.ResourceRequirements) corev1.ResourceRequirements {
	if s == nil || !s.enabled || vPod == nil {
		return *resources.DeepCopy()
	}

	cpuRatio, memRatio, active := s.effectiveRatios(vPod)
	if !active {
		return *resources.DeepCopy()
	}

	scaled, _, _ := s.scaleResourceRequirements(resources, cpuRatio, memRatio)
	return scaled
}

func (s *ResourceScaler) effectiveRatios(vPod *corev1.Pod) (float64, float64, bool) {
	mode := ""
	if vPod.Annotations != nil {
		mode = strings.ToLower(strings.TrimSpace(vPod.Annotations[ResourceScalerAnnotation]))
	}
	switch mode {
	case "disabled", "false":
		return 1, 1, false
	case "enabled", "true":
		// explicitly opt-in even if namespace is in excludeNamespaces
	default:
		if _, excluded := s.excludeNamespaces[vPod.Namespace]; excluded {
			return 1, 1, false
		}
	}

	cpuRatio := s.cpuRatio
	memRatio := s.memoryRatio

	if vPod.Annotations != nil {
		if raw, ok := vPod.Annotations[ResourceScalerCPURatioAnnotation]; ok && strings.TrimSpace(raw) != "" {
			if parsed, ok := parseAnnotationRatio(raw); ok {
				cpuRatio = parsed
			} else if s.log != nil {
				s.log.Infof("ignoring invalid %s annotation %q on pod %s/%s; using configured ratio %s",
					ResourceScalerCPURatioAnnotation, raw, vPod.Namespace, vPod.Name, formatRatio(cpuRatio))
			}
		}
		if raw, ok := vPod.Annotations[ResourceScalerMemoryRatioAnnotation]; ok && strings.TrimSpace(raw) != "" {
			if parsed, ok := parseAnnotationRatio(raw); ok {
				memRatio = parsed
			} else if s.log != nil {
				s.log.Infof("ignoring invalid %s annotation %q on pod %s/%s; using configured ratio %s",
					ResourceScalerMemoryRatioAnnotation, raw, vPod.Namespace, vPod.Name, formatRatio(memRatio))
			}
		}
	}

	if cpuRatio >= 1 && memRatio >= 1 {
		return 1, 1, false
	}
	return cpuRatio, memRatio, true
}

func parseAnnotationRatio(raw string) (float64, bool) {
	val, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val <= 0 || val > 1 {
		return 0, false
	}
	return val, true
}

func (s *ResourceScaler) scaleResourceRequirements(res corev1.ResourceRequirements, cpuRatio, memRatio float64) (corev1.ResourceRequirements, bool, bool) {
	out := *res.DeepCopy()
	cpuChanged := false
	memChanged := false

	if cpuRatio > 0 && cpuRatio < 1 {
		if scaled, ok := s.scaleSingleResource(out.Requests, out.Limits, corev1.ResourceCPU, cpuRatio); ok {
			if out.Requests == nil {
				out.Requests = corev1.ResourceList{}
			}
			out.Requests[corev1.ResourceCPU] = scaled
			cpuChanged = true
		}
	}

	if memRatio > 0 && memRatio < 1 {
		if scaled, ok := s.scaleSingleResource(out.Requests, out.Limits, corev1.ResourceMemory, memRatio); ok {
			if out.Requests == nil {
				out.Requests = corev1.ResourceList{}
			}
			out.Requests[corev1.ResourceMemory] = scaled
			memChanged = true
		}
	}

	return out, cpuChanged, memChanged
}

func (s *ResourceScaler) scaleSingleResource(requests, limits corev1.ResourceList, name corev1.ResourceName, ratio float64) (resource.Quantity, bool) {
	req, hasReq := requests[name]
	lim, hasLim := limits[name]

	var orig resource.Quantity
	switch {
	case hasReq:
		if req.Sign() <= 0 {
			return resource.Quantity{}, false
		}
		orig = req
	case hasLim && lim.Sign() > 0:
		// Container declares limit without explicit request. Scale from limit and set request
		// explicitly so host API server defaulting does not copy the full limit into request.
		orig = lim
	default:
		return resource.Quantity{}, false
	}

	var scaled resource.Quantity
	switch name {
	case corev1.ResourceCPU:
		scaled = scaleCPUQuantity(orig, lim, hasLim, s.minCPUMilli, ratio)
	case corev1.ResourceMemory:
		scaled = scaleMemoryQuantity(orig, lim, hasLim, s.minMemoryBytes, ratio)
	default:
		return resource.Quantity{}, false
	}

	// Enforce strict downscale-only invariant (also guards sub-milli/sub-byte quantities).
	if scaled.Cmp(orig) >= 0 {
		return resource.Quantity{}, false
	}
	return scaled, true
}

func scaleCPUQuantity(orig, limit resource.Quantity, hasLimit bool, minCPUMilli int64, ratio float64) resource.Quantity {
	origMilli := orig.MilliValue()
	if origMilli <= 0 {
		return orig.DeepCopy()
	}

	scaledMilli := int64(math.Round(float64(origMilli) * ratio))
	if scaledMilli < 1 {
		scaledMilli = 1
	}
	if minCPUMilli > 0 && scaledMilli < minCPUMilli {
		scaledMilli = minCPUMilli
	}
	if scaledMilli > origMilli {
		scaledMilli = origMilli
	}
	if hasLimit {
		if limitMilli := limit.MilliValue(); limitMilli > 0 && scaledMilli > limitMilli {
			scaledMilli = limitMilli
		}
	}
	return *resource.NewMilliQuantity(scaledMilli, resource.DecimalSI)
}

func scaleMemoryQuantity(orig, limit resource.Quantity, hasLimit bool, minMemoryBytes int64, ratio float64) resource.Quantity {
	origBytes := orig.Value()
	if origBytes <= 0 {
		return orig.DeepCopy()
	}

	var scaledBytes int64
	if origBytes >= memoryMiB {
		scaledMi := int64(math.Round(float64(origBytes) * ratio / float64(memoryMiB)))
		if scaledMi < 1 {
			scaledMi = 1
		}
		scaledBytes = scaledMi * memoryMiB
	} else {
		scaledBytes = int64(math.Round(float64(origBytes) * ratio))
		if scaledBytes < 1 {
			scaledBytes = 1
		}
	}

	if minMemoryBytes > 0 && scaledBytes < minMemoryBytes {
		scaledBytes = minMemoryBytes
	}
	if scaledBytes > origBytes {
		scaledBytes = origBytes
	}
	if hasLimit {
		if limitBytes := limit.Value(); limitBytes > 0 && scaledBytes > limitBytes {
			scaledBytes = limitBytes
		}
	}
	return *resource.NewQuantity(scaledBytes, resource.BinarySI)
}

// clampPodLevelRequestsToContainers ensures scaled pod-level requests (K8s 1.34+) never fall below
// the effective sum of scaled container requests, which would violate Kubernetes pod validation.
func clampPodLevelRequestsToContainers(pPod *corev1.Pod, scaled *corev1.ResourceRequirements, orig corev1.ResourceRequirements) {
	if scaled == nil || scaled.Requests == nil {
		return
	}

	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		podReq, ok := scaled.Requests[name]
		if !ok {
			continue
		}
		minRequired := effectiveContainerRequests(pPod, name)
		if minRequired.Cmp(podReq) <= 0 {
			continue
		}

		// Never exceed the original pod-level request or limit.
		clamped := minRequired
		origReq, hasOrig := orig.Requests[name]
		if hasOrig && origReq.Sign() > 0 && clamped.Cmp(origReq) > 0 {
			clamped = origReq.DeepCopy()
		}
		podLim, hasLim := scaled.Limits[name]
		if hasLim && podLim.Sign() > 0 && clamped.Cmp(podLim) > 0 {
			clamped = podLim.DeepCopy()
		}
		if !hasOrig && hasLim && clamped.Cmp(podLim) == 0 {
			delete(scaled.Requests, name)
			if len(scaled.Requests) == 0 && orig.Requests == nil {
				scaled.Requests = nil
			}
			continue
		}
		scaled.Requests[name] = clamped
	}
}

func containerEffectiveRequest(res corev1.ResourceRequirements, name corev1.ResourceName) (resource.Quantity, bool) {
	if q, ok := res.Requests[name]; ok {
		return q, true
	}
	if q, ok := res.Limits[name]; ok && q.Sign() > 0 {
		// Host API server defaulting fills missing requests from limits.
		return q, true
	}
	return resource.Quantity{}, false
}

func effectiveContainerRequests(pPod *corev1.Pod, name corev1.ResourceName) resource.Quantity {
	var regularSum resource.Quantity
	for _, c := range pPod.Spec.Containers {
		if q, ok := containerEffectiveRequest(c.Resources, name); ok {
			regularSum.Add(q)
		}
	}

	var sidecarSum resource.Quantity
	var maxInit resource.Quantity
	for _, c := range pPod.Spec.InitContainers {
		q, ok := containerEffectiveRequest(c.Resources, name)
		if !ok {
			continue
		}
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sidecarSum.Add(q)
			continue
		}
		// Standard init container runs alongside already-started sidecar init containers.
		running := sidecarSum.DeepCopy()
		running.Add(q)
		if running.Cmp(maxInit) > 0 {
			maxInit = running
		}
	}

	total := regularSum
	total.Add(sidecarSum)
	if maxInit.Cmp(total) > 0 {
		return maxInit
	}
	return total
}

func sameQuantity(a, b corev1.ResourceList, name corev1.ResourceName) bool {
	qa, oka := a[name]
	qb, okb := b[name]
	if oka != okb {
		return false
	}
	if !oka {
		return true
	}
	return qa.Cmp(qb) == 0
}

func formatRatio(r float64) string {
	return strconv.FormatFloat(r, 'f', -1, 64)
}
