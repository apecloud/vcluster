package translate

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/loft-sh/vcluster/pkg/mappings"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (t *translator) Diff(ctx *synccontext.SyncContext, event *synccontext.SyncEvent[*corev1.Pod]) error {
	// Metadata translation also needs both old objects. Keep these defaults local.
	metaEvent := *event
	if metaEvent.VirtualOld == nil {
		metaEvent.VirtualOld = &corev1.Pod{}
	}
	if metaEvent.HostOld == nil {
		metaEvent.HostOld = &corev1.Pod{}
	}
	vPod := event.Virtual
	pPod := event.Host
	pPod.Status.Conditions = syncPodConditions(metaEvent.VirtualOld.Status.Conditions, vPod.Status.Conditions, pPod.Status.Conditions)

	// We have to reset the QOSClass to the original value, otherwise we might get an error
	// that the field is immutable
	originalQOSClass := vPod.Status.QOSClass
	vPod.Status = *pPod.Status.DeepCopy()
	vPod.Status.QOSClass = originalQOSClass
	err := t.convertResourceClaimStatuses(ctx, vPod, pPod.GetNamespace())
	if err != nil {
		return err
	}

	stripInjectedSidecarContainers(vPod, pPod)

	// get Namespace resource in order to have access to its labels
	vNamespace := &corev1.Namespace{}
	err = t.vClient.Get(ctx, client.ObjectKey{Name: vPod.GetNamespace()}, vNamespace)
	if err != nil {
		return err
	}

	// spec diff
	t.calcSpecDiff(pPod, vPod)

	// bi-directionally sync labels & annotations
	event.Virtual.Annotations, event.Host.Annotations = translate.AnnotationsBidirectionalUpdate(
		&metaEvent,
		GetExcludedAnnotations(pPod)...,
	)

	// exclude namespace labels
	excludeLabelsFn := func(key string, value interface{}) (string, interface{}) {
		if strings.HasPrefix(key, translate.NamespaceLabelPrefix) {
			return "", nil
		}

		return key, value
	}
	event.Virtual.Labels, event.Host.Labels = translate.LabelsBidirectionalUpdateFunction(
		&metaEvent,
		excludeLabelsFn,
		excludeLabelsFn,
	)

	// update namespace labels
	for key := range event.Host.Labels {
		if strings.HasPrefix(key, translate.NamespaceLabelPrefix) {
			delete(event.Host.Labels, key)
		}
	}
	if event.Host.Labels == nil && len(vNamespace.Labels) > 0 {
		event.Host.Labels = make(map[string]string)
	}
	for k, v := range vNamespace.GetLabels() {
		event.Host.Labels[translate.HostLabelNamespace(k)] = v
	}

	// update pod annotations
	event.Host.Annotations[VClusterLabelsAnnotation] = LabelsAnnotation(vPod)
	if len(vPod.OwnerReferences) > 0 {
		ownerReferencesData, _ := json.Marshal(vPod.OwnerReferences)
		event.Host.Annotations[OwnerReferences] = string(ownerReferencesData)
		for _, ownerReference := range vPod.OwnerReferences {
			if ownerReference.APIVersion == appsv1.SchemeGroupVersion.String() && canAnnotateOwnerSetKind(ownerReference.Kind) {
				event.Host.Annotations[OwnerSetKind] = ownerReference.Kind
				break
			}
		}
	} else {
		delete(event.Host.Annotations, OwnerReferences)
		delete(event.Host.Annotations, OwnerSetKind)
	}

	return nil
}

// Built-in PodConditionTypes verified against k8s.io/api v0.36.0.
func isBuiltInPodConditionType(t corev1.PodConditionType) bool {
	switch t {
	case corev1.PodScheduled, corev1.PodReadyToStartContainers, corev1.PodInitialized,
		corev1.PodReady, corev1.ContainersReady, corev1.DisruptionTarget,
		corev1.PodResizePending, corev1.PodResizeInProgress, corev1.AllContainersRestarting:
		return true
	default:
		return false
	}
}

func indexPodConditions(conditions []corev1.PodCondition) map[corev1.PodConditionType]*corev1.PodCondition {
	index := make(map[corev1.PodConditionType]*corev1.PodCondition, len(conditions))
	for i := range conditions {
		c := &conditions[i]
		if index[c.Type] == nil {
			index[c.Type] = c
		}
	}
	return index
}

func syncPodConditions(vOld, vNew, pNew []corev1.PodCondition) []corev1.PodCondition {
	old, current := indexPodConditions(vOld), indexPodConditions(vNew)
	podConditionChanged := func(t corev1.PodConditionType) bool {
		return !apiequality.Semantic.DeepEqual(old[t], current[t])
	}
	seen := make(map[corev1.PodConditionType]bool)
	merged := make([]corev1.PodCondition, 0, len(pNew))
	// Preserve host order and all built-ins, including the host's PodScheduled after a virtual Bind.
	for _, c := range pNew {
		if isBuiltInPodConditionType(c.Type) {
			merged = append(merged, c)
			continue
		}
		if seen[c.Type] {
			continue
		}
		seen[c.Type] = true
		if podConditionChanged(c.Type) {
			if current[c.Type] == nil {
				continue // deleted on the virtual side
			}
			c = *current[c.Type]
		}
		merged = append(merged, c)
	}
	// An unchanged virtual condition missing on the host was deleted there.
	for _, c := range vNew {
		if isBuiltInPodConditionType(c.Type) || seen[c.Type] {
			continue
		}
		seen[c.Type] = true
		if podConditionChanged(c.Type) {
			merged = append(merged, c)
		}
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func GetExcludedAnnotations(pPod *corev1.Pod) []string {
	annotations := []string{ClusterAutoScalerAnnotation, OwnerReferences, OwnerSetKind, NamespaceAnnotation, NameAnnotation, UIDAnnotation, ServiceAccountNameAnnotation, HostsRewrittenAnnotation, VClusterLabelsAnnotation, ResourceScalerAppliedAnnotation}
	if pPod != nil {
		for _, v := range pPod.Spec.Volumes {
			if v.Projected != nil {
				for _, source := range v.Projected.Sources {
					if source.DownwardAPI != nil {
						for _, item := range source.DownwardAPI.Items {
							if item.FieldRef != nil {
								// check if it's a label we have to rewrite
								annotationsMatch := FieldPathAnnotationRegEx.FindStringSubmatch(item.FieldRef.FieldPath)
								if len(annotationsMatch) == 2 {
									if strings.HasPrefix(annotationsMatch[1], ServiceAccountTokenAnnotation) {
										annotations = append(annotations, annotationsMatch[1])
									}
								}
							}
						}
					}
				}
			}
		}
	}

	return annotations
}

// Changeable fields within the pod:
// - spec.containers[*].image
// - spec.initContainers[*].image
// - spec.activeDeadlineSeconds
// - spec.tolerations (can be added not removed)
//
// TODO: check for ephemereal containers
func (t *translator) calcSpecDiff(pObj, vObj *corev1.Pod) {
	// active deadlines different?
	pObj.Spec.ActiveDeadlineSeconds = vObj.Spec.ActiveDeadlineSeconds

	// is image different?
	updatedContainer := calcContainerImageDiff(pObj.Spec.Containers, vObj.Spec.Containers, t.imageTranslator, nil)
	if len(updatedContainer) != 0 {
		pObj.Spec.Containers = updatedContainer
	}

	// we have to skip some init images that are injected by us to change the /etc/hosts file
	var skipContainers map[string]bool
	if pObj.Annotations != nil && pObj.Annotations[HostsRewrittenAnnotation] == "true" {
		skipContainers = map[string]bool{
			HostsRewriteContainerName: true,
		}
	}

	updatedContainer = calcContainerImageDiff(pObj.Spec.InitContainers, vObj.Spec.InitContainers, t.imageTranslator, skipContainers)
	if len(updatedContainer) != 0 {
		pObj.Spec.InitContainers = updatedContainer
	}

	pObj.Spec.SchedulingGates = vObj.Spec.SchedulingGates

	newTolerations := append([]corev1.Toleration{}, vObj.Spec.Tolerations...)
	for _, hostTol := range pObj.Spec.Tolerations {
		// Carry forward host-only tolerations.
		// If there is a similar tolerations with an different TolerationsSeconds we add the duplicates
		// and let kubernetes decide the one to use.
		if !hasToleration(newTolerations, hostTol) {
			newTolerations = append(newTolerations, hostTol)
		}
	}
	// We add the enforcedTolerations if they are not already present
	for _, toleration := range t.enforcedTolerations {
		if !hasToleration(newTolerations, toleration) {
			newTolerations = append(newTolerations, toleration)
		}
	}
	pObj.Spec.Tolerations = newTolerations
}

func calcContainerImageDiff(pContainers, vContainers []corev1.Container, translateImages ImageTranslator, skipContainers map[string]bool) []corev1.Container {
	newContainers := []corev1.Container{}
	changed := false
	for _, p := range pContainers {
		if skipContainers != nil && skipContainers[p.Name] {
			newContainers = append(newContainers, p)
			continue
		}

		for _, v := range vContainers {
			if p.Name == v.Name {
				if p.Image != translateImages.Translate(v.Image) {
					newContainer := *p.DeepCopy()
					newContainer.Image = translateImages.Translate(v.Image)
					newContainers = append(newContainers, newContainer)
					changed = true
				} else {
					newContainers = append(newContainers, p)
				}

				break
			}
		}
	}

	if !changed {
		return nil
	}
	return newContainers
}

func stripInjectedSidecarContainers(vPod, pPod *corev1.Pod) {
	vInitContainersMap := make(map[string]bool)
	vContainersMap := make(map[string]bool)

	for _, vInitContainer := range vPod.Spec.InitContainers {
		vInitContainersMap[vInitContainer.Name] = true
	}

	for _, vContainer := range vPod.Spec.Containers {
		vContainersMap[vContainer.Name] = true
	}

	vPod.Status.InitContainerStatuses = []corev1.ContainerStatus{}
	for _, initContainerStatus := range pPod.Status.InitContainerStatuses {
		if _, ok := vInitContainersMap[initContainerStatus.Name]; ok {
			vPod.Status.InitContainerStatuses = append(vPod.Status.InitContainerStatuses, initContainerStatus)
		}
	}

	vPod.Status.ContainerStatuses = []corev1.ContainerStatus{}
	for _, containerStatus := range pPod.Status.ContainerStatuses {
		if _, ok := vContainersMap[containerStatus.Name]; ok {
			vPod.Status.ContainerStatuses = append(vPod.Status.ContainerStatuses, containerStatus)
		}
	}
}

func (t *translator) convertResourceClaimStatuses(ctx *synccontext.SyncContext, vPod *corev1.Pod, pNamespace string) error {
	if vPod == nil || !t.resourceClaimEnabled {
		return nil
	}
	for i := range vPod.Status.ResourceClaimStatuses {
		if vPod.Status.ResourceClaimStatuses[i].ResourceClaimName == nil {
			continue
		}
		name := *vPod.Status.ResourceClaimStatuses[i].ResourceClaimName
		nsn := types.NamespacedName{
			Namespace: pNamespace,
			Name:      name,
		}
		resourceClaim := resourcev1.ResourceClaim{}
		err := ctx.HostClient.Get(ctx.Context, nsn, &resourceClaim)
		if err != nil {
			if kerrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("can't convert pod resource resourceClaimStatuses to virtual: %w", err)
		}
		translateNsn := mappings.HostToVirtual(
			ctx,
			name,
			resourceClaim.GetNamespace(),
			&resourceClaim,
			mappings.ResourceClaims())
		if translateNsn.Name != "" {
			vPod.Status.ResourceClaimStatuses[i].ResourceClaimName = ptr.To(translateNsn.Name)
		}
	}
	return nil
}

// hasToleration reports whether tol is already present in the slice (full equality).
func hasToleration(tolerations []corev1.Toleration, tol corev1.Toleration) bool {
	for _, t := range tolerations {
		if apiequality.Semantic.DeepEqual(t, tol) {
			return true
		}
	}
	return false
}
