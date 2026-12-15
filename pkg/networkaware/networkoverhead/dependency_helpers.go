/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package networkoverhead

import (
	"slices"

	agv1alpha1 "github.com/diktyo-io/appgroup-api/pkg/apis/appgroup/v1alpha1"
	corev1 "k8s.io/api/core/v1"

	networkawareutil "sigs.k8s.io/scheduler-plugins/pkg/networkaware/util"
)

// ===== BEGIN M1 =====

// Use the default limit when the scheduler profile omits the self-dependency cost.
const defaultIntraDeploymentMaxNetworkCost int64 = 20

// ===== END M1 =====

// ===== BEGIN M1/M2 =====
func hasDependency(deps []agv1alpha1.DependenciesInfo, selector string) bool {
	return slices.ContainsFunc(deps, func(d agv1alpha1.DependenciesInfo) bool {
		return d.Workload.Selector == selector
	})
}

// Both enhancements exclude the incoming Pod. Only an implicit M1 dependency
// needs additional replica checks before GetScheduledList discards Pod metadata.
func (no *NetworkOverhead) excludeInvalidReplicas(pods []*corev1.Pod, pod *corev1.Pod, implicitSelector string) []*corev1.Pod {
	return slices.DeleteFunc(pods, func(p *corev1.Pod) bool {
		if (p.Namespace == pod.Namespace && p.Name == pod.Name) || (pod.UID != "" && p.UID == pod.UID) {
			return true
		}
		if implicitSelector == "" || p.Spec.NodeName == "" || networkawareutil.GetPodAppGroupSelector(p) != implicitSelector {
			return false
		}
		if p.Namespace != pod.Namespace || p.DeletionTimestamp != nil ||
			p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			return true
		}
		info, err := no.handle.SnapshotSharedLister().NodeInfos().Get(p.Spec.NodeName)
		return err != nil || info == nil || info.Node() == nil
	})
}

// ===== END M1/M2 =====

// ===== BEGIN M2 =====
func hasAssignedDependency(pods networkawareutil.ScheduledList, deps []agv1alpha1.DependenciesInfo) bool {
	return slices.ContainsFunc(pods, func(p networkawareutil.ScheduledInfo) bool {
		return hasDependency(deps, p.Selector)
	})
}

// Raw network costs are nonnegative. This internal marker is removed by
// NormalizeScore before scores are combined with other scheduling plugins.
const missingNodeLatency int64 = -1

// ===== END M2 =====
