/*
Copyright AppsCode Inc. and Contributors.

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

package petset

import (
	"context"
	"sort"
	"testing"

	apifake "kubeops.dev/petset/client/clientset/versioned/fake"

	apps "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// A DC/DR PetSet puts the low ordinals in one data center and the high ordinals in the
// other. When the first data center is lost its pods are not Ready, and the surviving
// data center must still be able to recreate a pod it loses (a node failure while the
// other DC is down is exactly when it matters). With OrderedReady the controller never
// creates ordinal N while a lower ordinal is not Ready, so the surviving DC cannot
// recover; with Parallel it can. The design documents therefore require Parallel, and the
// PetSet webhook warns about OrderedReady on a PlacementPolicy that has a failoverPolicy.
func TestSurvivingDCRecreatesAPodOnlyWithParallel(t *testing.T) {
	for _, tc := range []struct {
		name         string
		policy       apps.PodManagementPolicyType
		wantRecreate bool
	}{
		{"OrderedReady blocks the surviving DC", apps.OrderedReadyPodManagement, false},
		{"Parallel lets the surviving DC recover", apps.ParallelPodManagement, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set := newPetSet(4)
			set.Spec.PodManagementPolicy = tc.policy
			client := fake.NewSimpleClientset()
			apiclient := apifake.NewSimpleClientset(set)
			om, _, ssc := setupController(client, apiclient)
			if err := scaleUpPetSetControl(set, ssc, om, emptyInvariants); err != nil {
				t.Fatal(err)
			}
			var err error
			if set, err = om.setsLister.PetSets(set.Namespace).Get(set.Name); err != nil {
				t.Fatal(err)
			}
			selector, _ := metav1.LabelSelectorAsSelector(set.Spec.Selector)
			pods, _ := om.podsLister.Pods(set.Namespace).List(selector)
			sort.Sort(ascendingOrdinal(pods))
			if len(pods) != 4 {
				t.Fatalf("want 4 pods, got %d", len(pods))
			}
			// dc-a (ordinals 0 and 1) is lost: its pods are no longer Ready.
			for _, p := range pods[:2] {
				p = p.DeepCopy()
				p.Status.Conditions = []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionFalse}}
				fakeResourceVersion(p)
				om.podsIndexer.Update(p)
			}
			// a pod of the surviving dc-b (ordinal 3) is lost, for instance with its node.
			om.podsIndexer.Delete(pods[3])
			pods, _ = om.podsLister.Pods(set.Namespace).List(selector)
			if _, err := ssc.UpdatePetSet(context.TODO(), set, pods); err != nil {
				t.Fatal(err)
			}
			pods, _ = om.podsLister.Pods(set.Namespace).List(selector)
			got := false
			for _, p := range pods {
				if getOrdinal(p) == 3 {
					got = true
				}
			}
			if got != tc.wantRecreate {
				t.Errorf("policy %s: pod 3 recreated=%v, want %v", tc.policy, got, tc.wantRecreate)
			}
		})
	}
}
