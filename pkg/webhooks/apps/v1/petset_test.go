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

package v1

import (
	"context"
	"testing"

	api "kubeops.dev/petset/apis/apps/v1"

	core "k8s.io/api/core/v1"
	kerr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type missingPlacementPolicyClient struct {
	client.Client
}

func (missingPlacementPolicyClient) Get(_ context.Context, key client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	return kerr.NewNotFound(api.Resource(api.ResourceKindPlacementPolicy), key.Name)
}

func distributedPetSet(deleting bool) *api.PetSet {
	ps := &api.PetSet{
		ObjectMeta: metav1.ObjectMeta{Name: "rd-spoke-1", Namespace: "demo", Finalizers: []string{api.GroupName}},
		Spec: api.PetSetSpec{
			Replicas:           ptr.To[int32](1),
			Distributed:        true,
			PodPlacementPolicy: &core.LocalObjectReference{Name: "rd-demo-rd-spoke-1"},
		},
	}
	if deleting {
		now := metav1.Now()
		ps.DeletionTimestamp = &now
	}
	return ps
}

func TestValidateUpdateWithMissingPlacementPolicy(t *testing.T) {
	w := &PetSetCustomWebhook{DefaultClient: missingPlacementPolicyClient{}}

	deleting := distributedPetSet(true)
	released := deleting.DeepCopy()
	released.Finalizers = nil
	if _, err := w.ValidateUpdate(context.TODO(), deleting, released); err != nil {
		t.Errorf("removing the finalizer of a PetSet being deleted was denied: %v", err)
	}

	live := distributedPetSet(false)
	if _, err := w.ValidateUpdate(context.TODO(), live, live.DeepCopy()); !kerr.IsNotFound(err) {
		t.Errorf("updating a live PetSet with a missing PlacementPolicy: got %v, want NotFound", err)
	}
}
