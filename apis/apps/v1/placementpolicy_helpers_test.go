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
	"strings"
	"testing"

	core "k8s.io/api/core/v1"
)

func dcdrConstraint(initialDC string) *ClusterSpreadConstraint {
	return &ClusterSpreadConstraint{
		DistributionRules: []DistributionRule{
			{ClusterName: "dc-1", ReplicaIndices: []int32{0}},
			{ClusterName: "dc-2", ReplicaIndices: []int32{1}, Role: DCRoleMember},
			{ClusterName: "arb", Role: DCRoleArbiter},
			{ClusterName: "wit", ReplicaIndices: []int32{2}, Role: DCRoleWitness},
		},
		FailoverPolicy: &FailoverPolicy{
			FailoverGroupRef: &core.LocalObjectReference{Name: "g"},
			InitialActiveDC:  initialDC,
		},
	}
}

func TestValidateInitialActiveDC(t *testing.T) {
	cases := []struct {
		name    string
		dc      string
		wantErr string
	}{
		{name: "empty keeps today's behaviour", dc: ""},
		{name: "member with empty role", dc: "dc-1"},
		{name: "member with explicit role", dc: "dc-2"},
		{name: "arbiter is refused", dc: "arb", wantErr: "initialActiveDC"},
		{name: "witness is refused", dc: "wit", wantErr: "initialActiveDC"},
		{name: "unknown dc is refused", dc: "dc-9", wantErr: "initialActiveDC"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := dcdrConstraint(tc.dc).Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("want error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestIsMemberDC(t *testing.T) {
	c := dcdrConstraint("")
	for dc, want := range map[string]bool{"dc-1": true, "dc-2": true, "arb": false, "wit": false, "dc-9": false, "": false} {
		if got := c.IsMemberDC(dc); got != want {
			t.Errorf("IsMemberDC(%q) = %v, want %v", dc, got, want)
		}
	}
	var nilC *ClusterSpreadConstraint
	if nilC.IsMemberDC("dc-1") {
		t.Error("nil constraint must report false")
	}
}
