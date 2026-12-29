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

package v1_test

import (
	"encoding/json"
	"strings"
	"testing"

	appsv1 "kubeops.dev/petset/apis/apps/v1"
	"kubeops.dev/petset/crds"

	"github.com/google/cel-go/cel"
	crdv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
)

// clusterSpreadRules returns the x-kubernetes-validations rules on
// spec.clusterSpreadConstraint of the generated PlacementPolicy CRD.
func clusterSpreadRules(t *testing.T) crdv1.ValidationRules {
	t.Helper()
	crd := crds.MustCustomResourceDefinition(appsv1.SchemeGroupVersion.WithResource(appsv1.ResourcePlacementPolicies))
	for _, v := range crd.V1.Spec.Versions {
		if v.Name != "v1" || v.Schema == nil || v.Schema.OpenAPIV3Schema == nil {
			continue
		}
		csc := v.Schema.OpenAPIV3Schema.Properties["spec"].Properties["clusterSpreadConstraint"]
		return csc.XValidations
	}
	t.Fatal("v1 schema not found in the PlacementPolicy CRD")
	return nil
}

func toMap(t *testing.T, c *appsv1.ClusterSpreadConstraint) map[string]any {
	t.Helper()
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// evalRules evaluates every rule the way the API server does: a rule that
// references oldSelf is a transition rule and only runs when old is set.
func evalRules(t *testing.T, rules crdv1.ValidationRules, self, old *appsv1.ClusterSpreadConstraint) []string {
	t.Helper()
	env, err := cel.NewEnv(cel.Variable("self", cel.DynType), cel.Variable("oldSelf", cel.DynType))
	if err != nil {
		t.Fatal(err)
	}
	var failed []string
	for _, r := range rules {
		ast, iss := env.Compile(r.Rule)
		if iss.Err() != nil {
			t.Fatalf("compile %q: %v", r.Rule, iss.Err())
		}
		vars := map[string]any{"self": toMap(t, self)}
		if strings.Contains(r.Rule, "oldSelf") {
			if old == nil {
				continue
			}
			vars["oldSelf"] = toMap(t, old)
		}
		prg, err := env.Program(ast)
		if err != nil {
			t.Fatal(err)
		}
		out, _, err := prg.Eval(vars)
		if err != nil {
			t.Fatalf("eval %q: %v", r.Rule, err)
		}
		if ok, _ := out.Value().(bool); !ok {
			failed = append(failed, r.Message)
		}
	}
	return failed
}

func constraint(initialDC string, withPolicy bool) *appsv1.ClusterSpreadConstraint {
	c := &appsv1.ClusterSpreadConstraint{
		DistributionRules: []appsv1.DistributionRule{
			{ClusterName: "dc-1", ReplicaIndices: []int32{0}},
			{ClusterName: "dc-2", ReplicaIndices: []int32{1}, Role: appsv1.DCRoleMember},
			{ClusterName: "arb", Role: appsv1.DCRoleArbiter},
			{ClusterName: "wit", ReplicaIndices: []int32{2}, Role: appsv1.DCRoleWitness},
		},
	}
	if withPolicy {
		c.FailoverPolicy = &appsv1.FailoverPolicy{InitialActiveDC: initialDC}
	}
	return c
}

func TestInitialActiveDCCELRules(t *testing.T) {
	rules := clusterSpreadRules(t)
	if len(rules) < 2 {
		t.Fatalf("expected the initialActiveDC rules on clusterSpreadConstraint, found %d rules", len(rules))
	}
	cases := []struct {
		name     string
		self     *appsv1.ClusterSpreadConstraint
		old      *appsv1.ClusterSpreadConstraint
		wantFail int
	}{
		{name: "no failoverPolicy", self: constraint("", false)},
		{name: "empty initialActiveDC", self: constraint("", true)},
		{name: "member with empty role", self: constraint("dc-1", true)},
		{name: "member with explicit role", self: constraint("dc-2", true)},
		{name: "arbiter rejected", self: constraint("arb", true), wantFail: 1},
		{name: "witness rejected", self: constraint("wit", true), wantFail: 1},
		{name: "unknown dc rejected", self: constraint("dc-9", true), wantFail: 1},
		{name: "set on update from empty", self: constraint("dc-1", true), old: constraint("", true)},
		{name: "set on update from no policy", self: constraint("dc-1", true), old: constraint("", false)},
		{name: "unchanged on update", self: constraint("dc-1", true), old: constraint("dc-1", true)},
		{name: "changed on update", self: constraint("dc-2", true), old: constraint("dc-1", true), wantFail: 1},
		{name: "cleared on update", self: constraint("", true), old: constraint("dc-1", true), wantFail: 1},
		{name: "policy removed on update", self: constraint("", false), old: constraint("dc-1", true), wantFail: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			failed := evalRules(t, rules, tc.self, tc.old)
			if len(failed) != tc.wantFail {
				t.Fatalf("want %d failed rules, got %d: %v", tc.wantFail, len(failed), failed)
			}
		})
	}
}
