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
	"os"
	"strings"
	"testing"
)

// An Arbiter holds no pod, so a distribution rule for it carries no replicaIndices
// (Validate rejects one that does). The CRD schema must therefore not require the
// field, or the API server refuses the very policy every TwoDC design needs.
// Found by deploying design/manifests/01-postgresql on a real cluster.
func TestCRDDoesNotRequireReplicaIndices(t *testing.T) {
	b, err := os.ReadFile("../../../crds/apps.k8s.appscode.com_placementpolicies.yaml")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(b), "\n")
	for i, l := range lines {
		if strings.TrimSpace(l) == "required:" {
			// the required list of distributionRules items is a few lines long
			for j := i + 1; j < len(lines) && strings.HasPrefix(strings.TrimSpace(lines[j]), "- "); j++ {
				if strings.TrimSpace(lines[j]) == "- replicaIndices" {
					t.Fatalf("replicaIndices is required in the PlacementPolicy CRD (line %d)", j+1)
				}
			}
		}
	}
}
