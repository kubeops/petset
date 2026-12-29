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
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	api "kubeops.dev/petset/apis/apps/v1"

	core "k8s.io/api/core/v1"
	kerr "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

// The design documents under design/ ship complete manifests. This test keeps them honest:
// every manifest is decoded strictly (an unknown or misspelled field fails), the PetSet goes
// through the real webhook defaulting and validation against the PlacementPolicy of the same
// design, the supporting objects the pods mount must exist, and the documents must embed
// the manifests verbatim so prose and YAML cannot drift.

const designDir = "../../../../design"

type designDoc struct {
	file string
	kind string
	raw  []byte
}

func readDesignDocs(t *testing.T, dir string) []designDoc {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no manifests in %s: %v", dir, err)
	}
	sort.Strings(files)
	var out []designDoc
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		r := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
		for {
			doc, err := r.Read()
			if err != nil {
				break
			}
			if len(bytes.TrimSpace(doc)) == 0 {
				continue
			}
			var tm struct {
				Kind string `json:"kind"`
			}
			if err := yaml.Unmarshal(doc, &tm); err != nil || tm.Kind == "" {
				// a comment-only document
				if len(strings.TrimSpace(stripComments(doc))) == 0 {
					continue
				}
				t.Fatalf("%s: cannot read kind: %v", f, err)
			}
			out = append(out, designDoc{file: f, kind: tm.Kind, raw: doc})
		}
	}
	return out
}

func stripComments(b []byte) string {
	var sb strings.Builder
	for _, l := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(l), "#") {
			sb.WriteString(l + "\n")
		}
	}
	return sb.String()
}

type designPPClient struct {
	client.Client
	pps map[string]*api.PlacementPolicy
}

func (c designPPClient) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	pp, ok := c.pps[key.Name]
	if !ok {
		return kerr.NewNotFound(schema.GroupResource{Group: api.GroupName, Resource: "placementpolicies"}, key.Name)
	}
	pp.DeepCopyInto(obj.(*api.PlacementPolicy))
	return nil
}

func TestDesignManifests(t *testing.T) {
	dirs, _ := filepath.Glob(filepath.Join(designDir, "manifests", "*"))
	if len(dirs) < 5 {
		t.Fatalf("expected the five reference architectures under design/manifests, found %d", len(dirs))
	}
	for _, dir := range dirs {
		dir := dir
		t.Run(filepath.Base(dir), func(t *testing.T) { checkDesign(t, dir) })
	}
}

func checkDesign(t *testing.T, dir string) {
	var (
		petsets []*api.PetSet
		pps     = map[string]*api.PlacementPolicy{}
		cms     = map[string]*core.ConfigMap{}
		secrets = map[string]*core.Secret{}
		svcs    = map[string]*core.Service{}
	)
	for _, d := range readDesignDocs(t, dir) {
		switch d.kind {
		case "PetSet":
			o := &api.PetSet{}
			must(t, d.file, yaml.UnmarshalStrict(d.raw, o))
			petsets = append(petsets, o)
		case "PlacementPolicy":
			o := &api.PlacementPolicy{}
			must(t, d.file, yaml.UnmarshalStrict(d.raw, o))
			pps[o.Name] = o
		case "FailoverGroup":
			o := &api.FailoverGroup{}
			must(t, d.file, yaml.UnmarshalStrict(d.raw, o))
		case "ConfigMap":
			o := &core.ConfigMap{}
			must(t, d.file, yaml.UnmarshalStrict(d.raw, o))
			cms[o.Name] = o
		case "Secret":
			o := &core.Secret{}
			must(t, d.file, yaml.UnmarshalStrict(d.raw, o))
			secrets[o.Name] = o
		case "Service":
			o := &core.Service{}
			must(t, d.file, yaml.UnmarshalStrict(d.raw, o))
			svcs[o.Name] = o
		case "Namespace":
			must(t, d.file, yaml.UnmarshalStrict(d.raw, &core.Namespace{}))
		default:
			t.Errorf("%s: kind %s is not one the design tests know how to check", d.file, d.kind)
		}
		if strings.Contains(string(d.raw), "\u2014") {
			t.Errorf("%s contains an em-dash", d.file)
		}
	}
	if len(pps) == 0 || len(petsets) == 0 {
		t.Fatalf("%s needs a PlacementPolicy and at least one PetSet", dir)
	}
	for name, pp := range pps {
		cs := pp.Spec.ClusterSpreadConstraint
		if cs == nil || cs.FailoverPolicy == nil {
			t.Fatalf("PlacementPolicy %s must carry a failoverPolicy", name)
		}
		if err := cs.Validate(); err != nil {
			t.Fatalf("PlacementPolicy %s: %v", name, err)
		}
		if cs.FailoverPolicy.Mode == api.FailoverModeTwoDC {
			arb := 0
			for _, r := range cs.DistributionRules {
				if r.Role == api.DCRoleArbiter || r.Role == api.DCRoleWitness {
					arb++
				}
			}
			if arb == 0 {
				t.Errorf("PlacementPolicy %s: TwoDC without a third vote (Arbiter or Witness)", name)
			}
		}
	}

	w := &PetSetCustomWebhook{DefaultClient: designPPClient{pps: pps}}
	for _, ps := range petsets {
		ps := ps.DeepCopy()
		if err := w.Default(context.TODO(), ps); err != nil {
			t.Fatal(err)
		}
		if _, err := w.ValidateCreate(context.TODO(), ps); err != nil {
			t.Errorf("PetSet %s fails the webhook: %v", ps.Name, err)
		}
		if !ps.Spec.Distributed {
			t.Errorf("PetSet %s must be distributed to span two clusters", ps.Name)
		}
		if ps.Spec.PodManagementPolicy != "Parallel" {
			t.Errorf("PetSet %s: a surviving DC must be able to recreate its pods while the other DC is down; podManagementPolicy must be Parallel, got %q", ps.Name, ps.Spec.PodManagementPolicy)
		}
		if ps.Spec.PodPlacementPolicy == nil || pps[ps.Spec.PodPlacementPolicy.Name] == nil {
			t.Errorf("PetSet %s does not point at a PlacementPolicy of the design", ps.Name)
		}
		svc := svcs[ps.Spec.ServiceName]
		if svc == nil || svc.Spec.ClusterIP != core.ClusterIPNone {
			t.Errorf("PetSet %s: serviceName %q must be a headless Service in the support manifests", ps.Name, ps.Spec.ServiceName)
		}
		for k, v := range ps.Spec.Selector.MatchLabels {
			if ps.Spec.Template.Labels[k] != v {
				t.Errorf("PetSet %s: selector label %s=%s is not on the template", ps.Name, k, v)
			}
		}
		spec := ps.Spec.Template.Spec
		for _, v := range spec.Volumes {
			switch {
			case v.ConfigMap != nil:
				cm := cms[v.ConfigMap.Name]
				if cm == nil {
					t.Errorf("volume %s: ConfigMap %s is not delivered by the design", v.Name, v.ConfigMap.Name)
					continue
				}
				for _, it := range v.ConfigMap.Items {
					if _, ok := cm.Data[it.Key]; !ok {
						t.Errorf("volume %s: key %s not in ConfigMap %s", v.Name, it.Key, cm.Name)
					}
				}
			case v.Secret != nil:
				if secrets[v.Secret.SecretName] == nil {
					t.Errorf("volume %s: Secret %s is not delivered by the design", v.Name, v.Secret.SecretName)
				}
			}
		}
		mounts := map[string]bool{}
		for _, c := range spec.Containers {
			if strings.HasSuffix(c.Image, ":latest") || !strings.Contains(c.Image, ":") {
				t.Errorf("container %s: image %q must be pinned to a tag", c.Name, c.Image)
			}
			for _, m := range c.VolumeMounts {
				mounts[m.Name] = true
			}
			for _, e := range c.Env {
				if r := e.ValueFrom; r != nil && r.SecretKeyRef != nil {
					s := secrets[r.SecretKeyRef.Name]
					if s == nil || (s.StringData[r.SecretKeyRef.Key] == "" && len(s.Data[r.SecretKeyRef.Key]) == 0) {
						t.Errorf("env %s: Secret %s key %s is not delivered", e.Name, r.SecretKeyRef.Name, r.SecretKeyRef.Key)
					}
				}
				if r := e.ValueFrom; r != nil && r.ConfigMapKeyRef != nil {
					cm := cms[r.ConfigMapKeyRef.Name]
					if cm == nil {
						t.Errorf("env %s: ConfigMap %s is not delivered", e.Name, r.ConfigMapKeyRef.Name)
					} else if _, ok := cm.Data[r.ConfigMapKeyRef.Key]; !ok {
						t.Errorf("env %s: key %s not in ConfigMap %s", e.Name, r.ConfigMapKeyRef.Key, cm.Name)
					}
				}
			}
		}
		for _, v := range spec.Volumes {
			if !mounts[v.Name] {
				t.Errorf("volume %s is not mounted by any container", v.Name)
			}
		}
		for _, c := range spec.Containers {
			for _, m := range c.VolumeMounts {
				found := false
				for _, v := range spec.Volumes {
					found = found || v.Name == m.Name
				}
				for _, p := range ps.Spec.VolumeClaimTemplates {
					found = found || p.Name == m.Name
				}
				if !found {
					t.Errorf("container %s mounts %s, which is neither a volume nor a claim template", c.Name, m.Name)
				}
			}
		}
	}
}

func must(t *testing.T, file string, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("%s: %v", file, err)
	}
}

var embedRe = regexp.MustCompile("(?s)<!-- manifest: ([^ ]+) -->\n```yaml\n(.*?)\n```")

// Each design document must embed its placement and PetSet manifests (00-* and 20-*)
// exactly as they are on disk. The supporting files carry the pod scripts and are linked
// instead, because the scripts are long; the test above still checks them.
func TestDesignDocsEmbedTheManifests(t *testing.T) {
	dirs, _ := filepath.Glob(filepath.Join(designDir, "manifests", "*"))
	for _, dir := range dirs {
		name := filepath.Base(dir)
		doc, err := os.ReadFile(filepath.Join(designDir, name+".md"))
		if err != nil {
			t.Errorf("design/%s.md is missing: %v", name, err)
			continue
		}
		embedded := map[string]string{}
		for _, m := range embedRe.FindAllStringSubmatch(string(doc), -1) {
			embedded[m[1]] = m[2]
		}
		files, _ := filepath.Glob(filepath.Join(dir, "*.yaml"))
		for _, f := range files {
			base := filepath.Base(f)
			rel := name + "/" + base
			want := strings.HasPrefix(base, "00-") || strings.HasPrefix(base, "20-")
			got, ok := embedded[rel]
			if want && !ok {
				t.Errorf("design/%s.md does not embed %s", name, rel)
				continue
			}
			if !want && !strings.Contains(string(doc), "manifests/"+rel) {
				t.Errorf("design/%s.md neither embeds nor links %s", name, rel)
			}
			if ok {
				data, _ := os.ReadFile(f)
				if strings.TrimRight(string(data), "\n") != got {
					t.Errorf("design/%s.md: the embedded %s differs from the file", name, rel)
				}
			}
		}
		for rel := range embedded {
			if _, err := os.Stat(filepath.Join(designDir, "manifests", rel)); err != nil {
				t.Errorf("design/%s.md embeds %s, which does not exist", name, rel)
			}
		}
		if strings.Contains(string(doc), "\u2014") {
			t.Errorf("design/%s.md contains an em-dash", name)
		}
		for _, ph := range []string{"@@RESULTS@@", "@@VERIFIED@@", "@@COMPARISON@@", "@@EMBED"} {
			if strings.Contains(string(doc), ph) {
				t.Errorf("design/%s.md still contains the placeholder %s: fill in the measured results", name, ph)
			}
		}
	}
	_ = fmt.Sprint
}
