#!/usr/bin/env python3
# Copyright AppsCode Inc. and Contributors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Runs the pods of a design's PetSet under plain Docker (the REHEARSAL harness).

It reads the design manifests (design/manifests/NN-name/*.yaml) and starts, for every
ordinal of the PetSet, one container with the pod's image, command, args, env, config
and secret files and claim volumes, on a Docker network, with the pod's per-pod DNS name
<pod>.<serviceName>.<ns>.svc.slice.local as a network alias. The data center of an ordinal
comes from the PlacementPolicy, so "stop a DC" stops exactly the pods that cluster would hold.

It is NOT Kubernetes, OCM or PetSet: there is no scheduler, kubelet, Service, probe loop or
ManifestWork. It exists to run the design's own pod scripts against the real database image
and to measure data loss and divergence. Run it with `python3 -I`.

  pod2docker.py up      <net> <manifest-dir>     create network, config dirs, volumes, containers
  pod2docker.py stop-dc <net> <manifest-dir> <dc>
  pod2docker.py start-dc <net> <manifest-dir> <dc>
  pod2docker.py ready   <net> <manifest-dir> [dc]   run each pod's readiness exec probe
  pod2docker.py down    <net> <manifest-dir>
  pod2docker.py pods    <net> <manifest-dir>       print "pod dc"
"""
import glob, json, os, subprocess, sys
import yaml

STATE = os.path.expanduser(os.environ.get("DCDR_STATE", "~/petset-dcdr-state")) + "/rehearse"


def sh(*a, check=True, capture=False):
    r = subprocess.run(list(a), check=check, text=True, stdout=subprocess.PIPE if capture else None)
    return r.stdout if capture else None


def load(d):
    docs = []
    for f in sorted(glob.glob(d + "/*.yaml")):
        docs += [x for x in yaml.safe_load_all(open(f)) if x]
    return docs


def model(d):
    docs = load(d)
    ps = [x for x in docs if x["kind"] == "PetSet"][0]
    pp = [x for x in docs if x["kind"] == "PlacementPolicy"][0]
    dcs = {}
    for r in pp["spec"]["clusterSpreadConstraint"]["distributionRules"]:
        for i in r.get("replicaIndices", []):
            dcs[i] = r["clusterName"]
    return docs, ps, dcs


def pods(ps, dcs):
    n = ps["spec"]["replicas"]
    return [("%s-%d" % (ps["metadata"]["name"], i), dcs[i], i) for i in range(n)]


def cname(net, pod):
    return "%s-%s" % (net, pod)


def render_config(net, docs, dc):
    """Write ConfigMaps and Secrets as files, per data center (each Member has its own copy)."""
    root = "%s/%s/%s" % (STATE, net, dc)
    for o in docs:
        if o["kind"] not in ("ConfigMap", "Secret"):
            continue
        p = "%s/%s/%s" % (root, o["kind"], o["metadata"]["name"])
        os.makedirs(p, exist_ok=True)
        data = dict(o.get("data") or {})
        data.update(o.get("stringData") or {})
        for k, v in data.items():
            fp = p + "/" + k
            open(fp, "w").write(v)
            os.chmod(fp, 0o755)
    return root


def lookup(docs, kind, name, key):
    for o in docs:
        if o["kind"] == kind and o["metadata"]["name"] == name:
            d = dict(o.get("data") or {})
            d.update(o.get("stringData") or {})
            return d[key]
    raise KeyError((kind, name, key))


def run_pod(net, docs, ps, pod, dc, idx):
    spec = ps["spec"]["template"]["spec"]
    c = spec["containers"][0]
    ns = ps["metadata"]["namespace"]
    svc = ps["spec"]["serviceName"]
    root = render_config(net, docs, dc)
    cmd = ["docker", "run", "-d", "--name", cname(net, pod), "--hostname", pod, "--network", net,
           "--network-alias", "%s.%s.%s.svc.slice.local" % (pod, svc, ns), "--restart", "unless-stopped",
           "--label", "petset-rehearse=" + net, "--label", "dc=" + dc, "--label", "pod=" + pod]
    for e in c.get("env", []):
        if "value" in e:
            v = e["value"]
        else:
            vf = e["valueFrom"]
            if "fieldRef" in vf:
                v = {"metadata.name": pod, "metadata.namespace": ns}[vf["fieldRef"]["fieldPath"]]
            elif "secretKeyRef" in vf:
                r = vf["secretKeyRef"]; v = lookup(docs, "Secret", r["name"], r["key"])
            else:
                r = vf["configMapKeyRef"]; v = lookup(docs, "ConfigMap", r["name"], r["key"])
        cmd += ["-e", "%s=%s" % (e["name"], v)]
    vols = {v["name"]: v for v in spec.get("volumes", [])}
    for m in c.get("volumeMounts", []):
        name = m["name"]
        if name in vols:
            v = vols[name]
            if "configMap" in v or "secret" in v:
                kind, ref = ("ConfigMap", v["configMap"]) if "configMap" in v else ("Secret", v["secret"])
                nm = ref.get("name") or ref.get("secretName")
                src = "%s/%s/%s" % (root, kind, nm)
                if ref.get("items"):  # only the listed keys, at their paths
                    d = "%s/%s-%s-%s" % (root, "proj", pod, name)
                    os.makedirs(d, exist_ok=True)
                    for it in ref["items"]:
                        sh("cp", "%s/%s" % (src, it["key"]), "%s/%s" % (d, it["path"]))
                    src = d
                cmd += ["-v", "%s:%s:ro" % (src, m["mountPath"])]
            elif "emptyDir" in v:
                cmd += ["-v", m["mountPath"]]
        else:  # a volumeClaimTemplate
            vol = "%s-%s" % (cname(net, pod), name)
            sh("docker", "volume", "create", "--label", "petset-rehearse=" + net, vol, capture=True)
            cmd += ["-v", "%s:%s" % (vol, m["mountPath"])]
    command = c.get("command", [])
    args = c.get("args", [])
    if command:
        cmd += ["--entrypoint", command[0], c["image"]] + command[1:] + args
    else:
        cmd += [c["image"]] + args
    sh(*cmd, capture=True)


def main():
    op, net, d = sys.argv[1:4]
    docs, ps, dcs = model(d)
    plist = pods(ps, dcs)
    if op == "up":
        sh("docker", "network", "create", "--label", "petset-rehearse=" + net, net, check=False, capture=True)
        for pod, dc, i in plist:
            run_pod(net, docs, ps, pod, dc, i)
    elif op in ("stop-dc", "start-dc"):
        dc = sys.argv[4]
        for pod, pdc, i in plist:
            if pdc == dc:
                sh("docker", "kill" if op == "stop-dc" else "start", cname(net, pod), capture=True)
    elif op == "ready":
        want = sys.argv[4] if len(sys.argv) > 4 else None
        probe = ps["spec"]["template"]["spec"]["containers"][0]["readinessProbe"]["exec"]["command"]
        for pod, dc, i in plist:
            if want and dc != want:
                continue
            r = subprocess.run(["docker", "exec", cname(net, pod)] + probe, capture_output=True)
            print(pod, "Ready" if r.returncode == 0 else "NotReady")
    elif op == "pods":
        for pod, dc, i in plist:
            print(pod, dc)
    elif op == "down":
        for pod, dc, i in plist:
            sh("docker", "rm", "-f", "-v", cname(net, pod), check=False, capture=True)
        for v in sh("docker", "volume", "ls", "-q", "--filter", "label=petset-rehearse=" + net, capture=True).split():
            sh("docker", "volume", "rm", "-f", v, check=False, capture=True)
        sh("docker", "network", "rm", net, check=False, capture=True)
        sh("rm", "-rf", "%s/%s" % (STATE, net))


main()
