#!/usr/bin/env bash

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

# Shared helpers for the DC/DR reference architecture tests (hack/dcdr/).
# Source this file; it sets no shell options of its own.

DCDR_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
export DCDR_STATE=${DCDR_STATE:-$HOME/petset-dcdr-state}
export KUBECONFIG=${DCDR_KUBECONFIG:-$DCDR_STATE/kubeconfig}
export PATH=${DCDR_TOOLS:-$HOME/petset-dcdr-tools}:$PATH
# DCDR_PREFIX names every cluster and container of one test bed: petset (the manual bed) or petset-e2e
# (hack/e2e-arch.sh), so the two never touch each other's clusters.
PREFIX=${DCDR_PREFIX:-petset}
mkdir -p "$DCDR_STATE"

HUB=$PREFIX-hub
DCA=$PREFIX-dc-a
DCB=$PREFIX-dc-b
DNS_NAME=$PREFIX-slice-dns
# ManagedCluster names (the names the PlacementPolicies use).
MC_A=dc-a
MC_B=dc-b
MC_W=dc-w # the hub cluster registered as a third location (witness), when needed

KIND_NODE_IMAGE=${KIND_NODE_IMAGE:-kindest/node:v1.35.0}
OCM_BUNDLE_VERSION=${OCM_BUNDLE_VERSION:-1.4.0}

hubk() { kubectl --context "kind-$HUB" "$@"; }
ak() { kubectl --context "kind-$DCA" "$@"; }
bk() { kubectl --context "kind-$DCB" "$@"; }
# dck <a|b|w> kubectl args: kubectl against one data center.
dck() {
    local d=$1
    shift
    case $d in
        a) ak "$@" ;;
        b) bk "$@" ;;
        w) hubk "$@" ;;
    esac
}
log() { printf '\n=== [%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
note() { printf '  %s\n' "$*"; }

node_ip() { docker inspect -f '{{(index .NetworkSettings.Networks "kind").IPAddress}}' "$1-control-plane"; }

# wait_for <seconds> <description> <command...>: poll until the command succeeds.
wait_for() {
    local t=$1 d=$2
    shift 2
    local end=$((SECONDS + t))
    while ! "$@" >/dev/null 2>&1; do
        if ((SECONDS > end)); then
            echo "TIMEOUT waiting for: $d" >&2
            return 1
        fi
        sleep 3
    done
}

# apply_ns_work <dc a|b|w> <manifest-file>: wrap a multi-document YAML in a ManifestWork
# for one Member (the supporting objects: Namespace, Services, ConfigMaps, Secrets).
# Usage: mwork <name> <managed-cluster> <file>
mwork() {
    local name=$1 mc=$2 file=$3
    python3 -I - "$name" "$mc" "$file" <<'PY' | hubk apply -f - >/dev/null
import sys, yaml, json
name, mc, path = sys.argv[1:4]
docs = [d for d in yaml.safe_load_all(open(path)) if d]
mw = {"apiVersion": "work.open-cluster-management.io/v1", "kind": "ManifestWork",
      "metadata": {"name": name, "namespace": mc},
      "spec": {"workload": {"manifests": docs},
               "deleteOption": {"propagationPolicy": "Foreground"}}}
print(json.dumps(mw))
PY
}
