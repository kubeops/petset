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

# Builds the DC/DR test bed: three kind clusters (names prefixed with $DCDR_PREFIX, default petset):
#   <prefix>-hub    OCM hub (cluster-manager) + the petset controller built from this tree.
#                 Also registered as Member dc-w (the third location) when WITNESS=1.
#   <prefix>-dc-a   Member dc-a   (klusterlet)
#   <prefix>-dc-b   Member dc-b   (klusterlet)
#
# REAL: kind, OCM (clusteradm, cluster-manager + klusterlets), the petset controller and
# its webhooks (built from this tree), the work agents.
# PLAYED (stand-ins for what a production site supplies, none of it PetSet's job):
#   - the cross-cluster pod network: static routes between the node containers
#     (production: KubeSlice, Submariner, Cilium ClusterMesh or a routed pod network);
#   - cross-cluster pod DNS: one dnsmasq container that hack/dcdr/slice-dns.sh keeps
#     in step with the pods of every cluster, and a CoreDNS forward for slice.local
#     (production: the slice or mesh DNS).
#
# Usage: setup.sh            create everything
#        setup.sh delete     delete the clusters and the DNS container
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

if [[ ${1:-} == delete ]]; then
    for c in $HUB $DCA $DCB; do kind delete cluster --name "$c" || true; done
    docker rm -f "$DNS_NAME" >/dev/null 2>&1 || true
    rm -f "$DCDR_KUBECONFIG" 2>/dev/null || true
    exit 0
fi

WITNESS=${WITNESS:-1}
IMG=petset-dcdr:test

create_cluster() { # name podSubnet svcSubnet
    if kind get clusters | grep -qx "$1"; then return; fi
    cat <<EOT | kind create cluster --name "$1" --image "$KIND_NODE_IMAGE" --config - --wait 120s
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
networking:
  podSubnet: "$2"
  serviceSubnet: "$3"
EOT
}

log "kind clusters"
create_cluster $HUB 10.241.0.0/16 10.91.0.0/16
create_cluster $DCA 10.242.0.0/16 10.92.0.0/16
create_cluster $DCB 10.243.0.0/16 10.93.0.0/16
# kind writes the merged kubeconfig to $KUBECONFIG (set by lib.sh)
for c in $HUB $DCA $DCB; do kind export kubeconfig --name $c; done

log "cross-cluster pod routes (played: production uses a slice or mesh)"
declare -A SUBNET=([$HUB]=10.241.0.0/16 [$DCA]=10.242.0.0/16 [$DCB]=10.243.0.0/16)
for from in $HUB $DCA $DCB; do
    for to in $HUB $DCA $DCB; do
        [[ $from == "$to" ]] && continue
        docker exec "$from-control-plane" ip route replace "${SUBNET[$to]}" via "$(node_ip $to)"
    done
done

log "slice DNS container (played)"
if ! docker image inspect petset-slice-dns:test >/dev/null 2>&1; then
    printf 'FROM alpine:3.22\nRUN apk add --no-cache dnsmasq\n' | docker build -q -t petset-slice-dns:test -
fi
if ! docker inspect "$DNS_NAME" >/dev/null 2>&1; then
    : >"$DCDR_STATE/dns-hosts"
    docker run -d --name "$DNS_NAME" --network kind --restart unless-stopped \
        -v "$DCDR_STATE/dns-hosts:/dns-hosts" petset-slice-dns:test \
        dnsmasq -k --no-resolv --no-hosts --addn-hosts=/dns-hosts --local=/slice.local/ --log-facility=-
fi
DNS_IP=$(docker inspect -f '{{(index .NetworkSettings.Networks "kind").IPAddress}}' "$DNS_NAME")
echo "$DNS_IP" >"$DCDR_STATE/dns-ip"
for c in $HUB $DCA $DCB; do
    kubectl --context "kind-$c" -n kube-system get cm coredns -o json | python3 -I -c '
import sys, json
cm = json.load(sys.stdin); ip = sys.argv[1]
cf = cm["data"]["Corefile"]
blk = "slice.local:53 {\n    errors\n    cache 2\n    forward . %s\n}\n" % ip
if "slice.local:53" in cf:
    import re; cf = re.sub(r"slice\.local:53 \{.*?\n\}\n", blk, cf, flags=re.S)
else:
    cf = cf + "\n" + blk
cm["data"]["Corefile"] = cf
for k in ("metadata",): cm[k] = {"name": "coredns", "namespace": "kube-system"}
print(json.dumps(cm))' "$DNS_IP" | kubectl --context "kind-$c" apply -f - >/dev/null
done

log "OCM hub on $HUB"
if ! hubk get crd managedclusters.cluster.open-cluster-management.io >/dev/null 2>&1; then
    clusteradm init --context "kind-$HUB" --bundle-version "$OCM_BUNDLE_VERSION" --wait 2>&1 | tail -3
fi
JOIN=$(clusteradm get token --context "kind-$HUB" | grep -o 'clusteradm join.*' | head -1)
TOKEN=$(echo "$JOIN" | sed -E 's/.*--hub-token ([^ ]+).*/\1/')
APISERVER=$(echo "$JOIN" | sed -E 's/.*--hub-apiserver ([^ ]+).*/\1/')

join() { # kind-cluster mc-name
    if hubk get managedcluster "$2" >/dev/null 2>&1; then return; fi
    clusteradm join --context "kind-$1" --hub-token "$TOKEN" --hub-apiserver "$APISERVER" \
        --cluster-name "$2" --bundle-version "$OCM_BUNDLE_VERSION" --force-internal-endpoint-lookup --wait 2>&1 | tail -2 || true
}
log "join Members"
join $DCA $MC_A &
join $DCB $MC_B &
[[ $WITNESS == 1 ]] && { join $HUB $MC_W & }
wait
log "accept"
for mc in $MC_A $MC_B $([[ $WITNESS == 1 ]] && echo $MC_W); do
    wait_for 120 "csr for $mc" bash -c "kubectl --context kind-$HUB get csr -l open-cluster-management.io/cluster-name=$mc | grep -q Pending"
    clusteradm accept --context "kind-$HUB" --clusters "$mc" --wait 2>&1 | tail -1
done
for mc in $MC_A $MC_B $([[ $WITNESS == 1 ]] && echo $MC_W); do
    wait_for 180 "$mc available" bash -c "kubectl --context kind-$HUB get managedcluster $mc -o jsonpath='{.status.conditions[?(@.type==\"ManagedClusterConditionAvailable\")].status}' | grep -q True"
done
hubk get managedclusters

log "petset controller (built from this tree)"
(cd "$DCDR_ROOT" && CGO_ENABLED=0 go build -mod=vendor -o "$DCDR_STATE/petset" ./cmd/petset)
printf 'FROM scratch\nCOPY petset /petset\nENTRYPOINT ["/petset"]\n' >"$DCDR_STATE/Dockerfile"
docker build -q -t $IMG -f "$DCDR_STATE/Dockerfile" "$DCDR_STATE" >/dev/null
kind load docker-image $IMG --name $HUB
hubk apply --server-side --force-conflicts -f "$DCDR_ROOT/crds/apps.k8s.appscode.com_petsets.yaml" -f "$DCDR_ROOT/crds/apps.k8s.appscode.com_placementpolicies.yaml" -f "$DCDR_ROOT/crds/apps.k8s.appscode.com_failovergroups.yaml" >/dev/null
"$(dirname "${BASH_SOURCE[0]}")/deploy-petset.sh"
log "setup done"
