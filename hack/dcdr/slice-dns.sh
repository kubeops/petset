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

# PLAYED component: stands in for the slice or mesh DNS of a production site.
# Publishes every pod of the namespace (all three clusters) as
#   <pod>.<subdomain>.<ns>.svc.slice.local -> pod IP
# into the one dnsmasq container that every cluster's CoreDNS forwards slice.local to.
# Pod names are unique across the data centers (the PetSet ordinals are), so a flat
# name works. Usage: slice-dns.sh <namespace>   (loops until killed; ONCE=1 runs once)
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
ns=${1:?namespace}
sync_once() {
    local out=""
    for c in $HUB $DCA $DCB; do
        out+=$(kubectl --context "kind-$c" -n "$ns" get pods -o json 2>/dev/null | python3 -I -c '
import sys, json
ns = sys.argv[1]
for p in json.load(sys.stdin).get("items", []):
    ip = p.get("status", {}).get("podIP"); sub = p["spec"].get("subdomain")
    if ip and sub and not p["spec"].get("hostNetwork"):
        print("%s %s.%s.%s.svc.slice.local" % (ip, p["metadata"]["name"], sub, ns))' "$ns")$'\n'
    done
    out=$(printf '%s' "$out" | sort -u)
    if [[ "$out" != "$(cat "$DCDR_STATE/dns-hosts" 2>/dev/null)" ]]; then
        printf '%s\n' "$out" >"$DCDR_STATE/dns-hosts"
        docker kill -s HUP petset-slice-dns >/dev/null
    fi
}
if [[ ${ONCE:-} == 1 ]]; then
    sync_once
    exit 0
fi
while true; do
    sync_once
    sleep 3
done
