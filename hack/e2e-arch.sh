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

# Runs one (or all) of the DC/DR reference architectures of design/ end to end on real kind
# clusters and ASSERTS what the documents claim. Called by .github/workflows/e2e-arch.yml.
#
# Per case it builds the test bed from scratch (hack/dcdr/setup.sh: three kind clusters named
# petset-e2e-hub, petset-e2e-dc-a, petset-e2e-dc-b, real OCM, the petset controller and
# webhooks built from THIS checkout), deploys the manifests of design/manifests/NN-name,
# runs hack/dcdr/k8s/NN-name.sh and checks:
#   - placement by ordinal (each Member runs exactly the pods its PlacementPolicy names),
#   - replication working (the standby side receives what the primary acknowledged),
#   - a planned switchover loses nothing and ends with one writer,
#   - loss of a whole data center (docker kill of its node): the survivors take over, and the
#     acknowledged writes lost stay within what the document states (the un-replicated tail
#     for the asynchronous designs, none for MongoDB w:majority and Cassandra EACH_QUORUM),
#   - no second writable primary at every checkpoint where the design claims one,
#   - failback and identical data on every member at the end.
#
# REAL: kind, OCM (clusteradm, cluster-manager and klusterlets), the petset controller and
# its webhooks, the design's manifests and pod scripts, the database images.
# PLAYED by the test (production has a real component for each; each case says which in the
# job summary): the failover controller (marker writes, promotion, fencing), the database
# operator or agent steps the document assigns to one, the cross-cluster pod network and DNS,
# the client, and the third location (the hub cluster doubles as dc-w).
#
# Usage:
#   hack/e2e-arch.sh postgresql|mysql|kafka|mongodb|cassandra|all
#   KEEP=1 hack/e2e-arch.sh kafka      # leave the clusters for inspection (delete them yourself)
#
# Environment:
#   E2E_OUT        where logs and summaries go (default $TMPDIR/petset-e2e-arch, outside the checkout so
#                  that make lint and make check-license never see them)
#   CASE_TIMEOUT   seconds for one case's test script (default 3600)
#   SETUP_TIMEOUT  seconds for building one test bed (default 1500)
#   E2E_ALLOW_SMALL=1  run on a host below the 12 GiB memory floor (it will probably be OOM-killed)
#
# The clusters are always named petset-e2e-*; nothing else is ever touched, and they are always
# deleted on exit (success, failure, timeout or interrupt) unless KEEP=1.

set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
CASES=(postgresql mysql kafka mongodb cassandra)
declare -A SCRIPT=([postgresql]=01-postgresql [mysql]=02-mysql [kafka]=03-kafka [mongodb]=04-mongodb [cassandra]=05-cassandra)

export DCDR_PREFIX=petset-e2e
export DCDR_NO_UNDEPLOY=1 # the clusters are deleted below; the pods must survive the case script until their logs are collected
E2E_OUT=${E2E_OUT:-${TMPDIR:-/tmp}/petset-e2e-arch}
CASE_TIMEOUT=${CASE_TIMEOUT:-3600}
SETUP_TIMEOUT=${SETUP_TIMEOUT:-1500}
KEEP=${KEEP:-}
export PATH=${DCDR_TOOLS:-$HOME/petset-dcdr-tools}:$PATH

usage() {
    echo "usage: $0 {$(
        IFS='|'
        echo "${CASES[*]}"
    )|all}" >&2
    exit 2
}
log() { printf '\n=== [%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

[[ $# -eq 1 ]] || usage
WANT=$1
if [[ $WANT == all ]]; then
    RUN=("${CASES[@]}")
elif [[ -n ${SCRIPT[$WANT]:-} ]]; then
    RUN=("$WANT")
else
    usage
fi

preflight() {
    local missing=() c
    for c in docker kind kubectl clusteradm go python3 openssl curl timeout; do
        command -v "$c" >/dev/null 2>&1 || missing+=("$c")
    done
    if ((${#missing[@]})); then
        echo "missing tools: ${missing[*]} (versions pinned by .github/workflows/e2e-arch.yml)" >&2
        exit 1
    fi
    docker info >/dev/null 2>&1 || {
        echo "the docker daemon is not reachable" >&2
        exit 1
    }
    python3 -I -c 'import yaml' 2>/dev/null || {
        echo "python3 needs PyYAML (apt-get install python3-yaml)" >&2
        exit 1
    }
    # Three kind nodes plus the klusterlets and the database pods: each kind node needs several
    # inotify instances, and the default of 128 on a GitHub runner runs out on the second cluster.
    local inst watch
    inst=$(cat /proc/sys/fs/inotify/max_user_instances 2>/dev/null || echo 0)
    watch=$(cat /proc/sys/fs/inotify/max_user_watches 2>/dev/null || echo 0)
    if ((inst < 512)); then
        echo "fs.inotify.max_user_instances is $inst, need 512 or more (sudo sysctl fs.inotify.max_user_instances=512)" >&2
        exit 1
    fi
    if ((watch < 65536)); then
        echo "fs.inotify.max_user_watches is $watch, need 65536 or more (the workflow sets 524288) (sudo sysctl fs.inotify.max_user_watches=524288)" >&2
        exit 1
    fi
    # the assertions themselves must be able to fail before their verdict means anything
    "$ROOT/hack/dcdr/k8s/klib-selftest.sh" >/dev/null || {
        echo "hack/dcdr/k8s/klib-selftest.sh failed: the assertion helpers are broken" >&2
        exit 1
    }
    # the MirrorMaker 2 launcher of the kafka case must refuse an empty marker and restrict itself to its own target cluster
    if [[ " ${RUN[*]} " == *" kafka "* ]]; then
        "$ROOT/hack/dcdr/k8s/mm2-entry-selftest.sh" >/dev/null || {
            echo "hack/dcdr/k8s/mm2-entry-selftest.sh failed: the mm2 launcher of design/manifests/03-kafka is broken" >&2
            exit 1
        }
    fi
    local mem_kb free_gb
    mem_kb=$(awk '/MemTotal/{print $2}' /proc/meminfo)
    if ((mem_kb < 12 * 1024 * 1024)) && [[ -z ${E2E_ALLOW_SMALL:-} ]]; then
        echo "only $((mem_kb / 1024 / 1024)) GiB of memory; three kind clusters and the database pods need 12 GiB or more (GitHub's public ubuntu-24.04 runner has 16)" >&2
        exit 1
    fi
    free_gb=$(df -BG --output=avail "$(docker info -f '{{.DockerRootDir}}' 2>/dev/null || echo /)" 2>/dev/null | tail -1 | tr -dc 0-9)
    if ((${free_gb:-0} < 15)); then
        echo "only ${free_gb:-0} GiB free under the docker root, need 15 or more (images of three nodes and the database)" >&2
        exit 1
    fi
}

# kind clusters of this bed (never anything else)
clusters() { printf '%s\n' "$DCDR_PREFIX-hub" "$DCDR_PREFIX-dc-a" "$DCDR_PREFIX-dc-b"; }

teardown() {
    local c
    for c in $(clusters); do kind delete cluster --name "$c" >/dev/null 2>&1 || true; done
    docker rm -f "$DCDR_PREFIX-slice-dns" >/dev/null 2>&1 || true
}

# diagnostics of a failed case: everything a reader needs to see why, before the clusters go
collect_diag() {
    local d=$1 c ctx
    mkdir -p "$d"
    for c in $(clusters); do
        ctx=kind-$c
        {
            kubectl --context "$ctx" get nodes -o wide
            kubectl --context "$ctx" get pods -A -o wide
            kubectl --context "$ctx" get events -A --sort-by=.lastTimestamp
            kubectl --context "$ctx" -n demo describe pods
            kubectl --context "$ctx" -n demo get pvc,svc,endpoints
        } >"$d/$c.state.txt" 2>&1 || true
        local p
        for p in $(kubectl --context "$ctx" -n demo get pods -o name 2>/dev/null); do
            kubectl --context "$ctx" -n demo logs "$p" --all-containers --tail=400 >"$d/$c.${p#pod/}.log" 2>&1 || true
            kubectl --context "$ctx" -n demo logs "$p" --all-containers --previous --tail=200 >"$d/$c.${p#pod/}.previous.log" 2>&1 || true
        done
        docker logs --tail 200 "$c-control-plane" >"$d/$c.node.log" 2>&1 || true
    done
    kubectl --context "kind-$DCDR_PREFIX-hub" -n petset-system logs deploy/petset --tail=2000 >"$d/petset-controller.log" 2>&1 || true
    kubectl --context "kind-$DCDR_PREFIX-hub" get petset,placementpolicy,failovergroup,manifestwork -A -o yaml >"$d/hub-objects.yaml" 2>&1 || true
    kubectl --context "kind-$DCDR_PREFIX-hub" get managedclusters,pods -A >"$d/hub-ocm.txt" 2>&1 || true
}

# sample memory and disk every 20 s into resources.log, to show what a case really needs
sampler() {
    while true; do
        printf '%s %s | %s\n' "$(date +%H:%M:%S)" "$(free -m | awk '/Mem:/{print "mem_used_mb="$3" avail_mb="$7}')" "$(df -m / | awk 'NR==2{print "root_used_mb="$3" avail_mb="$4}')"
        sleep 20
    done
}

SAMPLER_PID=
CURRENT=
cleanup() {
    local rc=$?
    [[ -n $SAMPLER_PID ]] && kill "$SAMPLER_PID" 2>/dev/null || true
    if [[ -z $KEEP ]]; then
        teardown
    else
        echo "KEEP set: clusters left running; delete them with: kind delete cluster --name <name> for $(clusters | tr '\n' ' ')"
    fi
    exit $rc
}
trap cleanup EXIT
trap 'exit 130' INT TERM

preflight

declare -A RC DUR
OVERALL=0
for name in "${RUN[@]}"; do
    CURRENT=$name
    out=$E2E_OUT/$name
    rm -rf "$out"
    mkdir -p "$out"
    export DCDR_STATE=$out/state
    export KUBECONFIG=$DCDR_STATE/kubeconfig # the file setup.sh writes the three clusters to; the user's own kubeconfig is never touched
    mkdir -p "$DCDR_STATE"
    start=$SECONDS
    rc=0
    teardown # a clean slate: only the petset-e2e-* clusters of an earlier, interrupted run
    sampler >"$out/resources.log" &
    SAMPLER_PID=$!

    log "$name: build the test bed (kind x3, OCM, petset from this checkout)"
    timeout --kill-after=60 "$SETUP_TIMEOUT" "$ROOT/hack/dcdr/setup.sh" 2>&1 | tee "$out/setup.log" || rc=${PIPESTATUS[0]}
    if [[ $rc -ne 0 ]]; then
        echo "FAIL: the test bed did not come up (exit $rc)" | tee -a "$out/case.log"
    else
        log "$name: run hack/dcdr/k8s/${SCRIPT[$name]}.sh (timeout ${CASE_TIMEOUT}s)"
        timeout --kill-after=120 "$CASE_TIMEOUT" "$ROOT/hack/dcdr/k8s/${SCRIPT[$name]}.sh" 2>&1 | tee "$out/case.log" || rc=${PIPESTATUS[0]}
    fi
    kill "$SAMPLER_PID" 2>/dev/null || true
    SAMPLER_PID=
    wait 2>/dev/null || true
    if [[ $rc -ne 0 ]]; then
        log "$name FAILED (exit $rc): collecting diagnostics"
        collect_diag "$out/diag"
        OVERALL=1
    fi
    [[ -n $KEEP ]] || teardown
    RC[$name]=$rc
    DUR[$name]=$((SECONDS - start))

    # the per-case job summary: verdict, duration, the checks, what was played
    {
        printf '## %s: %s in %dm%02ds\n\n' "$name" "$([[ $rc -eq 0 ]] && echo PASS || echo "FAIL (exit $rc)")" $((DUR[$name] / 60)) $((DUR[$name] % 60))
        cat "$DCDR_STATE"/summary-*.md 2>/dev/null || printf 'The case wrote no summary (it did not get as far as its first check).\n'
        if [[ -s $out/resources.log ]]; then
            printf '\nPeak memory used: %s MB; lowest memory available: %s MB (sampled every 20 s).\n' \
                "$(sed -E 's/.*mem_used_mb=([0-9]+).*/\1/' "$out/resources.log" | sort -n | tail -1)" \
                "$(sed -E 's/.*mem_used_mb=[0-9]+ avail_mb=([0-9]+).*/\1/' "$out/resources.log" | sort -n | head -1)"
        fi
    } >"$out/summary.md"
    cat "$out/summary.md"
    [[ -z ${GITHUB_STEP_SUMMARY:-} ]] || cat "$out/summary.md" >>"$GITHUB_STEP_SUMMARY"
done

log "results"
for name in "${RUN[@]}"; do
    printf '%-11s %-4s %dm%02ds\n' "$name" "$([[ ${RC[$name]} -eq 0 ]] && echo PASS || echo FAIL)" $((DUR[$name] / 60)) $((DUR[$name] % 60))
done
exit $OVERALL
