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

# Helpers for the real-cluster DC/DR tests (hack/dcdr/k8s/NN-name.sh). Source it; it sets no
# shell options. Needs the test bed from ../setup.sh: kind clusters <prefix>-hub, <prefix>-dc-a,
# <prefix>-dc-b (OCM Members dc-a, dc-b and dc-w, where dc-w is the hub cluster itself).
#
# PLAYED here (a production site has real components for each, none of them PetSet's job):
#   - the failover controller: set_marker writes the active-DC marker the way the controller's
#     agent would, through a ManifestWork; promotions and fencing are done by the test script;
#   - the cross-cluster pod network and DNS (see ../setup.sh and ../slice-dns.sh);
#   - the client: writers run inside a surviving pod through kubectl exec.
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

NS=demo
RES=()
BGPIDS=()
say() { printf '  %s\n' "$*"; }
result() {
    RES+=("$*")
    printf '  RESULT: %s\n' "$*"
}
# ---- assertions -------------------------------------------------------------------------------
# The measurements above (result) are what the design documents quote. The checks below are what the
# e2e entry point (hack/e2e-arch.sh) judges: summary exits non-zero when any check failed.
CHECKS=()
PLAYED=()
NPASS=0
NFAIL=0
# played <text>: a component of a production site that the test plays itself (listed in the job summary)
played() { PLAYED+=("$*"); }
_record() { # <PASS|FAIL> <description> <detail>
    CHECKS+=("$1|$2|$3")
    if [[ $1 == PASS ]]; then NPASS=$((NPASS + 1)); else NFAIL=$((NFAIL + 1)); fi
    printf '  CHECK %s: %s (%s)\n' "$1" "$2" "$3"
}
# check <description> <actual> <expected>
check() {
    if [[ $2 == "$3" ]]; then _record PASS "$1" "$2"; else _record FAIL "$1" "got '$2', want '$3'"; fi
}
# check_le <description> <actual> <max>: an integer bound (an empty or non-numeric actual fails: absent is not zero)
check_le() {
    if [[ $2 =~ ^[0-9]+$ ]] && (($2 <= $3)); then _record PASS "$1" "$2 <= $3"; else _record FAIL "$1" "got '$2', want an integer <= $3"; fi
}
# check_ge <description> <actual> <min>
check_ge() {
    if [[ $2 =~ ^[0-9]+$ ]] && (($2 >= $3)); then _record PASS "$1" "$2 >= $3"; else _record FAIL "$1" "got '$2', want an integer >= $3"; fi
}
# check_ok <description> <cmd...>: passes when the command succeeds
check_ok() {
    local d=$1
    shift
    if "$@" >/dev/null 2>&1; then _record PASS "$d" ok; else _record FAIL "$d" "command failed: $*"; fi
}
# die <message>: a precondition of the whole case failed; record it and stop
die() {
    echo "FATAL: $*"
    _record FAIL "$*" fatal
    summary
}
# TAIL_ALLOW: the most acknowledged writes an asynchronous design may lose on an unplanned loss and
# still be within what its document states (the un-replicated tail). 100 is two seconds of the 50/s
# writers: the lag was measured at zero on this link, so the allowance only covers the instant of the kill.
TAIL_ALLOW=${TAIL_ALLOW:-100}
# expect_pods <a|b|w> <pod...>: the pods of the namespace on that Member are exactly these (placement by
# ordinal, checked both ways: every listed pod is there, and no other pod is)
expect_pods() {
    local d=$1 got
    shift
    got=$(dck "$d" -n $NS get pods -o name 2>/dev/null | sed 's|^pod/||' | sort | tr '\n' ' ')
    check "placement: dc-$d runs exactly [$*]" "${got% }" "$(printf '%s\n' "$@" | sort | tr '\n' ' ' | sed 's/ $//')"
}
# check_one <description> <count>: at most one writable primary (and at least one when the DC is up)
check_one() { check "$1" "$2" 1; }

summary() {
    printf '\n##### SUMMARY (%s)\n' "$APP"
    printf '%s\n' "${RES[@]}"
    printf '\n##### CHECKS (%s): %s passed, %s failed\n' "$APP" "$NPASS" "$NFAIL"
    local c
    for c in "${CHECKS[@]}"; do printf '%s\n' "${c//|/ | }"; done
    {
        printf '### %s: %s\n\n' "$APP" "$([[ $NFAIL == 0 && $NPASS -gt 0 ]] && echo PASS || echo FAIL)"
        printf 'Checks: %s passed, %s failed.\n\n| result | check | detail |\n|---|---|---|\n' "$NPASS" "$NFAIL"
        for c in "${CHECKS[@]}"; do printf '| %s | %s | %s |\n' "${c%%|*}" "$(cut -d'|' -f2 <<<"$c")" "$(cut -d'|' -f3- <<<"$c")"; done
        printf '\nPlayed by the test (real in production, not PetSet'"'"'s job):\n\n'
        for c in "${PLAYED[@]}"; do printf -- '- %s\n' "$c"; done
        printf '\nMeasurements (one run, the shape and not a distribution):\n\n'
        for c in "${RES[@]}"; do printf -- '- %s\n' "$c"; done
    } >"$DCDR_STATE/summary-$APP.md"
    # a case with no check at all is not a pass: absent is not zero
    [[ $NFAIL == 0 && $NPASS -gt 0 ]] && exit 0
    exit 1
}
now() { date +%s.%N; }
elapsed() { python3 -I -c "print('%.1f' % ($2 - $1))"; }
until_ok() { # <seconds> <cmd...>
    local t=$1
    shift
    local end=$((SECONDS + t))
    until "$@" >/dev/null 2>&1; do
        ((SECONDS > end)) && return 1
        sleep 1
    done
}

# k_init <app> <manifest dir name>
k_init() {
    APP=$1
    MD=$DCDR_ROOT/design/manifests/$2
    OUT=$DCDR_STATE/out/$1
    rm -rf "$OUT"
    mkdir -p "$OUT"
    declare -gA PCTX=()
    trap k_cleanup EXIT
}
k_cleanup() {
    local p
    for p in "${BGPIDS[@]:-}"; do [[ -n $p ]] && kill "$p" 2>/dev/null; done
    # DCDR_NO_UNDEPLOY: the e2e entry point deletes the clusters itself and wants the pods still there to collect their logs
    [[ -n ${KEEP:-} || -n ${DCDR_NO_UNDEPLOY:-} ]] || k_undeploy
}
bg() {
    "$@" &
    BGPIDS+=($!)
}

# pctx <pod>: the kubectl context of the cluster that runs the pod (cached).
pctx() {
    local pod=$1 c
    if [[ -z ${PCTX[$pod]:-} ]]; then
        for c in $DCA $DCB $HUB; do
            if kubectl --context "kind-$c" --request-timeout=5s -n $NS get pod "$pod" >/dev/null 2>&1; then
                PCTX[$pod]=kind-$c
                break
            fi
        done
    fi
    echo "${PCTX[$pod]:-}"
}
# px <pod> <cmd...>: exec in the first container of the pod
px() {
    local pod=$1
    shift
    kubectl --context "$(pctx "$pod")" -n $NS exec "$pod" -- "$@"
}
# pxc <pod> <container> <cmd...>
pxc() {
    local pod=$1 ctr=$2
    shift 2
    kubectl --context "$(pctx "$pod")" -n $NS exec "$pod" -c "$ctr" -- "$@"
}
# pk <pod>: SIGKILL the main container of the pod from its node (a container crash; the kubelet
# restarts it). PID 1 cannot be killed from inside the pod, so this goes through the runtime.
pk() {
    local pod=$1 ctx node cid
    ctx=$(pctx "$pod")
    node=${ctx#kind-}-control-plane
    cid=$(docker exec "$node" crictl ps -q --label io.kubernetes.pod.name="$pod" --label io.kubernetes.pod.namespace=$NS | head -1)
    [[ -n $cid ]] && docker exec "$node" crictl stop --timeout 0 "$cid" >/dev/null
}
# psig <pod> <STOP|CONT>: signal the main process of the pod from its node (PID 1 ignores signals
# sent from inside its own namespace). STOP freezes the process: the location goes silent, nothing is killed.
psig() {
    local pod=$1 ctx node cid pid
    ctx=$(pctx "$pod")
    node=${ctx#kind-}-control-plane
    cid=$(docker exec "$node" crictl ps -q --label io.kubernetes.pod.name="$pod" --label io.kubernetes.pod.namespace=$NS | head -1)
    pid=$(docker exec "$node" crictl inspect --output go-template --template '{{.info.pid}}' "$cid")
    docker exec "$node" kill -"$2" "$pid"
}
plogs() { kubectl --context "$(pctx "$1")" -n $NS logs "$1" "${@:2}" 2>&1; }
# stream <name> <pod> <cmd...>: run a command in a pod in the background, its stdout to $OUT/<name>.out
# (a writer prints one line per acknowledged write, so the file is what the client was told)
stream() {
    local name=$1 pod=$2
    shift 2
    # job control (set -m) gives the command its own process group, recorded in a pid file, so that
    # stopstream can kill the whole group in the pod (no setsid needed: not every image has it)
    kubectl --context "$(pctx "$pod")" -n $NS exec "$pod" -- bash -c 'set -m; "$@" & echo $! >/tmp/stream-'"$name"'.pid; wait' _ "$@" >"$OUT/$name.out" 2>"$OUT/$name.err" &
    BGPIDS+=($!)
    eval "SP_$name=$! SPOD_$name=$pod"
}
stopstream() {
    local v="SP_$1" pv="SPOD_$1"
    kill "${!v}" 2>/dev/null
    wait "${!v}" 2>/dev/null
    px "${!pv}" bash -c "kill -TERM -- -\$(cat /tmp/stream-$1.pid)" >/dev/null 2>&1
}

# deploy <dc letters of the Members that hold pods or the marker, e.g. "a b" or "a b w">
# Applies the support manifests (and the marker, when the design has one) to each Member
# through a ManifestWork, then the PlacementPolicy, FailoverGroup and PetSets to the hub.
deploy() {
    local d
    # the previous run's ManifestWorks (and with them the namespace) may still be deleting
    for d in a b w; do
        wait_for 300 "no ManifestWork left for dc-$d" bash -c "[ -z \"\$(kubectl --context kind-$HUB -n dc-$d get manifestwork -o name)\" ]"
    done
    for d in a b; do wait_for 300 "namespace gone on dc-$d" bash -c "! kubectl --context kind-$PREFIX-dc-$d get ns $NS"; done
    hubk create ns $NS --dry-run=client -o yaml | hubk apply -f - >/dev/null
    for d in "$@"; do
        mwork "$APP-support" "dc-$d" "$MD/10-support.yaml"
        [[ -f $MD/15-active-dc.yaml ]] && mwork "$APP-active" "dc-$d" "$MD/15-active-dc.yaml"
    done
    for d in "$@"; do wait_for 120 "namespace on dc-$d" dck "$d" get ns $NS; done
    hubk apply -f "$MD/00-placement.yaml" >/dev/null
    hubk apply -f "$MD/20-petset.yaml" >/dev/null
    start_dns
}
k_undeploy() {
    hubk delete -f "$MD/20-petset.yaml" --ignore-not-found --wait=false >/dev/null 2>&1
    hubk delete -f "$MD/00-placement.yaml" --ignore-not-found >/dev/null 2>&1
    hubk -n dc-a delete manifestwork --all --wait=false >/dev/null 2>&1
    hubk -n dc-b delete manifestwork --all --wait=false >/dev/null 2>&1
    hubk -n dc-w delete manifestwork --all --wait=false >/dev/null 2>&1
}
start_dns() { bg "$DCDR_ROOT/hack/dcdr/slice-dns.sh" $NS; }

# set_marker <dc a|b|w> <active dc name e.g. dc-b>: PLAYED failover controller writing the
# active-DC marker of one Member (through a ManifestWork, like the real one)
set_marker() {
    local f=$OUT/active-$1.yaml
    sed -E "s/^(    )dc-[ab]\$/\1$2/" "$MD/15-active-dc.yaml" >"$f"
    [[ ${3:-} == backfill ]] && printf '  backfill: "1"\n' >>"$f"
    mwork "$APP-active" "dc-$1" "$f"
}

# stop_dc / start_dc <a|b>: power off / on the whole Member cluster (its node container)
stop_dc() { docker kill "$PREFIX-dc-$1-control-plane" >/dev/null; }
routes() {
    local from to
    declare -A SUBNET=([$HUB]=10.241.0.0/16 [$DCA]=10.242.0.0/16 [$DCB]=10.243.0.0/16)
    for from in $HUB $DCA $DCB; do
        docker inspect -f '{{.State.Running}}' "$from-control-plane" 2>/dev/null | grep -q true || continue
        for to in $HUB $DCA $DCB; do
            [[ $from == "$to" ]] && continue
            docker inspect -f '{{.State.Running}}' "$to-control-plane" 2>/dev/null | grep -q true || continue
            docker exec "$from-control-plane" ip route replace "${SUBNET[$to]}" via "$(node_ip $to)"
        done
    done
}
start_dc() {
    docker start "$PREFIX-dc-$1-control-plane" >/dev/null
    until_ok 240 dck "$1" get nodes || return 1
    routes
    until_ok 240 bash -c "kubectl --context kind-$PREFIX-dc-$1 get nodes --no-headers | grep -q ' Ready'"
}
mc_available() { # <dc>: the hub's view of the ManagedCluster
    hubk get managedcluster "dc-$1" -o jsonpath='{.status.conditions[?(@.type=="ManagedClusterConditionAvailable")].status}'
}
