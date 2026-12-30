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

# Real-cluster test of design/05-cassandra.md. Needs the test bed (../setup.sh).
# REAL: kind, OCM, the petset controller from this tree, the design's manifests and pod script,
# cassandra:5.0 (one ring, two Cassandra DCs of three nodes), the kill of a whole Member.
# PLAYED: only the cross-cluster network and DNS and the client re-pointing; Cassandra has no
# role to assign and no controller step. Writers run in a Cassandra pod.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/klib.sh"
k_init cassandra 05-cassandra
played "the client re-pointing: the writers are started in the surviving data center by the test (a driver with a second contact point does this in production); Cassandra has no role to assign, so no controller or operator step is played"
played "the cross-cluster pod network (static routes between the kind node containers) and the cross-cluster DNS (one dnsmasq); production uses a slice or mesh"
played "the third location dc-w is the hub cluster itself and holds no pod; Cassandra's availability does not depend on it"

DOM=cassandra-pods.demo.svc.slice.local
HA="cassandra-0.$DOM,cassandra-1.$DOM,cassandra-2.$DOM"
HB="cassandra-3.$DOM,cassandra-4.$DOM,cassandra-5.$DOM"
ZIP=/opt/cassandra/lib
cq() {
    local p=$1
    shift
    px "$p" cqlsh 127.0.0.1 -e "$*" 2>&1
}
un() { px "$1" nodetool status 2>/dev/null | grep -c '^UN'; }
WPY=$(
    base64 -w0 <<'EOT'
import sys, os, time
for z in ("cassandra-driver-internal-only-3.29.0.zip/cassandra-driver-3.29.0", "pyasyncore-1.0.5-py3-none-any.zip", "geomet-0.1.0.zip", "wcwidth-0.2.5-py2.py3-none-any.zip"): sys.path.insert(0, os.environ["ZIP"] + "/" + z)
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy
from cassandra import ConsistencyLevel
p = ExecutionProfile(load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=os.environ["DC"]), consistency_level=getattr(ConsistencyLevel, os.environ["CL"]), request_timeout=4)
cl = Cluster(os.environ["H"].split(","), execution_profiles={EXEC_PROFILE_DEFAULT: p}, protocol_version=5)
s = cl.connect("app")
ins = s.prepare("insert into t (id, src) values (?, ?)")
fail = 0
S, C, N = int(os.environ["S"]), int(os.environ["C"]), os.environ["N"]
for i in range(S, S + C):
    try:
        s.execute(ins, (i, N)); print(i, flush=True)
    except Exception as e:
        fail += 1; print("FAIL", i, type(e).__name__, file=sys.stderr, flush=True)
    time.sleep(0.02)
print("FAILS", fail, file=sys.stderr)
EOT
)
writer() { # <name> <pod> <hosts> <local dc> <consistency> <start> <count>
    stream "$1" "$2" env ZIP=$ZIP PY="$WPY" H="$3" DC="$4" CL="$5" S="$6" C="$7" N="$1" bash -c 'echo $PY | base64 -d >/tmp/w-$N.py; exec python3 /tmp/w-$N.py'
}
acked() { grep -E '^[0-9]+$' "$OUT/$1.out" | sort -u; }
nfail() { grep -c '^FAIL' "$OUT/$1.err"; }
ids() { # <pod> <CL> <outfile>
    px "$1" cqlsh 127.0.0.1 --no-color --request-timeout=120 -e "CONSISTENCY $2; PAGING OFF; select id from app.t;" 2>/dev/null | grep -E '^ *[0-9]+ *$' | tr -d ' ' | sort -u >"$3"
}

log "deploy: 6 nodes, two Cassandra DCs (design/manifests/05-cassandra); nodes bootstrap one at a time"
deploy a b
for i in $(seq 1 300); do
    [ "$(un cassandra-0)" = 6 ] && break
    sleep 5
done
say "ring: $(un cassandra-0) of 6 nodes UN"
[ "$(un cassandra-0)" = 6 ] || {
    for p in 0 3 5; do plogs cassandra-$p | tail -5; done
    die "the ring did not reach six UN nodes"
}
expect_pods a cassandra-0 cassandra-1 cassandra-2
expect_pods b cassandra-3 cassandra-4 cassandra-5
expect_pods w
check "boot: six of six nodes UN in one ring" "$(un cassandra-0)" 6
cq cassandra-0 "create keyspace app with replication = {'class':'NetworkTopologyStrategy','dca':3,'dcb':3}; create table app.t (id int primary key, src text);" | tail -2
sleep 5

log "steady state: lq (LOCAL_QUORUM) and eq (EACH_QUORUM) writers in dca, 50/s each"
writer lq cassandra-1 "$HA" dca LOCAL_QUORUM 1 100000
writer eq cassandra-2 "$HA" dca EACH_QUORUM 1000001 100000
sleep 25
ids cassandra-3 LOCAL_ONE "$OUT/B0.ids"
check_ge "replication: dcb holds the ids dca acknowledged in the first 25 s (LOCAL_ONE read in dcb)" "$(wc -l <"$OUT/B0.ids")" 100
say "acked so far: lq $(acked lq | wc -l), eq $(acked eq | wc -l)"

log "UNPLANNED: power off the whole dc-a cluster"
T0=$(now)
stop_dc a
sleep 1
writer lb cassandra-3 "$HB" dcb LOCAL_QUORUM 2000001 100000
until_ok 90 bash -c "grep -qE '^[0-9]+\$' $OUT/lb.out"
T1=$(now)
check_ok "unplanned loss: dcb acknowledged a LOCAL_QUORUM write after the loss of dca, with no promotion step" grep -qE '^[0-9]+$' "$OUT/lb.out"
result "kill to first acknowledged LOCAL_QUORUM write in dcb (client started in dcb at once): $(elapsed $T0 $T1) s; no promotion, no election, no controller"
writer eqb cassandra-3 "$HB" dcb EACH_QUORUM 4000001 300
sleep 25
check "dca down: no EACH_QUORUM write is acknowledged (it needs a quorum in both DCs; nothing is accepted without it)" "$(acked eqb | wc -l)" 0
check_ge "dca down: the EACH_QUORUM writer's attempts failed instead of succeeding" "$(nfail eqb)" 1
result "EACH_QUORUM writer started in dcb while dca is down: $(nfail eqb) failed, $(acked eqb | wc -l) acknowledged (EACH_QUORUM needs a quorum in both DCs, so it must fail now)"
say "eq writer (EACH_QUORUM, ran in dca) failures after the kill: $(nfail eq)  acked: $(acked eq | wc -l); lq acked $(acked lq | wc -l) (its dca coordinators are gone)"
ids cassandra-3 LOCAL_QUORUM "$OUT/B.ids"
LQ_MISS=$(comm -23 <(acked lq) "$OUT/B.ids" | wc -l)
EQ_MISS=$(comm -23 <(acked eq) "$OUT/B.ids" | wc -l)
check "unplanned loss: no EACH_QUORUM write acknowledged to the client is absent in dcb (document: none)" "$EQ_MISS" 0
check_le "unplanned loss: LOCAL_QUORUM writes not yet readable in dcb stay within the asynchronous window (allowance $TAIL_ALLOW)" "$LQ_MISS" $TAIL_ALLOW
result "unplanned loss as seen from dcb: lq was told $(acked lq | wc -l), $LQ_MISS not readable in dcb during the outage; eq (EACH_QUORUM) was told $(acked eq | wc -l), $EQ_MISS absent (expected 0)"

log "DC-A RETURNS: the nodes keep their data; hints and repair converge the DCs"
T2=$(now)
start_dc a
for i in $(seq 1 200); do
    [ "$(un cassandra-3)" = 6 ] && break
    sleep 3
done
T3=$(now)
check "return of dca: the ring is whole again (6 of 6 UN) with no operator action" "$(un cassandra-3)" 6
result "ring whole again (6 of 6 UN) $(elapsed $T2 $T3) s after dc-a was started"
for i in 1 2 3 4 5 6 7 8; do
    ids cassandra-0 LOCAL_ONE "$OUT/A.ids"
    ids cassandra-3 LOCAL_ONE "$OUT/B.ids"
    say "after $((i * 15)) s: dcb reads $(wc -l <"$OUT/B.ids") ids, dca reads $(wc -l <"$OUT/A.ids") ids (LOCAL_ONE), lq ids missing on dcb: $(comm -23 <(acked lq) "$OUT/B.ids" | wc -l), lb ids missing on dca: $(comm -23 <(acked lb) "$OUT/A.ids" | wc -l)"
    [ "$(comm -23 <(acked lq) "$OUT/B.ids" | wc -l)" = 0 ] && [ "$(comm -23 <(acked lb) "$OUT/A.ids" | wc -l)" = 0 ] && break
    sleep 15
done
stopstream lb
sleep 3
log "nodetool repair of the keyspace from one node per DC (anti-entropy for what hints did not cover)"
px cassandra-0 nodetool repair app >/dev/null 2>&1
px cassandra-3 nodetool repair app >/dev/null 2>&1
ids cassandra-0 ALL "$OUT/ALL.ids"
ALL=$(sort -u <(acked lq) <(acked eq) <(acked lb) <(acked eqb))
check "after hints and repair every acknowledged write is present at CL ALL" "$(comm -23 <(echo "$ALL") "$OUT/ALL.ids" | wc -l)" 0
check_ge "after hints and repair: the ids found at CL ALL are not an empty read" "$(wc -l <"$OUT/ALL.ids")" 100
result "after hints and repair every acknowledged write is present at CL ALL: the union of acknowledged ids is $(echo "$ALL" | wc -l), found $(wc -l <"$OUT/ALL.ids"), acknowledged but missing: $(comm -23 <(echo "$ALL") "$OUT/ALL.ids" | wc -l)"

log "FAILBACK / planned switchover: nothing moves; clients simply go back to dca"
stopstream lq
stopstream eq
writer la cassandra-0 "$HA" dca LOCAL_QUORUM 3000001 3000
sleep 25
ids cassandra-3 LOCAL_QUORUM "$OUT/B.ids"
check_ok "planned switchover: dca acknowledged writes after the clients returned" grep -qE '^[0-9]+$' "$OUT/la.out"
result "planned switchover (clients back in dca): la was told $(acked la | wc -l), $(comm -23 <(acked la) "$OUT/B.ids" | wc -l) absent in dcb after 25 s (the cross-DC copy is asynchronous to the acknowledgement, so this is the lag window, not loss)"
sleep 20
stopstream la
sleep 5
ids cassandra-0 ALL "$OUT/ALL.ids"
check "final: every acknowledged id (all writers) is present at CL ALL" "$(comm -23 <(sort -u <(acked lq) <(acked eq) <(acked lb) <(acked eqb) <(acked la)) "$OUT/ALL.ids" | wc -l)" 0
check "final: six of six nodes UN" "$(un cassandra-0)" 6
result "final at CL ALL: $(wc -l <"$OUT/ALL.ids") ids; acknowledged but missing: $(comm -23 <(sort -u <(acked lq) <(acked eq) <(acked lb) <(acked eqb) <(acked la)) "$OUT/ALL.ids" | wc -l)"
summary
