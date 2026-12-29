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

# Docker rehearsal of design/05-cassandra.md: one ring, two Cassandra data centers of three
# nodes (dca, dcb), NetworkTopologyStrategy 3+3, LOCAL_QUORUM and EACH_QUORUM writers.
# Nothing is PLAYED here except the client re-pointing: Cassandra has no role to assign.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/rlib.sh"
rh_init cassandra 05-cassandra
trap '[ -n "${KEEP:-}" ] || rh_cleanup' EXIT
rh_cleanup

DOM=cassandra-pods.demo.svc.slice.local
HA="cassandra-0.$DOM,cassandra-1.$DOM,cassandra-2.$DOM"
HB="cassandra-3.$DOM,cassandra-4.$DOM,cassandra-5.$DOM"
ZIP=/opt/cassandra/lib/cassandra-driver-internal-only-3.29.0.zip
cq() {
    local p=$1
    shift
    dx "$p" cqlsh 127.0.0.1 -e "$*" 2>&1
}
# ring status as seen by one node: "UN=n"
un() { dx "$1" nodetool status 2>/dev/null | grep -c '^UN'; }
writer() { # <name> <hosts> <local dc> <consistency> <start> <count>
    docker rm -f "$NET-$1" >/dev/null 2>&1
    docker run -d --name "$NET-$1" --user 0 --network "$NET" --label petset-rehearse="$NET" -v "$OUT:/out" \
        -e H="$2" -e DC="$3" -e CL="$4" -e S="$5" -e C="$6" -e N="$1" -e ZIP=$ZIP cassandra:5.0 bash -c '
cat >/tmp/w.py <<EOT
import sys, os, time
sys.path.insert(0, os.environ["ZIP"])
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
python3 /tmp/w.py >/out/$N.acked 2>/out/$N.err' >/dev/null
}
acked() { grep -E '^[0-9]+$' "$OUT/$1.acked" | sort -un; }
# ids in the table at a consistency level, asked of a node of the given DC
ids() { # <pod> <CL> <outfile>
    dx "$1" cqlsh 127.0.0.1 --no-color --request-timeout=120 -e "CONSISTENCY $2; PAGING OFF; select id from app.t;" 2>/dev/null | grep -E '^ *[0-9]+ *$' | tr -d ' ' | sort -un >"$3"
}

log "deploy: 6 nodes, two Cassandra DCs (design/manifests/05-cassandra); nodes bootstrap one at a time"
H2D up "$NET" "$MD"
for i in $(seq 1 200); do
    [ "$(un cassandra-0)" = 6 ] && break
    sleep 5
done
say "ring: $(un cassandra-0) of 6 nodes UN"
[ "$(un cassandra-0)" = 6 ] || {
    for p in 0 3 5; do docker logs "$(c cassandra-$p)" 2>&1 | tail -5; done
    exit 1
}
cq cassandra-0 "create keyspace app with replication = {'class':'NetworkTopologyStrategy','dca':3,'dcb':3}; create table app.t (id int primary key, src text);" | tail -2
sleep 5

log "steady state: lq (LOCAL_QUORUM) and eq (EACH_QUORUM) writers in dca, 50/s each"
writer lq "$HA" dca LOCAL_QUORUM 1 100000
writer eq "$HA" dca EACH_QUORUM 1000001 100000
sleep 25
say "acked so far: lq $(acked lq | wc -l), eq $(acked eq | wc -l)"

log "UNPLANNED: kill every node of dc-a"
T0=$(now)
H2D stop-dc "$NET" "$MD" dc-a
sleep 1
writer lb "$HB" dcb LOCAL_QUORUM 2000001 100000
until_ok 60 bash -c "grep -qE '^[0-9]+$' $OUT/lb.acked"
T1=$(now)
result "kill to first acknowledged LOCAL_QUORUM write in dcb (client started in dcb at once): $(elapsed $T0 $T1) s; no promotion, no election, no controller"
sleep 25
say "eq writer (EACH_QUORUM) failures after the kill: $(grep -c FAIL "$OUT/eq.err")  acked: $(acked eq | wc -l); lq acked $(acked lq | wc -l) (its dca coordinators are gone)"
ids cassandra-3 LOCAL_QUORUM "$OUT/B.ids"
LQ_MISS=$(comm -23 <(acked lq) "$OUT/B.ids" | wc -l)
EQ_MISS=$(comm -23 <(acked eq) "$OUT/B.ids" | wc -l)
result "unplanned loss as seen from dcb: lq acknowledged $(acked lq | wc -l), $LQ_MISS not readable in dcb during the outage; eq (EACH_QUORUM) acknowledged $(acked eq | wc -l), $EQ_MISS absent (expected 0)"

log "DC-A RETURNS: the nodes keep their data; hints and repair converge the DCs"
T2=$(now)
H2D start-dc "$NET" "$MD" dc-a
for i in $(seq 1 120); do
    [ "$(un cassandra-3)" = 6 ] && break
    sleep 3
done
T3=$(now)
result "ring whole again (6 of 6 UN) $(elapsed $T2 $T3) s after dc-a was started"
for i in 1 2 3 4 5 6 7 8; do
    ids cassandra-0 LOCAL_ONE "$OUT/A.ids"
    ids cassandra-3 LOCAL_ONE "$OUT/B.ids"
    say "after $((i * 15)) s: dcb reads $(wc -l <"$OUT/B.ids") ids, dca reads $(wc -l <"$OUT/A.ids") ids (coordinator-local LOCAL_ONE), lq ids missing on dcb: $(comm -23 <(acked lq) "$OUT/B.ids" | wc -l), lb ids missing on dca: $(comm -23 <(acked lb) "$OUT/A.ids" | wc -l)"
    [ "$(comm -23 <(acked lq) "$OUT/B.ids" | wc -l)" = 0 ] && [ "$(comm -23 <(acked lb) "$OUT/A.ids" | wc -l)" = 0 ] && break
    sleep 15
done
log "nodetool repair of the keyspace from one node per DC (anti-entropy for what hints did not cover)"
dx cassandra-0 nodetool repair app >/dev/null 2>&1
dx cassandra-3 nodetool repair app >/dev/null 2>&1
ids cassandra-0 ALL "$OUT/ALL.ids"
ALLEXP=$(sort -un <(acked lq) <(acked eq) <(acked lb) | wc -l)
result "after hints and repair every acknowledged write is present at CL ALL: expected $ALLEXP ids (union of acknowledged), found $(wc -l <"$OUT/ALL.ids"), acknowledged but missing: $(comm -23 <(sort -un <(acked lq) <(acked eq) <(acked lb)) "$OUT/ALL.ids" | wc -l)"

log "failback / planned switchover: nothing moves; clients simply go back to dca"
docker stop "$NET-lb" >/dev/null 2>&1
writer la "$HA" dca LOCAL_QUORUM 3000001 3000
sleep 25
ids cassandra-3 LOCAL_QUORUM "$OUT/B.ids"
result "planned switchover (clients back in dca): la acknowledged $(acked la | wc -l), $(comm -23 <(acked la) "$OUT/B.ids" | wc -l) absent in dcb after 25 s (cross-DC copy is asynchronous to the ack, so this is the lag window, not loss)"
sleep 20
ids cassandra-0 ALL "$OUT/ALL.ids"
result "final at CL ALL: $(wc -l <"$OUT/ALL.ids") ids; acknowledged but missing: $(comm -23 <(sort -un <(acked lq) <(acked eq) <(acked lb) <(acked la)) "$OUT/ALL.ids" | wc -l)"
summary
