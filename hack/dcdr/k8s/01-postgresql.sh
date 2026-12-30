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

# Real-cluster test of design/01-postgresql.md. Needs the test bed (../setup.sh).
# REAL: kind clusters, OCM, the petset controller from this tree, the design's manifests, the
# postgres:18 image and the design's own pod script, the kill of a whole Member (docker kill of
# its node container), the return and the failback.
# PLAYED: the failover controller (promote, marker writes, client re-pointing) and the
# cross-cluster network and DNS (see ../setup.sh).
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/klib.sh"
k_init pg 01-postgresql
played "the failover controller: the active-DC marker writes, the promotion (pg_ctl promote), repointing pg-1 and pg-3 to the new primary, the failback promotion (the database operator or agent steps of the document)"
played "the cross-cluster pod network (static routes between the kind node containers) and the cross-cluster DNS (one dnsmasq); production uses a slice or mesh"
played "the third location dc-w is the hub cluster itself, so it is not a separate failure domain; the failover controller's Lease and its etcd third vote were not run"
played "the client: the writers run inside a pod and record only what the database acknowledged"

PW=change-me
PGD=/var/lib/postgresql/data/pgdata
pq() {
    local p=$1
    shift
    px "$p" env PGPASSWORD=$PW psql -h 127.0.0.1 -U postgres -d "${DB:-postgres}" -Atc "$@" 2>&1
}
isprimary() { [ "$(pq "$1" 'select not pg_is_in_recovery()' 2>/dev/null)" = t ]; }
pgup() { [ "$(pq "$1" 'select 1' 2>/dev/null)" = 1 ]; }
isstandby() { [ "$(pq "$1" 'select pg_is_in_recovery()' 2>/dev/null)" = t ]; }
fingerprint() { DB=app pq "$1" "select count(*)||' '||coalesce(md5(string_agg(id::text, ',' order by id)),'-') from t"; }
# writer <name> <pod> <start-id> <count>: 50 inserts/s through the pod's own psql; every acknowledged id
# reaches $OUT/<name>.out as the client was told it
writer() {
    stream "$1" "$2" env PGPASSWORD=$PW N="$1" S="$3" C="$4" bash -c '
      for ((i=S;i<S+C;i++)); do echo "insert into t(id,src) values ($i,'"'"'$N'"'"') returning id;"; sleep 0.02; done |
        stdbuf -oL psql -h 127.0.0.1 -U postgres -d app -Atq'
}
acked() { grep -E '^[0-9]+$' "$OUT/$1.out" | sort -un; }
# nprim <pod...>: how many of the listed pods are a writable primary (not in recovery); a pod that does not answer counts as none
nprim() {
    local n=0 p
    for p in "$@"; do isprimary "$p" && n=$((n + 1)); done
    echo $n
}
missing() { # <name> <pod>: acknowledged ids absent from pod
    acked "$1" >"$OUT/$1.sorted"
    DB=app pq "$2" "select id from t where src='$1' order by id" | sort -n >"$OUT/$1.on-$2"
    comm -23 "$OUT/$1.sorted" "$OUT/$1.on-$2" | wc -l
}

log "deploy: 4 pods (pg-0,1 in dc-a; pg-2,3 in dc-b) from design/manifests/01-postgresql"
deploy a b
until_ok 600 isprimary pg-0 || {
    plogs pg-0 | tail -20
    die "pg-0 never became primary"
}
for p in pg-1 pg-2 pg-3; do until_ok 600 isstandby $p || {
    plogs $p | tail
    die "$p never became a standby"
}; done
expect_pods a pg-0 pg-1
expect_pods b pg-2 pg-3
expect_pods w
check "boot: exactly one writable primary among the four pods" "$(nprim pg-0 pg-1 pg-2 pg-3)" 1
pq pg-0 'create database app' >/dev/null
DB=app pq pg-0 'create table t(id int primary key, src text)' >/dev/null
for p in pg-1 pg-2 pg-3; do say "$p in recovery: $(pq $p 'select pg_is_in_recovery()')  upstream: $(pq $p 'select sender_host from pg_stat_wal_receiver')"; done
say "PetSet: $(hubk -n $NS get petset pg --no-headers)"

log "steady state: writer w1 (50/s) into pg-0"
writer w1 pg-0 1 100000
sleep 20
check_ge "replication: the cross-DC standby pg-2 received the writes of the first 20 s" "$(DB=app pq pg-2 'select count(*) from t')" 100
check_ge "replication: pg-2 is attached to a sender (streaming)" "$(pq pg-2 'select count(*) from pg_stat_wal_receiver')" 1
say "pg-0 rows: $(DB=app pq pg-0 'select count(*) from t')  pg-2 rows (cross-DC): $(DB=app pq pg-2 'select count(*) from t')  replay lag on pg-2 (bytes): $(pq pg-0 'select pg_wal_lsn_diff(sent_lsn, replay_lsn) from pg_stat_replication limit 1')"

log "UNPLANNED: power off the whole dc-a cluster (docker kill of its node)"
LAG0=$(($(acked w1 | wc -l) - $(DB=app pq pg-2 'select count(*) from t' | tr -dc 0-9)))
((LAG0 < 0)) && LAG0=0
T0=$(now)
stop_dc a
sleep 1
say "writer w1 had been told $(acked w1 | wc -l) inserts were committed"
log "PLAYED failover controller: dc-a is declared lost; promote pg-2, mark dc-b active"
set_marker b dc-b
px pg-2 gosu postgres pg_ctl -D $PGD promote -w >/dev/null
until_ok 60 isprimary pg-2
T1=$(now)
check "unplanned loss: exactly one writable primary after the promotion (dc-a is down)" "$(nprim pg-2 pg-3)" 1
writer w2 pg-2 200001 100000
until_ok 30 bash -c "grep -qE '^[0-9]+\$' $OUT/w2.out"
check_ok "unplanned loss: the new primary acknowledged a write within 30 s of the promotion" grep -qE '^[0-9]+$' "$OUT/w2.out"
T2=$(now)
say "pg-3 before the repoint: upstream '$(pq pg-3 'select sender_host from pg_stat_wal_receiver')' (it was cloned from pg-0, not cascaded)"
log "PLAYED agent: repoint pg-3 (and pg-1 when it is back) to the new primary"
pq pg-3 "alter system set primary_conninfo='host=pg-2.pg-pods.demo.svc.slice.local user=repl password=$PW'" >/dev/null
pq pg-3 'select pg_reload_conf()' >/dev/null
until_ok 60 bash -c "[ -n \"\$(kubectl --context $(pctx pg-3) -n $NS exec pg-3 -- env PGPASSWORD=$PW psql -h 127.0.0.1 -U postgres -Atc 'select sender_host from pg_stat_wal_receiver')\" ]"
say "pg-3 after the repoint: upstream $(pq pg-3 'select sender_host from pg_stat_wal_receiver')"
result "promotion procedure (kill to pg-2 writable): $(elapsed $T0 $T1) s; kill to first acknowledged write: $(elapsed $T0 $T2) s (excludes failure DETECTION; the played controller acts at once)"
LOST1=$(missing w1 pg-2)
check_le "unplanned loss: acknowledged writes absent on the new primary stay within the un-replicated tail (measured lag $LAG0 + allowance $TAIL_ALLOW)" "$LOST1" $((LAG0 + TAIL_ALLOW))
result "unplanned loss: w1 was told $(acked w1 | wc -l) ids were committed, $(missing w1 pg-2) of them absent on the new primary (async replication, the unreplicated tail)"
say "PetSet status during the outage (stale feedback of the dead Member): $(hubk -n $NS get petset pg --no-headers)"
sleep 10

log "DC-A RETURNS with a STALE marker (the controller could not update dc-a while it was down)"
T3=$(now)
start_dc a
until_ok 300 isstandby pg-0 || {
    echo "pg-0 did not come back as a standby"
    plogs pg-0 | tail -20
}
check_ok "return of dc-a with a stale marker: the old primary pg-0 came back as a standby, not a second primary" isstandby pg-0
check "return of dc-a: still exactly one writable primary (pg-2)" "$(nprim pg-0 pg-1 pg-2 pg-3)" 1
T4=$(now)
result "pg-0 (old primary) back as a standby of $(pq pg-0 'select sender_host from pg_stat_wal_receiver'): $(elapsed $T3 $T4) s after the node was started (pg_rewind in the entrypoint)"
say "pg-0 entrypoint log: $(plogs pg-0 | grep 'pg-entry' | tail -n 4 | tr '\n' '|')"
say "pg-0 postgres log about the rewind: $(plogs pg-0 | grep -iE 'rewind|timeline|diverg' | tail -n 4 | cut -c1-200 | tr '\n' '|')"
until_ok 300 isstandby pg-1
say "pg-1 right after the return: $(DB=app pq pg-1 'select count(*) from t') rows, upstream '$(pq pg-1 'select sender_host from pg_stat_wal_receiver')'"
log "PLAYED agent: repoint pg-1 (a standby of the old primary) to the new primary"
pq pg-1 "alter system set primary_conninfo='host=pg-2.pg-pods.demo.svc.slice.local user=repl password=$PW'" >/dev/null
pq pg-1 'select pg_reload_conf()' >/dev/null
sleep 20
check "repointed standby pg-1 follows the new primary" "$(pq pg-1 'select sender_host from pg_stat_wal_receiver' | sed 's/\..*//')" pg-2
say "pg-1 after the repoint: $(DB=app pq pg-1 'select count(*) from t') rows, upstream '$(pq pg-1 'select sender_host from pg_stat_wal_receiver')'"

log "FAILBACK: planned switchover back to dc-a"
sleep 5
stopstream w2
T5=$(now)
set_marker a dc-a
set_marker b dc-a
px pg-2 gosu postgres pg_ctl -D $PGD stop -m fast -w >/dev/null 2>&1 # PID 1 exits, the kubelet restarts the container
until_ok 60 pgup pg-0
px pg-0 gosu postgres pg_ctl -D $PGD promote -w >/dev/null
until_ok 60 isprimary pg-0
T6=$(now)
writer w3 pg-0 300001 3000
until_ok 30 bash -c "grep -qE '^[0-9]+\$' $OUT/w3.out"
until_ok 180 isstandby pg-2
check_ok "failback: pg-2 is a standby again" isstandby pg-2
check "failback: exactly one writable primary (pg-0)" "$(nprim pg-0 pg-1 pg-2 pg-3)" 1
check_ok "failback: pg-0 acknowledged a write after the switchover" grep -qE '^[0-9]+$' "$OUT/w3.out"
result "planned switchover dc-b to dc-a: write outage (old primary stopped to new primary writable) $(elapsed $T5 $T6) s"
sleep 70
check "planned switchover: no acknowledged write lost (document: zero)" "$(missing w2 pg-0)" 0
result "planned switchover: w2 was told $(acked w2 | wc -l) ids were committed, $(missing w2 pg-0) absent on the new primary (expected 0)"

log "final consistency across all four pods"
stopstream w3
sleep 40
for p in pg-0 pg-1 pg-2 pg-3; do say "$p: $(fingerprint $p)  recovery=$(pq $p 'select pg_is_in_recovery()')"; done
F0=$(fingerprint pg-0)
ok=1
for p in pg-1 pg-2 pg-3; do [ "$(fingerprint $p)" = "$F0" ] || ok=0; done
check "final: all four pods hold identical data (count and md5 of ids)" "$ok" 1
check "final: every acknowledged id of w3 is on pg-0" "$(missing w3 pg-0)" 0
expect_pods a pg-0 pg-1
expect_pods b pg-2 pg-3
result "all four pods hold identical data (count + md5 of ids): $([ $ok = 1 ] && echo YES || echo NO)"
summary
