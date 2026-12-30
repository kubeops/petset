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

# Docker rehearsal of design/01-postgresql.md: the design's own pod script and image,
# real streaming replication, a DC kill, promotion, return, and failback, with counts.
# PLAYED: the failover controller (the promote/repoint/active-dc steps below).
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/rlib.sh"
rh_init pg 01-postgresql
trap '[ -n "${KEEP:-}" ] || rh_cleanup' EXIT
rh_cleanup

PW=change-me
pq() {
    local p=$1
    shift
    dx "$p" env PGPASSWORD=$PW psql -h 127.0.0.1 -U postgres -d "${DB:-postgres}" -Atc "$@" 2>&1
}
isprimary() { [ "$(pq "$1" 'select not pg_is_in_recovery()' 2>/dev/null)" = t ]; }
fingerprint() { DB=app pq "$1" "select count(*)||' '||coalesce(md5(string_agg(id::text, ',' order by id)),'-') from t"; }
# writer <name> <host> <start-id> <count>: 50 inserts/s, every acknowledged id is appended to $OUT/<name>.acked
writer() {
    docker rm -f "$NET-$1" >/dev/null 2>&1
    docker run -d --name "$NET-$1" --network "$NET" --label petset-rehearse="$NET" -v "$OUT:/out" -e PGPASSWORD=$PW -e N="$1" -e H="$2" -e S="$3" -e C="$4" postgres:18 bash -c '
      for ((i=S;i<S+C;i++)); do echo "insert into t(id,src) values ($i,'"'"'$N'"'"') returning id;"; sleep 0.02; done |
        stdbuf -oL psql -h $H -U postgres -d app -Atq >/out/$N.acked 2>/out/$N.err' >/dev/null
}
acked_missing() { # <name> <pod>: acknowledged ids absent from pod
    local n=$1 p=$2
    sort -n "$OUT/$n.acked" >"$OUT/$n.sorted"
    DB=app pq "$p" "select id from t where src='$n' order by id" | sort -n >"$OUT/$n.on-$p"
    comm -23 "$OUT/$n.sorted" "$OUT/$n.on-$p" | wc -l
}

log "deploy: 4 pods (pg-0,1 in dc-a; pg-2,3 in dc-b) from design/manifests/01-postgresql"
H2D up "$NET" "$MD"
until_ok 180 isprimary pg-0 || {
    echo "pg-0 never became primary"
    docker logs "$(c pg-0)" | tail -20
    exit 1
}
for p in pg-1 pg-2 pg-3; do until_ok 180 dx $p pg_isready -h 127.0.0.1 || {
    echo "$p not ready"
    docker logs "$(c $p)" | tail
    exit 1
}; done
pq pg-0 'create database app' >/dev/null
DB=app pq pg-0 'create table t(id int primary key, src text)' >/dev/null
for p in pg-1 pg-2 pg-3; do say "$p in recovery: $(pq $p 'select pg_is_in_recovery()')  upstream: $(pq $p 'select sender_host from pg_stat_wal_receiver')"; done

log "steady state: writer w1 (50/s) into pg-0"
writer w1 pg-0.pg-pods.demo.svc.slice.local 1 100000
sleep 20
say "pg-0 rows: $(DB=app pq pg-0 "select count(*) from t")  pg-2 rows (cross-DC): $(DB=app pq pg-2 'select count(*) from t')  replay lag on pg-2: $(pq pg-0 "select pg_wal_lsn_diff(sent_lsn, replay_lsn) from pg_stat_replication limit 1")"

log "UNPLANNED: kill every pod of dc-a (SIGKILL, power loss)"
T0=$(now)
H2D stop-dc "$NET" "$MD" dc-a
sleep 1
say "writer w1 acked $(wc -l <"$OUT/w1.acked") inserts before the kill"
log "PLAYED failover controller: dc-a is declared lost; promote pg-2, mark dc-b active"
echo dc-b >"$DCDR_STATE/rehearse/$NET/dc-b/ConfigMap/pg-active/active-dc"
dx pg-2 gosu postgres pg_ctl -D /var/lib/postgresql/data/pgdata promote -w >/dev/null
until_ok 60 isprimary pg-2
T1=$(now)
# the writer's clients re-point to the new primary
writer w2 pg-2.pg-pods.demo.svc.slice.local 200001 100000
until_ok 30 test -s "$OUT/w2.acked"
T2=$(now)
say "pg-3 follows pg-2 already (cascade): upstream $(pq pg-3 'select sender_host from pg_stat_wal_receiver')"
result "promotion procedure (kill to pg-2 writable): $(elapsed $T0 $T1) s; kill to first acknowledged write: $(elapsed $T0 $T2) s (excludes failure DETECTION, which the played controller does instantly)"
LOST=$(acked_missing w1 pg-2)
result "unplanned loss: w1 acknowledged $(sort -u "$OUT/w1.acked" | wc -l) ids, $LOST of them absent on the new primary (async replication, last unreplicated tail)"
sleep 10

log "DC-A RETURNS with a STALE active marker (dc-a cannot be updated while down)"
say "marker in dc-a: $(cat "$DCDR_STATE/rehearse/$NET/dc-a/ConfigMap/pg-active/active-dc")  (stale on purpose)"
say "-- partition variant: dc-b unreachable from the returning pods, so pg-0 cannot see a newer primary"
docker network disconnect "$NET" "$(c pg-2)"
docker network disconnect "$NET" "$(c pg-3)"
H2D start-dc "$NET" "$MD" dc-a
until_ok 60 isprimary pg-0
say "pg-0 is writable again (stale marker + no peer visible): split brain window. writing 'ghost' rows to it"
DB=app pq pg-0 "insert into t select g, 'ghost' from generate_series(900001, 900100) g" >/dev/null
GHOST=$(DB=app pq pg-0 "select count(*) from t where src='ghost'")
result "UNSAFE case reproduced: a returning old primary with a stale marker accepted $GHOST divergent writes while dc-b was unreachable. The marker alone is not a fence; the Lease expiry fence (dr-controlplane agent) is needed for partitions"
log "heal: reconnect dc-b, restart pg-0 (the entrypoint sees pg-2 as primary and rewinds)"
docker network connect --alias pg-2.pg-pods.demo.svc.slice.local --alias pg-2 "$NET" "$(c pg-2)"
docker network connect --alias pg-3.pg-pods.demo.svc.slice.local --alias pg-3 "$NET" "$(c pg-3)"
docker restart -t 1 "$(c pg-0)" >/dev/null
until_ok 120 bash -c "docker exec $(c pg-0) env PGPASSWORD=$PW psql -h 127.0.0.1 -U postgres -d app -Atc 'select pg_is_in_recovery()' | grep -q t"
GHOST2=$(DB=app pq pg-2 "select count(*) from t where src='ghost'")
say "pg-0 rewound and in recovery; ghost rows on the new primary: $GHOST2 (pg_rewind discarded the divergent writes)"
result "after heal: pg_rewind discarded the $GHOST ghost rows (primary has $GHOST2); pg-0 now streams from $(pq pg-0 'select sender_host from pg_stat_wal_receiver')"
until_ok 120 bash -c "docker exec $(c pg-1) pg_isready -h 127.0.0.1"
say "pg-1 follows: $(pq pg-1 'select sender_host from pg_stat_wal_receiver')"

log "PLANNED switchover back to dc-a (failback)"
sleep 5
docker stop "$NET-w2" >/dev/null 2>&1
sleep 1
T3=$(now)
echo dc-a >"$DCDR_STATE/rehearse/$NET/dc-a/ConfigMap/pg-active/active-dc"
echo dc-a >"$DCDR_STATE/rehearse/$NET/dc-b/ConfigMap/pg-active/active-dc"
dx pg-2 gosu postgres pg_ctl -D /var/lib/postgresql/data/pgdata stop -m fast -w >/dev/null # PID 1 exits, container restarts
until_ok 30 bash -c "docker exec $(c pg-0) env PGPASSWORD=$PW psql -h 127.0.0.1 -U postgres -d app -Atc 'select 1' >/dev/null"
dx pg-0 gosu postgres pg_ctl -D /var/lib/postgresql/data/pgdata promote -w >/dev/null
until_ok 60 isprimary pg-0
T4=$(now)
writer w3 pg-0.pg-pods.demo.svc.slice.local 300001 3000
until_ok 30 test -s "$OUT/w3.acked"
until_ok 120 bash -c "docker exec $(c pg-2) env PGPASSWORD=$PW psql -h 127.0.0.1 -U postgres -d app -Atc 'select pg_is_in_recovery()' | grep -q t"
result "planned switchover dc-b to dc-a: write outage (old primary stopped to new primary writable) $(elapsed $T3 $T4) s"
sleep 70
MISS2=$(acked_missing w2 pg-0)
result "planned switchover: w2 acknowledged $(sort -u "$OUT/w2.acked" | wc -l) ids, $MISS2 absent on the new primary (expected 0)"

log "final consistency across all four pods"
sleep 5
for p in pg-0 pg-1 pg-2 pg-3; do say "$p: $(fingerprint $p)  recovery=$(pq $p 'select pg_is_in_recovery()')"; done
F0=$(fingerprint pg-0)
ok=1
for p in pg-1 pg-2 pg-3; do [ "$(fingerprint $p)" = "$F0" ] || ok=0; done
result "all four pods hold identical data (count + md5 of ids): $([ $ok = 1 ] && echo YES || echo NO)"
summary
