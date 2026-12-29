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

# Docker rehearsal of design/02-mysql.md: two Group Replication groups of three joined by a
# native asynchronous channel (with connection failover), a DC kill, promotion, return with
# errant transactions, clone, and a planned switchover back.
# PLAYED: the failover controller and the cross-DC channel setup (the dr_* functions below).
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/rlib.sh"
rh_init mysql 02-mysql
trap '[ -n "${KEEP:-}" ] || rh_cleanup' EXIT
rh_cleanup

PW=change-me
DOM=mysql-pods.demo.svc.slice.local
GA=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
GB=bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb
DCOF() { case $1 in mysql-[012]) echo a ;; *) echo b ;; esac }
my() {
    local p=$1
    shift
    if [ -n "${MYERR:-}" ]; then dx "$p" mysql -uroot -p$PW -h127.0.0.1 -Nse "$*" 2>&1 | grep -v "Using a password"; else dx "$p" mysql -uroot -p$PW -h127.0.0.1 -Nse "$*" 2>/dev/null; fi
}
state() { my "$1" "select member_state from performance_schema.replication_group_members where member_id=@@server_uuid" || echo DOWN; }
# primary of the group a pod belongs to (any live member of that group answers)
gprimary() { # <a|b>
    local ms
    [ "$1" = a ] && ms="mysql-0 mysql-1 mysql-2" || ms="mysql-3 mysql-4 mysql-5"
    for p in $ms; do
        r=$(my $p "select substring_index(member_host,'.',1) from performance_schema.replication_group_members where member_role='PRIMARY' and member_state='ONLINE'" 2>/dev/null)
        [ -n "$r" ] && {
            echo "$r"
            return 0
        }
    done
    return 1
}
online() { # <a|b> -> number of ONLINE members as seen by a member
    local p
    p=$(gprimary $1) || {
        echo 0
        return
    }
    my "$p" "select count(*) from performance_schema.replication_group_members where member_state='ONLINE'"
}
fingerprint() { my "$1" "set session group_concat_max_len=100000000; select concat(count(*),' ',coalesce(md5(group_concat(id order by id)),'-')) from app.t"; }
writer() { # <name> <pod> <start> <count>  (app user, 50 inserts/s, acknowledged ids to $OUT/<name>.acked)
    docker rm -f "$NET-$1" >/dev/null 2>&1
    docker run -d --name "$NET-$1" --network "$NET" --label petset-rehearse="$NET" -v "$OUT:/out" -e N="$1" -e H="$2.$DOM" -e S="$3" -e C="$4" -e PW=$PW mysql:8.4 bash -c '
      for ((i=S;i<S+C;i++)); do echo "insert into t(id,src) values ($i,'"'"'$N'"'"'); select $i;"; sleep 0.02; done |
        stdbuf -oL mysql -uapp -p$PW -h$H -N app >/out/$N.acked 2>/out/$N.err' >/dev/null
}
missing() { # <name> <pod>
    sort -n "$OUT/$1.acked" >"$OUT/$1.sorted"
    my "$2" "select id from app.t where src='$1' order by id" | sort -n >"$OUT/$1.on-$2"
    comm -23 "$OUT/$1.sorted" "$OUT/$1.on-$2" | wc -l
}
marker() { echo "$2" >"$DCDR_STATE/rehearse/$NET/dc-$1/ConfigMap/mysql-active/active-dc"; }
# PLAYED: define the cross-DC channel on every member of <dst> (a|b), pointing at group <src>, start it on the primary
dr_channel() { # <dst> <src>
    local dst=$1 src=$2 ms uuid srchost dp base
    [ $dst = b ] && ms="mysql-3 mysql-4 mysql-5" || ms="mysql-0 mysql-1 mysql-2"
    [ $src = a ] && {
        uuid=$GA
        srchost=mysql-0
    } || {
        uuid=$GB
        srchost=mysql-3
    }
    dp=$(gprimary $dst)
    base="source_host='$srchost.$DOM', source_port=3306, source_user='repl', source_password='$PW', source_auto_position=1, get_source_public_key=1"
    # Group Replication propagates a SOURCE_CONNECTION_AUTO_FAILOVER channel from the primary to the group,
    # and a member that does not have the channel yet is expelled (ERROR, offline). So: the secondaries get
    # the plain channel first (the failover flag is refused on a secondary, error 4049), then the primary
    # sets the flag, which the group carries to everyone.
    for p in $ms; do
        my $p "stop replica for channel 'dr'" >/dev/null
        my $p "reset replica all for channel 'dr'" >/dev/null
        [ $p = $dp ] || MYERR=1 my $p "change replication source to $base for channel 'dr'"
    done
    MYERR=1 my $dp "change replication source to $base, source_connection_auto_failover=1 for channel 'dr'"
    my $dp "select asynchronous_connection_failover_add_managed('dr','GroupReplication','$uuid','$srchost.$DOM',3306,'',80,60)" >/dev/null
    my $dp "start replica for channel 'dr'"
}
dr_stop_channel() { for p in $1; do
    my $p "stop replica for channel 'dr'" >/dev/null
    my $p "reset replica all for channel 'dr'" >/dev/null
done; }
offline() { for p in $2; do my $p "set persist offline_mode=$1" >/dev/null; done; }
A="mysql-0 mysql-1 mysql-2"
B="mysql-3 mysql-4 mysql-5"

log "deploy: 6 pods, two groups of three (design/manifests/02-mysql)"
H2D up "$NET" "$MD"
for i in $(seq 1 100); do
    [ "$(online a)" = 3 ] && [ "$(online b)" = 3 ] && break
    sleep 3
done
say "gr-a online=$(online a) primary=$(gprimary a); gr-b online=$(online b) primary=$(gprimary b)"
[ "$(online a)" = 3 ] && [ "$(online b)" = 3 ] || {
    echo "groups did not form"
    for p in mysql-0 mysql-3; do docker logs "$(c $p)" 2>&1 | tail -15; done
    exit 1
}
PA=$(gprimary a)
my $PA "create database app; create table app.t(id int primary key, src varchar(20))" >/dev/null
log "PLAYED: cross-DC channel 'dr' on gr-b -> gr-a (async, GTID auto-position, connection failover)"
dr_channel b a
offline ON "$B"
sleep 8
say "gr-b primary $(gprimary b) replica status: $(my $(gprimary b) "select service_state from performance_schema.replication_connection_status where channel_name='dr'")"
log "steady state: writer w1 (50/s) into gr-a primary $PA"
writer w1 "$PA" 1 100000
sleep 20
say "gr-a rows $(my $PA 'select count(*) from app.t'); gr-b primary rows $(my $(gprimary b) 'select count(*) from app.t')"

log "UNPLANNED: kill every pod of dc-a"
T0=$(now)
H2D stop-dc "$NET" "$MD" dc-a
sleep 1
say "w1 acknowledged $(sort -u "$OUT/w1.acked" | wc -l) inserts before the kill"
log "PLAYED failover controller: dc-a lost; promote gr-b"
PB=$(gprimary b)
dr_stop_channel "$B"
offline OFF "$B"
marker b dc-b
T1=$(now)
writer w2 "$PB" 200001 100000
until_ok 30 test -s "$OUT/w2.acked"
T2=$(now)
result "kill to gr-b writable: $(elapsed $T0 $T1) s; kill to first acknowledged write: $(elapsed $T0 $T2) s (excludes failure DETECTION: the played controller acts at once)"
result "unplanned loss: w1 acknowledged $(sort -u "$OUT/w1.acked" | wc -l) ids, $(missing w1 $PB) absent on gr-b"
sleep 10

log "intra-DC failure in the active DC: kill the gr-b primary $PB, a member takes over"
T5=$(now)
docker kill "$(c $PB)" >/dev/null
for i in $(seq 1 60); do
    np=$(gprimary b 2>/dev/null)
    [ -n "${np:-}" ] && [ "$np" != "$PB" ] && break
    sleep 1
done
T6=$(now)
result "gr-b lost its primary $PB: group elected $np after $(elapsed $T5 $T6) s (inside the DC, no controller involved; clients must reconnect)"
docker start "$(c $PB)" >/dev/null
until_ok 120 bash -c "[ \"$(state $PB)\" = ONLINE ]"
say "$PB state after restart: $(state $PB)"
docker stop "$NET-w2" >/dev/null 2>&1
sleep 1
PB=$(gprimary b)
writer w2b "$PB" 400001 100000
sleep 10
docker stop "$NET-w2b" >/dev/null 2>&1

log "DC-A RETURNS (stale marker says dc-a: it starts open)"
H2D start-dc "$NET" "$MD" dc-a
for i in $(seq 1 100); do
    [ "$(online a)" = 3 ] && break
    sleep 3
done
say "gr-a after complete outage: online=$(online a) primary=$(gprimary a) offline_mode=$(my $(gprimary a) 'select @@offline_mode')"
PA=$(gprimary a)
my $PA "insert into app.t select 900000+seq, 'ghost' from (select row_number() over () seq from information_schema.columns limit 100) x" >/dev/null
GH=$(my $PA "select count(*) from app.t where src='ghost'")
result "UNSAFE case: the returning old DC accepted $GH divergent writes because its marker was stale (offline_mode was OFF)"
A_EX=$(my $PA "select @@gtid_executed" | tr -d '\n')
PBn=$(gprimary b)
ERR=$(my $PBn "select gtid_subtract('$A_EX', @@gtid_executed)" | tr -d '\n')
result "errant transactions on gr-a (not on gr-b): ${ERR:-none}"
log "remediation: fence gr-a, re-clone every gr-a member from gr-b (CLONE), regroup, subscribe it to gr-b"
offline ON "$A"
for p in $A; do my $p "stop group_replication" >/dev/null; done
for p in $A; do
    # stop_group_replication leaves the member super_read_only, and CLONE needs a writable recipient
    my $p "set global super_read_only=OFF; set global read_only=OFF; set persist group_replication_start_on_boot=OFF; set global clone_valid_donor_list='$PBn.$DOM:3306'" >/dev/null
    say "$p: $(dx $p mysql -uroot -p$PW -h127.0.0.1 -e "clone instance from 'repl'@'$PBn.$DOM':3306 identified by '$PW'" 2>&1 | grep -v 'Using a password' | cut -c1-120)  (the restart error is expected: no supervisor in the pod; the container restart below completes the clone)"
done
for p in $A; do my $p "set persist group_replication_start_on_boot=ON" >/dev/null; done
# regroup: the agent in each pod sees a complete outage and bootstraps the member with the most data
for p in $A; do docker restart -t 1 "$(c $p)" >/dev/null; done
for i in $(seq 1 100); do
    [ "$(online a)" = 3 ] && break
    sleep 3
done
say "gr-a regrouped: online=$(online a) primary=$(gprimary a)"
dr_channel a b
sleep 10
say "gr-a rows $(my $(gprimary a) 'select count(*) from app.t'), ghost rows left: $(my $(gprimary a) "select count(*) from app.t where src='ghost'")"
result "after clone: gr-a holds ghost rows: $(my $(gprimary a) "select count(*) from app.t where src='ghost'") (divergent writes discarded), and replicates from gr-b: $(my $(gprimary a) "select service_state from performance_schema.replication_connection_status where channel_name='dr'")"

log "PLANNED switchover back to dc-a"
docker stop "$NET-w2b" "$NET-w2" >/dev/null 2>&1
writer w3 "$(gprimary b)" 500001 100000
sleep 15
T3=$(now)
offline ON "$B"
marker a dc-a
marker b dc-a
docker stop "$NET-w3" >/dev/null 2>&1
BEX=$(my $(gprimary b) "select @@gtid_executed" | tr -d '\n')
PA=$(gprimary a)
my $PA "select wait_for_executed_gtid_set('$BEX', 60)" >/dev/null
dr_stop_channel "$A"
offline OFF "$A"
T4=$(now)
dr_channel b a
result "planned switchover dc-b to dc-a: write outage $(elapsed $T3 $T4) s (writes refused from the offline_mode flip until gr-a is open)"
writer w4 "$PA" 600001 3000
sleep 15
result "planned switchover: w3 acknowledged $(sort -u "$OUT/w3.acked" | wc -l) ids, $(missing w3 $PA) absent on gr-a (expected 0)"

log "final consistency across all six pods"
sleep 10
F0=$(fingerprint $(gprimary a))
ok=1
for p in $A $B; do
    f=$(fingerprint $p)
    say "$p: $f  state=$(state $p)"
    [ "$f" = "$F0" ] || ok=0
done
result "all six members hold identical data (count + md5 of ids): $([ $ok = 1 ] && echo YES || echo NO)"
summary
