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

# Real-cluster test of design/02-mysql.md. Needs the test bed (../setup.sh).
# REAL: kind, OCM, the petset controller from this tree, the design's manifests and pod script,
# mysql:8.4 with Group Replication, the kill of a whole Member (docker kill of its node).
# PLAYED: the failover controller (marker writes, channel setup and promotion in the dr_* and
# offline functions below) and the cross-cluster network and DNS.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/klib.sh"
k_init mysql 02-mysql

PW=change-me
DOM=mysql-pods.demo.svc.slice.local
GA=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
GB=bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb
my() {
    local p=$1
    shift
    if [ -n "${MYERR:-}" ]; then px "$p" mysql -uroot -p$PW -h127.0.0.1 -Nse "$*" 2>&1 | grep -v "Using a password"; else px "$p" mysql -uroot -p$PW -h127.0.0.1 -Nse "$*" 2>/dev/null; fi
}
isonline() { [ "$(state "$1")" = ONLINE ]; }
state() { my "$1" "select member_state from performance_schema.replication_group_members where member_id=@@server_uuid" || echo DOWN; }
gprimary() { # <a|b>: the primary of one group, from any live member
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
online() {
    local p
    p=$(gprimary $1) || {
        echo 0
        return
    }
    my "$p" "select count(*) from performance_schema.replication_group_members where member_state='ONLINE'"
}
fingerprint() { my "$1" "set session group_concat_max_len=100000000; select concat(count(*),' ',coalesce(md5(group_concat(id order by id)),'-')) from app.t"; }
writer() { # <name> <pod> <start> <count>: app user, 50 inserts/s through the pod's own client
    stream "$1" "$2" env N="$1" S="$3" C="$4" PW=$PW bash -c '
      for ((i=S;i<S+C;i++)); do echo "insert into t(id,src) values ($i,'"'"'$N'"'"'); select $i;"; sleep 0.02; done |
        stdbuf -oL mysql -uapp -p$PW -h127.0.0.1 -N app'
}
acked() { grep -E '^[0-9]+$' "$OUT/$1.out" | sort -un; }
missing() { # <name> <pod>
    acked "$1" >"$OUT/$1.sorted"
    my "$2" "select id from app.t where src='$1' order by id" | sort -n >"$OUT/$1.on-$2"
    comm -23 "$OUT/$1.sorted" "$OUT/$1.on-$2" | wc -l
}
# PLAYED: define the cross-DC channel on every member of <dst> (a|b), pointing at group <src>, start it on the primary
dr_channel() { # <dst> <src>
    local dst=$1 src=$2 ms uuid srchost dp base p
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
    # and a member that does not have the channel yet is expelled. So the secondaries get the plain channel
    # first (the failover flag is refused on a secondary), then the primary sets the flag for everyone.
    for p in $ms; do
        my $p "stop replica for channel 'dr'" >/dev/null
        my $p "reset replica all for channel 'dr'" >/dev/null
        [ $p = $dp ] || MYERR=1 my $p "change replication source to $base for channel 'dr'"
    done
    MYERR=1 my $dp "change replication source to $base, source_connection_auto_failover=1 for channel 'dr'"
    my $dp "select asynchronous_connection_failover_add_managed('dr','GroupReplication','$uuid','$srchost.$DOM',3306,'',80,60)" >/dev/null
    my $dp "start replica for channel 'dr'"
}
dr_stop_channel() {
    local p
    for p in $1; do
        my $p "stop replica for channel 'dr'" >/dev/null
        my $p "reset replica all for channel 'dr'" >/dev/null
    done
}
offline() {
    local p
    for p in $2; do my $p "set persist offline_mode=$1" >/dev/null; done
}
A="mysql-0 mysql-1 mysql-2"
B="mysql-3 mysql-4 mysql-5"

log "deploy: 6 pods, two groups of three (design/manifests/02-mysql)"
deploy a b
for i in $(seq 1 200); do
    [ "$(online a)" = 3 ] && [ "$(online b)" = 3 ] && break
    sleep 3
done
say "gr-a online=$(online a) primary=$(gprimary a); gr-b online=$(online b) primary=$(gprimary b)"
[ "$(online a)" = 3 ] && [ "$(online b)" = 3 ] || {
    echo "groups did not form"
    for p in mysql-0 mysql-3; do plogs $p | tail -15; done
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

log "UNPLANNED: power off the whole dc-a cluster"
T0=$(now)
stop_dc a
sleep 1
say "w1 was told $(acked w1 | wc -l) inserts were committed"
log "PLAYED failover controller: dc-a lost; promote gr-b"
PB=$(gprimary b)
dr_stop_channel "$B"
offline OFF "$B"
set_marker b dc-b
T1=$(now)
writer w2 "$PB" 200001 100000
until_ok 30 bash -c "grep -qE '^[0-9]+\$' $OUT/w2.out"
T2=$(now)
result "kill to gr-b writable: $(elapsed $T0 $T1) s; kill to first acknowledged write: $(elapsed $T0 $T2) s (excludes failure DETECTION: the played controller acts at once)"
result "unplanned loss: w1 was told $(acked w1 | wc -l) ids were committed, $(missing w1 $PB) absent on gr-b"
sleep 10

log "intra-DC failure in the active DC: kill the gr-b primary $PB, a member takes over"
T5=$(now)
pk "$PB"
for i in $(seq 1 90); do
    np=$(gprimary b 2>/dev/null)
    [ -n "${np:-}" ] && [ "$np" != "$PB" ] && break
    sleep 1
done
T6=$(now)
result "gr-b lost its primary $PB: the group elected ${np:-NONE} after $(elapsed $T5 $T6) s (inside the DC, no controller involved; clients must reconnect)"
until_ok 180 isonline $PB
say "$PB state after the container restart: $(state $PB)"
stopstream w2
PB=$(gprimary b)
writer w2b "$PB" 400001 100000
sleep 10
stopstream w2b

log "DC-A RETURNS (its marker is stale: it starts open)"
start_dc a
for i in $(seq 1 120); do
    [ "$(online a)" = 3 ] && break
    sleep 3
done
say "gr-a after a complete outage: online=$(online a) primary=$(gprimary a) offline_mode=$(my $(gprimary a) 'select @@offline_mode')"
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
    my $p "set global super_read_only=OFF; set global read_only=OFF; set persist group_replication_start_on_boot=OFF; set global clone_valid_donor_list='$PBn.$DOM:3306'" >/dev/null
    say "$p: $(px $p mysql -uroot -p$PW -h127.0.0.1 -e "clone instance from 'repl'@'$PBn.$DOM':3306 identified by '$PW'" 2>&1 | grep -v 'Using a password' | cut -c1-120)  (the restart error is expected: no supervisor; the container restart below completes the clone)"
done
for p in $A; do my $p "set persist group_replication_start_on_boot=ON" >/dev/null; done
for p in $A; do pk $p; done
sleep 10
for i in $(seq 1 120); do
    [ "$(online a)" = 3 ] && break
    sleep 3
done
say "gr-a regrouped: online=$(online a) primary=$(gprimary a)"
dr_channel a b
sleep 10
result "after clone: gr-a holds $(my $(gprimary a) "select count(*) from app.t where src='ghost'") ghost rows (divergent writes discarded) and replicates from gr-b: $(my $(gprimary a) "select service_state from performance_schema.replication_connection_status where channel_name='dr'")"

log "FAILBACK: planned switchover back to dc-a"
writer w3 "$(gprimary b)" 500001 100000
sleep 15
T3=$(now)
offline ON "$B"
set_marker a dc-a
set_marker b dc-a
stopstream w3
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
result "planned switchover: w3 was told $(acked w3 | wc -l) ids were committed, $(missing w3 $PA) absent on gr-a (expected 0)"

log "final consistency across all six pods"
stopstream w4
sleep 20
for p in $A $B; do
    if [ "$(state $p)" != ONLINE ]; then
        result "FINDING: $p is $(state $p) after the failback; its log: $(plogs $p --tail=300 | grep -iE 'error|expel|offline|channel' | tail -n 6 | cut -c1-240 | tr '\n' '|')"
        say "PLAYED agent: give $p the plain channel 'dr' the group carries, then rejoin"
        case $p in mysql-[012]) SRC=mysql-3 ;; *) SRC=mysql-0 ;; esac
        my $p "stop group_replication; reset replica all for channel 'dr'; change replication source to source_user='repl', source_password='$PW' for channel 'group_replication_recovery'; change replication source to source_host='$SRC.$DOM', source_port=3306, source_user='repl', source_password='$PW', source_auto_position=1, get_source_public_key=1 for channel 'dr'; start group_replication" >/dev/null
        until_ok 300 isonline $p
    fi
done
sleep 30
F0=$(fingerprint $(gprimary a))
ok=1
for p in $A $B; do
    f=$(fingerprint $p)
    say "$p: $f  state=$(state $p)"
    [ "$f" = "$F0" ] || ok=0
done
result "all six members hold identical data (count + md5 of ids): $([ $ok = 1 ] && echo YES || echo NO)"
summary
