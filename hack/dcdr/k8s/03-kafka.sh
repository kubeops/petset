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

# Real-cluster test of design/03-kafka.md. Needs the test bed (../setup.sh).
# REAL: kind, OCM, the petset controller from this tree, the design's manifests and pod scripts,
# apache/kafka:3.9.1 (two KRaft clusters and MirrorMaker 2), the kill of a whole Member.
# PLAYED: the failover controller (marker writes, client re-pointing) and the cross-cluster
# network and DNS. Clients (producer, consumer, topic tools) run inside a Kafka pod.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/klib.sh"
k_init kafka 03-kafka
played "the failover controller: the active-DC marker writes, moving the clients to the surviving cluster, the stale-topic deletion and the MirrorMaker 2 offsets-topic reset of the document (the operator steps)"
played "the cross-cluster pod network (static routes between the kind node containers) and the cross-cluster DNS (one dnsmasq); production uses a slice or mesh"
played "the third location dc-w is the hub cluster itself and holds no pod here; the failover controller's Lease and its etcd third vote were not run"
played "the clients: producer, consumer and topic tools run inside a Kafka pod and record only what Kafka acknowledged"

DOM=kafka-pods.demo.svc.slice.local
BA="kafka-0.$DOM:9092,kafka-1.$DOM:9092,kafka-2.$DOM:9092"
BB="kafka-3.$DOM:9092,kafka-4.$DOM:9092,kafka-5.$DOM:9092"
KB=/opt/kafka/bin
# kc <pod> <tool> args: a Kafka CLI tool in a broker pod
kc() {
    local p=$1 t=$2
    shift 2
    px "$p" $KB/$t "$@"
}
producer() { # <name> <pod> <bootstrap> <prefix> <n>: acks=all, 50/s; one JSON line per acknowledged record
    stream "$1" "$2" $KB/kafka-verifiable-producer.sh --bootstrap-server "$3" --topic orders --max-messages "$5" --throughput 50 --acks -1 --value-prefix "$4"
}
acked() { grep producer_send_success "$OUT/$1.out" | sed -E 's/.*"value":"([^"]+)".*/\1/' | sort -u; }
dump() { # <pod> <bootstrap> <file>: every value in topic orders (from the beginning)
    kc "$1" kafka-console-consumer.sh --bootstrap-server "$2" --topic orders --from-beginning --timeout-ms 20000 --property print.value=true 2>/dev/null | sort >"$3"
}
endoffsets() { kc "$1" kafka-get-offsets.sh --bootstrap-server "$2" --topic orders --time latest 2>/dev/null | awk -F: '{s+=$3} END{print s+0}'; }
brokers() { kc "$1" kafka-broker-api-versions.sh --bootstrap-server "$2" 2>/dev/null | grep -c "^kafka-.*id:"; }

log "deploy: 6 brokers (two KRaft clusters) + 2 MirrorMaker 2 pods from design/manifests/03-kafka"
deploy a b
for i in $(seq 1 200); do
    [ "$(brokers kafka-0 $BA)" = 3 ] && [ "$(brokers kafka-3 $BB)" = 3 ] && break
    sleep 3
done
say "cluster A brokers: $(brokers kafka-0 $BA), cluster B brokers: $(brokers kafka-3 $BB)"
[ "$(brokers kafka-0 $BA)" = 3 ] && [ "$(brokers kafka-3 $BB)" = 3 ] || {
    plogs kafka-0 | tail -15
    die "the two KRaft clusters did not reach three brokers each"
}
expect_pods a kafka-0 kafka-1 kafka-2 mm2-0
expect_pods b kafka-3 kafka-4 kafka-5 mm2-1
expect_pods w
check "boot: each cluster has three brokers" "$(brokers kafka-0 $BA)$(brokers kafka-3 $BB)" 33
kc kafka-0 kafka-topics.sh --bootstrap-server $BA --create --topic orders --partitions 6 --replication-factor 3 --config min.insync.replicas=2 2>&1 | tail -1
sleep 30
say "mm2-1 (dc-b, passive) log: $(plogs mm2-1 | grep -E 'mm2:' | tail -1)"
say "topics on B after mirroring starts: $(kc kafka-3 kafka-topics.sh --bootstrap-server $BB --list 2>/dev/null | tr '\n' ' ')"

log "steady state: producer p1 (acks=all, 50/s) and consumer group g1 on cluster A"
producer p1 kafka-0 "$BA" 1 100000
stream c1 kafka-1 $KB/kafka-console-consumer.sh --bootstrap-server "$BA" --topic orders --group g1 --from-beginning --property print.value=true --consumer-property auto.commit.interval.ms=1000
sleep 25
check_ge "replication: MirrorMaker 2 copied the records of the first 25 s to cluster B" "$(endoffsets kafka-3 $BB)" 100
say "A end offsets: $(endoffsets kafka-0 $BA), B end offsets: $(endoffsets kafka-3 $BB) (mirror lag in records: $(($(endoffsets kafka-0 $BA) - $(endoffsets kafka-3 $BB))))"
say "group g1 on A: $(kc kafka-0 kafka-consumer-groups.sh --bootstrap-server $BA --describe --group g1 2>/dev/null | awk 'NR>2{l+=$6;c+=$4} END{print "committed="c" lag="l}')"
say "group g1 on B (synced by MM2): $(kc kafka-3 kafka-consumer-groups.sh --bootstrap-server $BB --describe --group g1 2>/dev/null | awk 'NR>2{c+=$4} END{print "committed="c+0}')"

log "UNPLANNED: power off the whole dc-a cluster (brokers and mm2-0)"
LAG0=$(($(acked p1 | wc -l) - $(endoffsets kafka-3 $BB)))
((LAG0 < 0)) && LAG0=0
T0=$(now)
stop_dc a
sleep 1
log "PLAYED failover controller: dc-b becomes active; clients move to cluster B"
set_marker b dc-b
producer p2 kafka-3 "$BB" 2 1500
until_ok 90 bash -c "grep -q producer_send_success $OUT/p2.out"
T1=$(now)
check_ok "unplanned loss: cluster B acknowledged a write after the loss of dc-a" grep -q producer_send_success "$OUT/p2.out"
result "kill to first acknowledged write on cluster B (clients re-pointed at once by the played controller): $(elapsed $T0 $T1) s (no promotion step: cluster B was already writable)"
acked p1 >"$OUT/p1.acked"
say "p1 had $(wc -l <"$OUT/p1.acked") records acknowledged on A before the kill"
sleep 20
dump kafka-3 "$BB" "$OUT/B.values"
LOST=$(comm -23 "$OUT/p1.acked" "$OUT/B.values" | wc -l)
check_le "unplanned loss: acknowledged records absent on B stay within the un-mirrored tail (measured lag $LAG0 + allowance $TAIL_ALLOW)" "$LOST" $((LAG0 + TAIL_ALLOW))
result "unplanned loss: p1 had $(wc -l <"$OUT/p1.acked") acknowledged records on A, $LOST are absent on B (the un-mirrored tail; MM2 is asynchronous)"

log "consumer group g1 resumes on cluster B from the offsets MM2 synced"
stopstream c1
sort -u "$OUT/c1.out" >"$OUT/c1.values"
stream c2 kafka-4 $KB/kafka-console-consumer.sh --bootstrap-server "$BB" --topic orders --group g1 --property print.value=true --consumer-property auto.offset.reset=earliest
sleep 20
sort -u "$OUT/c2.out" >"$OUT/c2.values"
dump kafka-3 "$BB" "$OUT/B.values"
GAP=$(comm -23 "$OUT/B.values" <(sort -u "$OUT/c1.values" "$OUT/c2.values") | wc -l)
DUP=$(comm -12 "$OUT/c1.values" "$OUT/c2.values" | wc -l)
check "consumer group g1 moved to B: no record of B was skipped (at-least-once, duplicates allowed)" "$GAP" 0
result "g1 on A consumed $(wc -l <"$OUT/c1.values") values before the kill; after the move to B it re-read $DUP of them (duplicates, at-least-once) and $GAP of B's records were never delivered to g1 (gaps)"
stopstream c2

log "DC-A RETURNS (its marker is stale, so mm2-0 stays idle: it must not mirror into stale topics)"
sleep 5
start_dc a
for i in $(seq 1 120); do
    [ "$(brokers kafka-0 $BA)" = 3 ] && break
    sleep 3
done
say "cluster A brokers back: $(brokers kafka-0 $BA)"
dump kafka-0 "$BA" "$OUT/A.values"
STR=$(comm -23 "$OUT/A.values" "$OUT/B.values" | wc -l)
result "on return, cluster A holds $STR records that B never received (stranded tail; they were acknowledged to p1 but not mirrored)"
# the stale marker says dc-a is active, so mm2-0 must not mirror: nothing from A's stranded tail may appear on B
comm -23 "$OUT/A.values" "$OUT/B.values" >"$OUT/stranded.values"
sleep 20
dump kafka-3 "$BB" "$OUT/B2.values"
check "return of dc-a with a stale marker: the returning cluster's stranded records were not mirrored into B (vacuous when none were stranded: $(wc -l <"$OUT/stranded.values"))" "$(comm -12 "$OUT/stranded.values" "$OUT/B2.values" | wc -l)" 0
# a canary only cluster A has (the stale marker lets A accept it): idle mm2-0 must not carry it into B, so no second writer reaches B
kc kafka-0 kafka-verifiable-producer.sh --bootstrap-server "$BA" --topic orders --max-messages 1 --acks -1 --value-prefix 9 >/dev/null 2>&1
sleep 25
dump kafka-0 "$BA" "$OUT/A3.values"
dump kafka-3 "$BB" "$OUT/B3.values"
check "return of dc-a: a canary written to the stale cluster A is on A" "$(grep -c '^9\.' "$OUT/A3.values")" 1
check "return of dc-a: the idle mm2-0 did not carry the canary into B" "$(grep -c '^9\.' "$OUT/B3.values")" 0
say "mm2-0 (dc-a) says: $(plogs mm2-0 | grep 'mm2:' | tail -1)"
log "rebuild A as a mirror of B: delete the stale topic, flip dc-a's marker so mm2-0 mirrors B to A"
kc kafka-0 kafka-topics.sh --bootstrap-server $BA --delete --topic orders 2>&1 | tail -1
sleep 8
set_marker a dc-b backfill
for i in $(seq 1 90); do
    [ "$(endoffsets kafka-0 $BA)" = "$(endoffsets kafka-3 $BB)" ] && [ "$(endoffsets kafka-3 $BB)" != 0 ] && break
    sleep 4
done
say "rebuild: A end offsets $(endoffsets kafka-0 $BA), B $(endoffsets kafka-3 $BB) after $i polls"
set_marker a dc-b
dump kafka-0 "$BA" "$OUT/A.values"
dump kafka-3 "$BB" "$OUT/B.values"
say "A and B now: $(wc -l <"$OUT/A.values") / $(wc -l <"$OUT/B.values") records; A minus B: $(comm -23 "$OUT/A.values" "$OUT/B.values" | wc -l); B minus A: $(comm -13 "$OUT/A.values" "$OUT/B.values" | wc -l)"
check_le "rebuild: mirroring created no record (B holds no more than the producers wrote: a bigger number is a mirror loop)" "$(endoffsets kafka-3 $BB)" $(($(acked p1 | wc -l) + $(acked p2 | wc -l) + 10))
check "rebuild: cluster A is an identical copy of B" "$(comm -3 "$OUT/A.values" "$OUT/B.values" | wc -l)" 0
result "after rebuild, cluster A is a copy of B: $([ "$(comm -3 "$OUT/A.values" "$OUT/B.values" | wc -l)" = 0 ] && echo identical || echo DIFFERENT)"

log "FAILBACK: planned switchover to dc-a: drain, wait for lag 0, reset MM2 state of the reverse direction, flip"
stopstream p2
sleep 3
for i in $(seq 1 60); do
    [ "$(endoffsets kafka-0 $BA)" = "$(endoffsets kafka-3 $BB)" ] && break
    sleep 2
done
say "end offsets A=$(endoffsets kafka-0 $BA) B=$(endoffsets kafka-3 $BB)"
T3=$(now)
kc kafka-3 kafka-topics.sh --bootstrap-server $BB --delete --topic mm2-offsets.dca.internal 2>&1 | tail -1
set_marker a dc-a
set_marker b dc-a
sleep 70
# Producers may resume only once mm2-1 is mirroring A to B again: with offset reset "latest" a record
# written to A before the mirror starts reading is never copied (a run with a slow mm2-1 lost 258 of 3000).
# The heartbeat topic that MM2 mirrors (dca.heartbeats on B) advancing is the evidence that it runs.
HB() { kc kafka-3 kafka-get-offsets.sh --bootstrap-server "$BB" --topic dca.heartbeats --time latest 2>/dev/null | awk -F: '{s+=$3} END{print s+0}'; }
for i in $(seq 1 30); do
    h0=$(HB)
    sleep 8
    [ "$(HB)" -gt "$h0" ] && break
done
check "failback: the mirror A to B is running before producers resume (heartbeats advance on B)" "$([ "$(HB)" -gt "$h0" ] && echo yes || echo no)" yes
producer p3 kafka-0 "$BA" 3 3000
until_ok 90 bash -c "grep -q producer_send_success $OUT/p3.out"
T4=$(now)
check_ok "failback: cluster A acknowledged a write after the switchover" grep -q producer_send_success "$OUT/p3.out"
result "planned switchover to dc-a: producers stopped to first acknowledged write on A $(elapsed $T3 $T4) s (includes a fixed 70 s wait for the markers to reach the pods and mm2-1 to restart)"
T5=$(now)
for i in $(seq 1 90); do
    [ "$(endoffsets kafka-0 $BA)" = "$(endoffsets kafka-3 $BB)" ] && break
    sleep 4
done
result "mirror A to B caught up $(elapsed $T4 $(now)) s after the first write on A (end offsets A=$(endoffsets kafka-0 $BA) B=$(endoffsets kafka-3 $BB))"
dump kafka-0 "$BA" "$OUT/A.values"
dump kafka-3 "$BB" "$OUT/B.values"
acked p3 >"$OUT/p3.acked"
say "p3 acknowledged $(wc -l <"$OUT/p3.acked"); on A: $(grep -c '^3\.' "$OUT/A.values"), on B: $(grep -c '^3\.' "$OUT/B.values")"
check "final: no record of A is missing on B" "$(comm -23 <(sort -u "$OUT/A.values") <(sort -u "$OUT/B.values") | wc -l)" 0
check "final: no record of B is missing on A" "$(comm -13 <(sort -u "$OUT/A.values") <(sort -u "$OUT/B.values") | wc -l)" 0
# MM2 and the producer are at-least-once: a mirror restart (every marker change restarts it) can copy the
# uncommitted tail again. One run of five showed 1 duplicated record on both sides (value 2.463, acknowledged once
# by its producer). The bound is one MM2 offset-commit interval of the 50/s producers (10 s, 500 records).
check_le "final: duplicated records on A and B stay within one MM2 offset-commit interval (at-least-once; none is lost)" "$(($(sort "$OUT/A.values" | uniq -d | wc -l) + $(sort "$OUT/B.values" | uniq -d | wc -l)))" 500
check "failback: every record p3 was told was acknowledged is on A and on B" "$(comm -23 "$OUT/p3.acked" <(sort -u "$OUT/A.values") | wc -l)$(comm -23 "$OUT/p3.acked" <(sort -u "$OUT/B.values") | wc -l)" 00
result "final: A has $(wc -l <"$OUT/A.values") records ($(sort "$OUT/A.values" | uniq -d | wc -l) duplicates), B has $(wc -l <"$OUT/B.values") ($(sort "$OUT/B.values" | uniq -d | wc -l) duplicates); records on A not on B: $(comm -23 <(sort -u "$OUT/A.values") <(sort -u "$OUT/B.values") | wc -l), on B not on A: $(comm -13 <(sort -u "$OUT/A.values") <(sort -u "$OUT/B.values") | wc -l)"
summary
