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

# Docker rehearsal of design/03-kafka.md: two independent three-broker KRaft clusters and one
# MirrorMaker 2 per DC (the one in the passive DC mirrors). DC kill, consumer-group continuity,
# the stranded tail on return, rebuild, and a planned switchover back, with counts.
# PLAYED: the failover controller (the active-DC marker flips and the client re-pointing).
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/rlib.sh"
rh_init kafka 03-kafka
trap '[ -n "${KEEP:-}" ] || rh_cleanup' EXIT
rh_cleanup

DOM=kafka-pods.demo.svc.slice.local
BA="kafka-0.$DOM:9092,kafka-1.$DOM:9092,kafka-2.$DOM:9092"
BB="kafka-3.$DOM:9092,kafka-4.$DOM:9092,kafka-5.$DOM:9092"
KB=/opt/kafka/bin
marker() { echo "$2" >"$DCDR_STATE/rehearse/$NET/dc-$1/ConfigMap/kafka-active/active-dc"; }
kcli() { docker run --rm --user 0 --network "$NET" --label petset-rehearse="$NET" -v "$OUT:/out" --entrypoint "" apache/kafka:3.9.1 "$@"; }
producer() { # <name> <bootstrap> <prefix> <n>: acks=all, 50/s, JSON per acknowledged record to $OUT/<name>.log
    docker rm -f "$NET-$1" >/dev/null 2>&1
    docker run -d --name "$NET-$1" --user 0 --network "$NET" --label petset-rehearse="$NET" -v "$OUT:/out" --entrypoint "" apache/kafka:3.9.1 \
        bash -c "$KB/kafka-verifiable-producer.sh --bootstrap-server $2 --topic orders --max-messages $4 --throughput 50 --acks -1 --value-prefix $3 >/out/$1.log 2>/out/$1.err" >/dev/null
}
acked() { grep producer_send_success "$OUT/$1.log" | sed -E 's/.*"value":"([^"]+)".*/\1/' | sort -u; }
dump() { # <bootstrap> <file>: every value in topic orders (from the beginning)
    kcli bash -c "$KB/kafka-console-consumer.sh --bootstrap-server $1 --topic orders --from-beginning --timeout-ms 20000 --property print.value=true 2>/dev/null" | sort >"$2"
}
endoffsets() { kcli $KB/kafka-get-offsets.sh --bootstrap-server $1 --topic orders --time latest 2>/dev/null | awk -F: '{s+=$3} END{print s+0}'; }
brokers() { kcli $KB/kafka-broker-api-versions.sh --bootstrap-server $1 2>/dev/null | grep -c "^kafka-.*id:"; }

log "deploy: 6 brokers (two KRaft clusters) + 2 MirrorMaker 2 pods from design/manifests/03-kafka"
H2D up "$NET" "$MD"
for i in $(seq 1 100); do
    [ "$(brokers $BA)" = 3 ] && [ "$(brokers $BB)" = 3 ] && break
    sleep 3
done
say "cluster A brokers: $(brokers $BA), cluster B brokers: $(brokers $BB)"
[ "$(brokers $BA)" = 3 ] && [ "$(brokers $BB)" = 3 ] || {
    docker logs "$(c kafka-0)" 2>&1 | tail -15
    exit 1
}
kcli $KB/kafka-topics.sh --bootstrap-server $BA --create --topic orders --partitions 6 --replication-factor 3 --config min.insync.replicas=2 2>&1 | tail -1
sleep 25
say "mm2-1 (dc-b, passive) log: $(docker logs "$(c mm2-1)" 2>&1 | grep -E 'mm2:' | tail -1)"
say "topics on B after mirroring starts: $(kcli $KB/kafka-topics.sh --bootstrap-server $BB --list 2>/dev/null | tr '\n' ' ')"

log "steady state: producer p1 (acks=all, 50/s) and consumer group g1 on cluster A"
producer p1 "$BA" 1 100000
docker run -d --name "$NET-c1" --user 0 --network "$NET" --label petset-rehearse="$NET" -v "$OUT:/out" --entrypoint "" apache/kafka:3.9.1 \
    bash -c "$KB/kafka-console-consumer.sh --bootstrap-server $BA --topic orders --group g1 --from-beginning --property print.value=true --consumer-property auto.commit.interval.ms=1000 >/out/c1.log 2>/dev/null" >/dev/null
sleep 25
say "A end offsets: $(endoffsets $BA), B end offsets: $(endoffsets $BB) (mirror lag in records: $(($(endoffsets $BA) - $(endoffsets $BB))))"
say "group g1 on A: $(kcli $KB/kafka-consumer-groups.sh --bootstrap-server $BA --describe --group g1 2>/dev/null | awk 'NR>2{l+=$6;c+=$4} END{print "committed="c" lag="l}')"
say "group g1 on B (synced by MM2): $(kcli $KB/kafka-consumer-groups.sh --bootstrap-server $BB --describe --group g1 2>/dev/null | awk 'NR>2{c+=$4} END{print "committed="c+0}')"

log "UNPLANNED: kill every pod of dc-a (brokers and mm2-0)"
T0=$(now)
H2D stop-dc "$NET" "$MD" dc-a
docker kill "$NET-p1" "$NET-c1" >/dev/null 2>&1
log "PLAYED failover controller: dc-b becomes active; clients move to cluster B"
marker b dc-b
producer p2 "$BB" 2 100000
until_ok 90 bash -c "grep -q producer_send_success $OUT/p2.log"
T1=$(now)
result "kill to first acknowledged write on cluster B (clients re-pointed at once by the played controller): $(elapsed $T0 $T1) s (no promotion step: cluster B was already writable)"
acked p1 >"$OUT/p1.acked"
say "p1 acknowledged $(wc -l <"$OUT/p1.acked") records on A before the kill"
sleep 20
dump "$BB" "$OUT/B.values"
LOST=$(comm -23 "$OUT/p1.acked" "$OUT/B.values" | wc -l)
result "unplanned loss: p1 had $(wc -l <"$OUT/p1.acked") acknowledged records on A, $LOST are absent on B (the un-mirrored tail; MM2 is asynchronous)"

log "consumer group g1 resumes on cluster B from the offsets MM2 synced"
sort -u "$OUT/c1.log" >"$OUT/c1.values"
docker run -d --name "$NET-c2" --user 0 --network "$NET" --label petset-rehearse="$NET" -v "$OUT:/out" --entrypoint "" apache/kafka:3.9.1 \
    bash -c "$KB/kafka-console-consumer.sh --bootstrap-server $BB --topic orders --group g1 --property print.value=true --consumer-property auto.offset.reset=earliest >/out/c2.log 2>/dev/null" >/dev/null
sleep 20
sort -u "$OUT/c2.log" >"$OUT/c2.values"
dump "$BB" "$OUT/B.values"
GAP=$(comm -23 "$OUT/B.values" <(sort -u "$OUT/c1.values" "$OUT/c2.values") | wc -l)
DUP=$(comm -12 "$OUT/c1.values" "$OUT/c2.values" | wc -l)
result "g1 on A consumed $(wc -l <"$OUT/c1.values") values before the kill; after the move to B it re-read $DUP of them (duplicates, at-least-once) and $GAP of B's records were never delivered to g1 (gaps)"
docker kill "$NET-c2" >/dev/null 2>&1

log "DC-A RETURNS (its marker is stale, so mm2-0 stays idle: it must not mirror into stale topics)"
sleep 5
H2D start-dc "$NET" "$MD" dc-a
for i in $(seq 1 100); do
    [ "$(brokers $BA)" = 3 ] && break
    sleep 3
done
say "cluster A brokers back: $(brokers $BA)"
dump "$BA" "$OUT/A.values"
STR=$(comm -23 "$OUT/A.values" "$OUT/B.values" | wc -l)
result "on return, cluster A holds $STR records that B never received (stranded tail; they were acknowledged to p1 but not mirrored)"
say "mm2-0 (dc-a) says: $(docker logs "$(c mm2-0)" 2>&1 | grep 'mm2:' | tail -1)"
log "rebuild A as a mirror of B: delete the stale topic, flip dc-a's marker so mm2-0 mirrors B to A"
kcli $KB/kafka-topics.sh --bootstrap-server $BA --delete --topic orders 2>&1 | tail -1
sleep 8
marker a dc-b
sleep 40
dump "$BA" "$OUT/A.values"
dump "$BB" "$OUT/B.values"
say "A and B now: $(wc -l <"$OUT/A.values") / $(wc -l <"$OUT/B.values") records; A minus B: $(comm -23 "$OUT/A.values" "$OUT/B.values" | wc -l); B minus A: $(comm -13 "$OUT/A.values" "$OUT/B.values" | wc -l)"
result "after rebuild, cluster A is a copy of B: $([ "$(comm -3 "$OUT/A.values" "$OUT/B.values" | wc -l)" = 0 ] && echo identical || echo DIFFERENT)"

log "PLANNED switchover back to dc-a: drain, wait for lag 0, reset MM2 state of the reverse direction, flip"
docker kill "$NET-p2" >/dev/null 2>&1
sleep 3
for i in $(seq 1 60); do
    [ "$(endoffsets $BA)" = "$(endoffsets $BB)" ] && break
    sleep 2
done
say "end offsets A=$(endoffsets $BA) B=$(endoffsets $BB)"
T3=$(now)
# MM2 keeps its source offsets in topics on the target cluster; the A-to-B direction has stale ones in B
kcli $KB/kafka-topics.sh --bootstrap-server $BB --delete --topic mm2-offsets.dcb.internal 2>&1 | tail -1
marker a dc-a
marker b dc-a
sleep 30
producer p3 "$BA" 3 3000
until_ok 90 bash -c "grep -q producer_send_success $OUT/p3.log"
T4=$(now)
result "planned switchover to dc-a: producers stopped to first acknowledged write on A $(elapsed $T3 $T4) s (includes a 30 s fixed wait for mm2-1 to start at the log end)"
sleep 40
dump "$BA" "$OUT/A.values"
dump "$BB" "$OUT/B.values"
acked p3 >"$OUT/p3.acked"
say "p3 acknowledged $(wc -l <"$OUT/p3.acked"); on A: $(grep -c '^3\.' "$OUT/A.values"), on B: $(grep -c '^3\.' "$OUT/B.values")"
result "final: A has $(wc -l <"$OUT/A.values") records ($(sort "$OUT/A.values" | uniq -d | wc -l) duplicates), B has $(wc -l <"$OUT/B.values") ($(sort "$OUT/B.values" | uniq -d | wc -l) duplicates); records on A not on B: $(comm -23 <(sort -u "$OUT/A.values") <(sort -u "$OUT/B.values") | wc -l), on B not on A: $(comm -13 <(sort -u "$OUT/A.values") <(sort -u "$OUT/B.values") | wc -l)"
summary
