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
played "the order of the two markers of a planned switchover (the old mirror is told to stop and the controller waits until the pod says it stopped, then the new mirror is started); a real controller reads the pod state"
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
# nrec <pod> <bootstrap> [cap]: the number of records of topic orders a read_committed consumer receives. End offsets
# are NOT record counts any more: the mirror writes in transactions (exactly-once source support), and every
# transaction leaves a commit marker that takes one offset in each partition it wrote, so the mirrored side's
# end offset runs ahead of the source's by the number of transactions. The read stops at <cap> records (default
# 20000, far above any honest count of this case): a consumer that is still being fed (a producer running, or a
# mirror loop) never goes idle, and a count that hangs is no count. A count that cannot be read is logged in
# nrec.errors (and asserted empty at the end), never reported as zero.
nrec() {
    local out n try cap=${3:-20000}
    for try in 1 2 3; do
        out=$(kc "$1" kafka-console-consumer.sh --bootstrap-server "$2" --topic orders --from-beginning --timeout-ms 6000 --max-messages $cap --isolation-level read_committed --property print.value=true 2>&1 >/dev/null)
        n=$(sed -n 's/.*Processed a total of \([0-9]*\) messages.*/\1/p' <<<"$out" | tail -1)
        [ -n "$n" ] && {
            echo "$n"
            return
        }
    done
    echo "count of $1 failed" >>"$OUT/nrec.errors"
    echo 0
}
poff() { kc "$1" kafka-get-offsets.sh --bootstrap-server "$2" --topic orders --time latest 2>/dev/null | awk -F: '{print $2":"$3}' | sort -t: -k1n; } # partition:end offset (cluster A only: its writers are not transactional)
# herders <pod>: the herders of the pod's CURRENT mirror process (the lines since its last launch)
herders() { plogs "$1" | awk '/^mm2: .* is passive/{n=0; l=""} /creating herder for/{n++; l=l" "$(NF-1)} END{print n l}'; }
# canary_round <n>: write 36 keyed canaries (one value prefix per round) into orders on cluster A through the
# surviving client path; prints nothing, returns 0 when every partition of A received at least one
canary_round() {
    px kafka-0 bash -c "for i in \$(seq 0 35); do echo k\$i:c$1.\$i; done | $KB/kafka-console-producer.sh --bootstrap-server $BA --topic orders --producer-property acks=all --property parse.key=true --property key.separator=:" >/dev/null 2>&1
}
# dump_b_count <grep pattern>: how many values on cluster B match (read_committed, from the beginning)
dump_b_count() { kc kafka-3 kafka-console-consumer.sh --bootstrap-server "$BB" --topic orders --from-beginning --timeout-ms 5000 --isolation-level read_committed --property print.value=true 2>/dev/null | grep -c "$1"; }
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
# the launch is restricted to the pod's own target cluster (--clusters): without it MirrorMaker also builds the
# reverse herder, which joins the Connect group of the other DC's flow and can run its stored config as a rogue mirror
for i in $(seq 1 30); do
    [ "$(herders mm2-1)" = "1 dca->dcb" ] && break
    sleep 3
done
check "mm2-1 runs exactly one herder, the flow it owns (dca->dcb)" "$(herders mm2-1)" "1 dca->dcb"
say "topics on B after mirroring starts: $(kc kafka-3 kafka-topics.sh --bootstrap-server $BB --list 2>/dev/null | tr '\n' ' ')"

log "steady state: producer p1 (acks=all, 50/s) and consumer group g1 on cluster A"
producer p1 kafka-0 "$BA" 1 100000
stream c1 kafka-1 $KB/kafka-console-consumer.sh --bootstrap-server "$BA" --topic orders --group g1 --from-beginning --property print.value=true --consumer-property auto.commit.interval.ms=1000
sleep 25
check_ge "replication: MirrorMaker 2 copied the records of the first 25 s to cluster B" "$(nrec kafka-3 $BB 100)" 100
say "records read (capped at 5000 while p1 writes): A $(nrec kafka-0 $BA 5000), B $(nrec kafka-3 $BB 5000)"
say "group g1 on A: $(kc kafka-0 kafka-consumer-groups.sh --bootstrap-server $BA --describe --group g1 2>/dev/null | awk 'NR>2{l+=$6;c+=$4} END{print "committed="c" lag="l}')"
say "group g1 on B (synced by MM2): $(kc kafka-3 kafka-consumer-groups.sh --bootstrap-server $BB --describe --group g1 2>/dev/null | awk 'NR>2{c+=$4} END{print "committed="c+0}')"

log "UNPLANNED: power off the whole dc-a cluster (brokers and mm2-0)"
NACK=$(acked p1 | wc -l)
LAG0=$((NACK - $(nrec kafka-3 $BB $((NACK + 100))))) # p1 is still writing: the read is capped just above what it has acknowledged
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
    [ "$(nrec kafka-0 $BA)" = "$(nrec kafka-3 $BB)" ] && [ "$(nrec kafka-3 $BB)" != 0 ] && break
    sleep 4
done
say "rebuild: A records $(nrec kafka-0 $BA), B $(nrec kafka-3 $BB) after $i polls"
set_marker a dc-b
dump kafka-0 "$BA" "$OUT/A.values"
dump kafka-3 "$BB" "$OUT/B.values"
say "A and B now: $(wc -l <"$OUT/A.values") / $(wc -l <"$OUT/B.values") records; A minus B: $(comm -23 "$OUT/A.values" "$OUT/B.values" | wc -l); B minus A: $(comm -13 "$OUT/A.values" "$OUT/B.values" | wc -l)"
NOLOOP=$(($(acked p1 | wc -l) + $(acked p2 | wc -l) + 10))
check_le "rebuild: mirroring created no record (B holds no more than the producers wrote: a bigger number is a mirror loop)" "$(nrec kafka-3 $BB $((NOLOOP + 1)))" $NOLOOP
check "rebuild: cluster A is an identical copy of B" "$(comm -3 "$OUT/A.values" "$OUT/B.values" | wc -l)" 0
result "after rebuild, cluster A is a copy of B: $([ "$(comm -3 "$OUT/A.values" "$OUT/B.values" | wc -l)" = 0 ] && echo identical || echo DIFFERENT)"

log "FAILBACK: planned switchover to dc-a: drain, wait for lag 0, reset MM2 state of the reverse direction, stop the old mirror, start the new one"
stopstream p2
sleep 3
for i in $(seq 1 60); do
    [ "$(nrec kafka-0 $BA)" = "$(nrec kafka-3 $BB)" ] && break
    sleep 2
done
say "records A=$(nrec kafka-0 $BA) B=$(nrec kafka-3 $BB)"
T3=$(now)
kc kafka-3 kafka-topics.sh --bootstrap-server $BB --delete --topic mm2-offsets.dca.internal 2>&1 | tail -1
# Order matters with IdentityReplicationPolicy: both directions alive at once is a loop. The played controller
# therefore flips the marker of the DC that STOPS mirroring first, waits until that mirror is really gone, and
# only then lets the other one start (no fixed sleep: the wait ends when the pod says so).
M1=$(plogs mm2-1 | grep -c '^mm2: .* is passive')
set_marker a dc-a
check_ok "failback: mm2-0 stopped its B to A mirror before mm2-1 was told to start" until_ok 300 bash -c "kubectl --context $(pctx mm2-0) -n demo logs mm2-0 2>&1 | grep -q 'mm2: dc-a is active, stopping mirror'"
set_marker b dc-a
check_ok "failback: mm2-1 relaunched its A to B mirror" until_ok 300 bash -c "[ \$(kubectl --context $(pctx mm2-1) -n demo logs mm2-1 2>&1 | grep -c '^mm2: .* is passive') -gt $M1 ]"
for i in $(seq 1 30); do
    [ "$(herders mm2-1)" = "1 dca->dcb" ] && break
    sleep 3
done
say "mm2-1 relaunched after $(elapsed $T3 $(now)) s; its herders: $(herders mm2-1)"
check "failback: the relaunched mm2-1 runs exactly one herder, dca->dcb" "$(herders mm2-1)" "1 dca->dcb"
# Producers may resume only once mm2-1 is READING: with offset reset "latest" a record written to A before a
# task reads its partition is never copied (a run with a slow mm2-1 lost 258 of 3000). The earlier gate, the
# mirrored heartbeat topic advancing on B, only advanced because of the reverse herder that --clusters removed
# and said nothing about the orders partitions. This gate is a canary: rounds of keyed records into orders on A
# until one round reaches B completely, on every partition. Canaries written before the tasks read are lost by
# design and are the price of the proof; they are excluded from the final data comparison below, and the proving
# round is asserted on both clusters.
CAN=0
CANOK=
for CAN in $(seq 1 40); do
    A0=$(poff kafka-0 $BA)
    canary_round $CAN
    A1=$(poff kafka-0 $BA)
    # the round counts only if it reached every one of the 6 partitions of A (36 keys; a partition that got none proves nothing)
    python3 -I -c '
import sys
def m(s): return {int(a): int(b) for a, b in (l.split(":") for l in s.split())}
a0, a1 = m(sys.argv[1]), m(sys.argv[2])
sys.exit(0 if len(a1) == 6 and all(a1[p] > a0.get(p, 0) for p in a1) else 1)' "$A0" "$A1" || continue
    for w in 1 2 3; do
        sleep 2
        # the whole round of 36 on B means every partition of B received its share: all 6 tasks are reading
        [ "$(dump_b_count "^c$CAN\\.")" = 36 ] && CANOK=$CAN && break 2
    done
done
say "readiness canary: round $CANOK of $CAN reached cluster B on all 6 partitions after $(elapsed $T3 $(now)) s"
check_ok "failback: the orders mirror A to B is running before producers resume (a canary round reached B on every partition)" test -n "$CANOK"
LOSTC=$(($(nrec kafka-0 $BA) - $(nrec kafka-3 $BB)))
say "canaries written before the mirror read their partitions (lost by design): $LOSTC"
producer p3 kafka-0 "$BA" 3 3000
until_ok 90 bash -c "grep -q producer_send_success $OUT/p3.out"
T4=$(now)
check_ok "failback: cluster A acknowledged a write after the switchover" grep -q producer_send_success "$OUT/p3.out"
result "planned switchover to dc-a: producers stopped to first acknowledged write on A $(elapsed $T3 $T4) s (the old mirror stopped, the new one started and a canary round was copied before the writes resumed; no fixed wait)"
# p3 writes for about a minute; its end is when the mirror can be judged caught up (a count under a live writer never settles)
until_ok 300 bash -c "grep -q tool_data $OUT/p3.out"
T5=$(now)
for i in $(seq 1 90); do
    [ $(($(nrec kafka-0 $BA) - $(nrec kafka-3 $BB))) = "$LOSTC" ] && break
    sleep 4
done
result "mirror A to B caught up $(elapsed $T5 $(now)) s after the last write of p3, which itself wrote for $(elapsed $T4 $T5) s from its first write on A (records A=$(nrec kafka-0 $BA) B=$(nrec kafka-3 $BB), difference $LOSTC = the canaries lost before the mirror read)"
dump kafka-0 "$BA" "$OUT/A.values"
dump kafka-3 "$BB" "$OUT/B.values"
acked p3 >"$OUT/p3.acked"
# the readiness canaries are test infrastructure, not business records: the ones written before the mirror read
# their partition are lost by design. The proving round must be on both clusters, whole; everything else is
# compared with the canaries removed.
check "failback: the proving canary round (36 records) is on A and on B" "$(grep -c "^c$CANOK\\." "$OUT/A.values")/$(grep -c "^c$CANOK\\." "$OUT/B.values")" 36/36
grep -v '^c[0-9]*\.' "$OUT/A.values" >"$OUT/A.rec"
grep -v '^c[0-9]*\.' "$OUT/B.values" >"$OUT/B.rec"
say "p3 acknowledged $(wc -l <"$OUT/p3.acked"); on A: $(grep -c '^3\.' "$OUT/A.values"), on B: $(grep -c '^3\.' "$OUT/B.values")"
check "final: no record of A is missing on B" "$(comm -23 <(sort -u "$OUT/A.rec") <(sort -u "$OUT/B.rec") | wc -l)" 0
check "final: no record of B is missing on A" "$(comm -13 <(sort -u "$OUT/A.rec") <(sort -u "$OUT/B.rec") | wc -l)" 0
# MM2 runs with exactly-once source support (records and source offsets in one transaction on the target) and a
# read_committed source consumer, so a mirror restart, which every marker change causes, copies nothing twice.
# Before it, one run of five ended with value 2.463 on both clusters twice and a fault-injected SIGKILL of the
# mirror tripled the target. The producers are acknowledged once per value, so any repeat is a mirror duplicate.
check "final: no duplicated record on A or B (exactly-once mirroring)" "$(($(sort "$OUT/A.rec" | uniq -d | wc -l) + $(sort "$OUT/B.rec" | uniq -d | wc -l)))" 0
check "failback: every record p3 was told was acknowledged is on A and on B" "$(comm -23 "$OUT/p3.acked" <(sort -u "$OUT/A.rec") | wc -l)$(comm -23 "$OUT/p3.acked" <(sort -u "$OUT/B.rec") | wc -l)" 00
result "final: A has $(wc -l <"$OUT/A.rec") records ($(sort "$OUT/A.rec" | uniq -d | wc -l) duplicates), B has $(wc -l <"$OUT/B.rec") ($(sort "$OUT/B.rec" | uniq -d | wc -l) duplicates); records on A not on B: $(comm -23 <(sort -u "$OUT/A.rec") <(sort -u "$OUT/B.rec") | wc -l), on B not on A: $(comm -13 <(sort -u "$OUT/A.rec") <(sort -u "$OUT/B.rec") | wc -l)"
check "every record count of this case was read (a count that failed would look like zero)" "$(wc -l <"$OUT/nrec.errors" 2>/dev/null || echo 0)" 0
summary
