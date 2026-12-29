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

# Real-cluster test of design/04-mongodb.md. Needs the test bed (../setup.sh).
# REAL: kind, OCM, the petset controller from this tree, the design's manifests and pod script,
# mongo:8.0 (one five-member replica set over dc-a, dc-b and a witness in dc-w), the kill of a
# whole Member. Election, failback and rollback are mongod's own. The one-time rs.initiate is
# done by the design's own pod script (the "operator" part).
# PLAYED: the planned-switchover priority change and the cross-cluster network and DNS.
# Writers run in mongo-4, the witness pod on the hub cluster, which no test step kills.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/klib.sh"
k_init mongo 04-mongodb

PW=change-me
DOM=mongo-pods.demo.svc.slice.local
URI="mongodb://root:$PW@mongo-0.$DOM:27017,mongo-1.$DOM:27017,mongo-2.$DOM:27017,mongo-3.$DOM:27017,mongo-4.$DOM:27017/?replicaSet=rs0&authSource=admin&retryWrites=true&serverSelectionTimeoutMS=20000"
mq() {
    local p=$1
    shift
    px "$p" mongosh --quiet -u root -p $PW --authenticationDatabase admin --eval "$*" 2>/dev/null
}
primary() { mq "$1" 'const h=db.hello(); print(h.primary ? h.primary.split(".")[0] : "")' | tail -1; }
anyprimary() {
    local p r
    for p in "$@"; do
        r=$(primary $p)
        [ -n "$r" ] && {
            echo "$r"
            return
        }
    done
}
states() { mq "$1" 'rs.status().members.map(m=>m.name.split(".")[0]+"="+m.stateStr).join(" ")' | tail -1; }
direct() { echo "mongodb://root:$PW@$1.$DOM:27017/?directConnection=true&authSource=admin&readPreference=${2:-secondaryPreferred}"; }
count() { px "$1" mongosh --quiet "$(direct "$1")" --eval 'db.getSiblingDB("app").t.countDocuments({})' 2>/dev/null | tail -1; }
fingerprint() { px "$1" mongosh --quiet "$(direct "$1")" --eval 'const ids=db.getSiblingDB("app").t.find({}, {_id:1}).sort({_id:1}).toArray().map(d=>d._id); print(ids.length+" "+require("crypto").createHash("md5").update(ids.join(",")).digest("hex"))' 2>/dev/null | tail -1; }
WJS=$(
    base64 -w0 <<'EOT'
const col = db.getSiblingDB("app").t; let fail = 0;
const w = (process.env.W === "majority") ? "majority" : parseInt(process.env.W);
for (let i = parseInt(process.env.S); i < parseInt(process.env.S) + parseInt(process.env.C); i++) {
  try { col.insertOne({_id: i, src: process.env.N}, {writeConcern: {w: w, wtimeout: 3000}}); print(i); } catch (e) { fail++; }
  sleep(20);
}
print("FAILS " + fail);
EOT
)
writer() { # <name> <w> <start> <count>
    stream "$1" mongo-4 env URI="$URI" JS="$WJS" N="$1" W="$2" S="$3" C="$4" bash -c 'echo $JS | base64 -d >/tmp/w-$N.js; exec mongosh --quiet "$URI" /tmp/w-$N.js'
}
acked() { grep -E '^[0-9]+$' "$OUT/$1.out" | sort -un; }
missing() { # <name> <pod>
    acked "$1" >"$OUT/$1.sorted"
    px "$2" mongosh --quiet "$(direct "$2" primaryPreferred)" --eval "db.getSiblingDB('app').t.find({src:'$1'},{_id:1}).sort({_id:1}).forEach(d=>print(d._id))" 2>/dev/null | grep -E '^[0-9]+$' | sort -n >"$OUT/$1.on-$2"
    comm -23 "$OUT/$1.sorted" "$OUT/$1.on-$2" | wc -l
}

log "deploy: 5 pods (2 in dc-a, 2 in dc-b, 1 witness in dc-w) from design/manifests/04-mongodb"
deploy a b w
for i in $(seq 1 120); do
    s=$(states mongo-1 2>/dev/null)
    echo "$s" | grep -q "mongo-4=SECONDARY" && [ "$(echo "$s" | grep -o SECONDARY | wc -l)" = 4 ] && break
    sleep 3
done
say "replica set: $(states mongo-1)"
PRIM=$(anyprimary mongo-1 mongo-2)
[ -n "$PRIM" ] || {
    echo "no primary formed"
    plogs mongo-0 | tail -20
    exit 1
}
say "primary: $PRIM (dc-a members have priority 2, so it must be in dc-a)"

log "steady state: writers wm (w:majority) and w1 (w:1), 50/s each"
mq mongo-0 "db.getSiblingDB('app').t.insertOne({_id:0,src:'seed'})" >/dev/null
writer wm majority 1 100000
writer w1 1 1000001 100000
sleep 20
say "rows on primary $(count $PRIM), on the witness $(count mongo-4)"

log "UNPLANNED: power off the whole dc-a cluster"
T0=$(now)
stop_dc a
for i in $(seq 1 240); do
    np=$(anyprimary mongo-2 mongo-3 mongo-4)
    [ -n "$np" ] && [ "$np" != mongo-0 ] && [ "$np" != mongo-1 ] && break
    sleep 0.5
done
T1=$(now)
say "new primary: $np ($(states mongo-2))"
until mq "$np" "db.getSiblingDB('app').t.insertOne({_id:7000001,src:'probe'},{writeConcern:{w:'majority',wtimeout:3000}}).acknowledged" | grep -q true; do sleep 0.5; done
T2=$(now)
result "kill to new primary elected: $(elapsed $T0 $T1) s (electionTimeoutMillis=5000); kill to first acknowledged w:majority write: $(elapsed $T0 $T2) s"
sleep 15
result "unplanned loss: wm (w:majority) was told $(acked wm | wc -l) ids were committed, $(missing wm $np) absent on the new primary; w1 (w:1) was told $(acked w1 | wc -l), $(missing w1 $np) absent on the new primary"

log "the third vote: freeze the witness mongod too (SIGSTOP), leaving 2 of 5 voters"
WITNESS_SIG() { px mongo-4 bash -c 'for d in /proc/[0-9]*; do [ "$(cat $d/comm 2>/dev/null)" = mongod ] && kill -'"$1"' ${d#/proc/}; done; true'; }
WITNESS_SIG STOP
sleep 25
say "primary now: '$(anyprimary mongo-2 mongo-3)' (empty means none); members seen by mongo-2: $(states mongo-2 | cut -c1-200)"
N0=$(acked wm | wc -l)
sleep 10
N1=$(acked wm | wc -l)
PNOW=$(anyprimary mongo-2 mongo-3)
result "witness frozen with dc-a already down (2 of 5 voters): primary '${PNOW:-none}', mongo-4 seen as: $(states mongo-2 | grep -o 'mongo-4=[^ ]*'); the w:majority writer was acknowledged $((N1 - N0)) writes in 10 s (a primary and acknowledgments mean the freeze did not isolate the witness; none means the third vote is what keeps either DC alive)"
WITNESS_SIG CONT
until_ok 120 bash -c "[ -n \"\$(kubectl --context $(pctx mongo-2) -n $NS exec mongo-2 -- mongosh --quiet -u root -p $PW --authenticationDatabase admin --eval 'db.hello().primary' 2>/dev/null | tail -1)\" ]"
sleep 15

log "DC-A RETURNS: members rejoin, the un-replicated tail is rolled back, the primary moves back by priority"
T3=$(now)
start_dc a
for i in $(seq 1 360); do
    np2=$(anyprimary mongo-2 mongo-3 mongo-4)
    case "$np2" in mongo-0 | mongo-1) break ;; esac
    sleep 1
done
T4=$(now)
result "dc-a back to primary again after $(elapsed $T3 $T4) s (priority takeover; no operator action)"
sleep 20
say "rollback files on mongo-0: $(px mongo-0 bash -c 'ls /data/db/rollback 2>/dev/null | wc -l') entries; log lines mentioning rollback: $(plogs mongo-0 | grep -ciE 'rollback')"
say "members: $(states mongo-2)"

log "PLANNED switchover to dc-b (raise dc-b priority), then back"
stopstream wm
stopstream w1
writer w3 majority 3000001 100000
sleep 5
T5=$(now)
mq "$(anyprimary mongo-2 mongo-3)" 'cfg=rs.conf(); cfg.members.forEach(m=>{ if (m.host.startsWith("mongo-2")||m.host.startsWith("mongo-3")) m.priority=3 }); cfg.version++; printjson(rs.reconfig(cfg).ok)' >/dev/null
for i in $(seq 1 240); do
    np3=$(anyprimary mongo-2 mongo-3 mongo-4)
    case "$np3" in mongo-2 | mongo-3) break ;; esac
    sleep 0.5
done
T6=$(now)
sleep 8
result "planned switchover (priority change) to dc-b: new primary $np3 after $(elapsed $T5 $T6) s"
mq "$np3" 'cfg=rs.conf(); cfg.members.forEach(m=>{ if (m.host.startsWith("mongo-2")||m.host.startsWith("mongo-3")) m.priority=1 }); cfg.version++; printjson(rs.reconfig(cfg).ok)' >/dev/null
for i in $(seq 1 240); do
    np4=$(anyprimary mongo-2 mongo-3 mongo-4)
    case "$np4" in mongo-0 | mongo-1) break ;; esac
    sleep 0.5
done
say "failback: primary $np4"
sleep 10
stopstream w3
result "planned moves: w3 (w:majority) was told $(acked w3 | wc -l) ids were committed, $(missing w3 "$np4") absent afterwards (expected 0); client-side failures during both moves: $(grep FAILS "$OUT/w3.out" | tail -1)"

log "final consistency across all five members"
sleep 15
F0=$(fingerprint mongo-2)
ok=1
for p in mongo-0 mongo-1 mongo-2 mongo-3 mongo-4; do
    f=$(fingerprint $p)
    say "$p: $f"
    [ "$f" = "$F0" ] || ok=0
done
result "all five members hold identical data: $([ $ok = 1 ] && echo YES || echo NO)"
summary
