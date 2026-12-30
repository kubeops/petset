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

# Self-test of mm2-entry.sh, the MirrorMaker 2 launcher of design/manifests/03-kafka (no cluster needed).
# It runs the script from the manifest against a stub connect-mirror-maker.sh that only records how it
# was started, and proves: a mirror starts only on a positive reading of the active-DC marker (a known DC
# that is not this pod's own), never on an empty, missing or unknown marker; a running mirror is stopped
# when the marker becomes empty, unknown or its own DC; and every launch is restricted to the pod's own
# target cluster with --clusters (without it MirrorMaker builds the reverse herder too).
# Usage: mm2-entry-selftest.sh
set -uo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
T=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null; rm -rf "$T"' EXIT
fails=0
python3 -I - "$ROOT/design/manifests/03-kafka/10-support.yaml" "$T/entry.sh" <<'PY' || exit 1
import sys, yaml
for d in yaml.safe_load_all(open(sys.argv[1])):
    if d and d.get("kind") == "ConfigMap" and d["metadata"]["name"] == "kafka-scripts":
        open(sys.argv[2], "w").write(d["data"]["mm2-entry.sh"])
        break
else:
    sys.exit("mm2-entry.sh not found in the manifest")
PY
mkdir -p "$T/dcdr" "$T/active" "$T/bin"
printf 'kafka-0 dc-a c1\nkafka-1 dc-a c1\nkafka-2 dc-a c1\nkafka-3 dc-b c2\nkafka-4 dc-b c2\nkafka-5 dc-b c2\n' >"$T/dcdr/topology"
printf 'mm2-0 dc-a\nmm2-1 dc-b\n' >"$T/dcdr/mm2"
# the stub records each start, then idles until it is terminated
cat >"$T/bin/connect-mirror-maker.sh" <<EOT
#!/bin/bash
echo "launch \$*" >>"$T/launches"
trap 'echo "exit" >>"$T/launches"; exit 0' TERM
while true; do sleep 0.2; done
EOT
chmod +x "$T/bin/connect-mirror-maker.sh"
# a broker listing: three brokers per cluster, unless $T/brokers holds a number
cat >"$T/bin/kafka-broker-api-versions.sh" <<EOT
#!/bin/bash
n=3; [ -s "$T/brokers" ] && n=\$(cat "$T/brokers")
for i in \$(seq 1 \$n); do echo "kafka-\$i.kafka-pods.demo.svc.slice.local:9092 (id: \$i rack: null) -> ("; done
EOT
chmod +x "$T/bin/kafka-broker-api-versions.sh"
# the script's fixed paths point into the sandbox; the head line sets the pod name
{
    echo 'HOSTNAME=mm2-1; POD_NAMESPACE=demo'
    sed -e "s|/etc/kafka-dcdr|$T/dcdr|g" -e "s|/etc/kafka-active|$T/active|g" -e "s|/opt/kafka/bin|$T/bin|g" -e "s|/tmp/mm2.properties|$T/mm2.properties|g" "$T/entry.sh"
} >"$T/run.sh"

count() {
    grep -c "^$1" "$T/launches" 2>/dev/null
    true
}
# expect <description> <want launches so far> <want running: 0|1>
expect() {
    local d=$1 wantn=$2 wantrun=$3 gotn running
    sleep 5 # the script re-reads the marker every 3 s
    gotn=$(count launch)
    running=$(($(count launch) - $(count exit)))
    if [[ $gotn == "$wantn" && $running == "$wantrun" ]]; then
        echo "ok: $d (launches=$gotn running=$running)"
    else
        echo "FAIL: $d: launches=$gotn running=$running, want launches=$wantn running=$wantrun" >&2
        fails=$((fails + 1))
    fi
}
: >"$T/launches"
bash "$T/run.sh" >"$T/script.out" 2>&1 &
# 1. a missing marker file (not mounted yet) must not start a mirror
expect "missing marker: no mirror" 0 0
# 2. an empty marker
: >"$T/active/active-dc"
expect "empty marker: no mirror" 0 0
# 3. an unknown value
printf 'dc-x\n' >"$T/active/active-dc"
expect "unknown marker: no mirror" 0 0
# 4. whitespace only
printf ' \n\n' >"$T/active/active-dc"
expect "blank marker: no mirror" 0 0
# 5. the other DC is active: this pod (dc-b) mirrors
printf 'dc-a\n' >"$T/active/active-dc"
expect "marker dc-a: mm2-1 mirrors" 1 1
# the properties file must come first: --clusters takes one or more values and swallows a file placed after it
grep -q '^launch [^ ]*mm2.properties --clusters dcb$' "$T/launches" && echo "ok: launch is restricted to the target cluster (properties file, then --clusters dcb)" || {
    echo "FAIL: launch is not '<properties file> --clusters dcb': $(cat "$T/launches")" >&2
    fails=$((fails + 1))
}
# 6. a running mirror is stopped by an empty marker, and an empty marker does not restart it
: >"$T/active/active-dc"
expect "empty marker stops the running mirror" 1 0
# 7. the marker comes back: one more launch
printf 'dc-a\n' >"$T/active/active-dc"
expect "marker dc-a again: mirror restarts" 2 1
# 8. this DC becomes active: stopped
printf 'dc-b\n' >"$T/active/active-dc"
expect "marker dc-b (own DC): mirror stopped" 2 0
# 9. a vanished marker file stops nothing new and starts nothing
rm -f "$T/active/active-dc"
expect "marker file gone: still no mirror" 2 0
# 10. a cluster below three brokers holds the launch back (MM2 creates topics once at start, without retry)
echo 1 >"$T/brokers"
printf 'dc-a\n' >"$T/active/active-dc"
expect "one broker per cluster: the launch waits" 2 0
echo 3 >"$T/brokers"
expect "three brokers: the mirror launches" 3 1
if ((fails > 0)); then
    echo "mm2-entry-selftest: $fails failed" >&2
    exit 1
fi
echo "mm2-entry-selftest: all passed"
