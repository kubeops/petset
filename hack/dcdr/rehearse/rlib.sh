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

# Helpers for the Docker rehearsals (see pod2docker.py for what a rehearsal is and is not).
RH_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
RH_ROOT=$(cd "$RH_DIR/../../.." && pwd)
DCDR_STATE=${DCDR_STATE:-$HOME/petset-dcdr-state}
H2D() { python3 -I "$RH_DIR/pod2docker.py" "$@"; }
now() { date +%s.%N; }
elapsed() { python3 -I -c "print('%.1f' % ($2 - $1))"; }
log() { printf '\n=== [%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
say() { printf '  %s\n' "$*"; }
RESULTS=()
result() {
    RESULTS+=("$*")
    printf '  RESULT: %s\n' "$*"
}
summary() {
    printf '\n##### SUMMARY (%s)\n' "$APP"
    printf '%s\n' "${RESULTS[@]}"
}
# rh_init <app> <manifest-dir-name>
rh_init() {
    APP=$1
    NET=petset-rh-$1
    MD=$RH_ROOT/design/manifests/$2
    OUT=$DCDR_STATE/rehearse-out/$1
    rm -rf "$OUT"
    mkdir -p "$OUT"
    c() { echo "$NET-$1"; } # container name of a pod
    dx() {
        local p=$1
        shift
        docker exec "$(c "$p")" "$@"
    }
}
rh_cleanup() {
    H2D down "$NET" "$MD" 2>/dev/null
    docker ps -aq --filter "label=petset-rehearse=$NET" | xargs -r docker rm -f -v >/dev/null 2>&1
    docker network rm "$NET" >/dev/null 2>&1
}
until_ok() { # <seconds> <cmd...>
    local t=$1
    shift
    local end=$((SECONDS + t))
    until "$@" >/dev/null 2>&1; do
        ((SECONDS > end)) && return 1
        sleep 1
    done
}
