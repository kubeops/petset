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

# Runs the five real-cluster tests one after another under the heavy-job lock, cleaning the
# previous deployment between them, and keeps each log in $DCDR_STATE/NAME-final.log.
# Usage: run-all.sh [name ...]   (default: all five)
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
D=$(dirname "${BASH_SOURCE[0]}")
names=("$@")
[[ ${#names[@]} -eq 0 ]] && names=(01-postgresql 02-mysql 03-kafka 04-mongodb 05-cassandra)
for n in "${names[@]}"; do
    hubk -n demo delete petset,placementpolicy,failovergroup --all --wait=false >/dev/null 2>&1
    for d in a b w; do hubk -n dc-$d delete manifestwork --all --wait=false >/dev/null 2>&1; done
    pkill -f slice-dns.sh
    flock /tmp/heavy-job.lock "$D/$n.sh" >"$DCDR_STATE/$n-final.log" 2>&1
    echo "$n exit $?" >>"$DCDR_STATE/run-all.status"
done
echo ALLDONE >>"$DCDR_STATE/run-all.status"
