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

# Self-test of the assertion helpers in klib.sh (no cluster needed): a check that has never been
# red may not work, so this proves that a failed check, a case with no check at all and an empty
# read each make summary exit non-zero, and that an all-green case exits zero.
# Usage: klib-selftest.sh
set -uo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT
fails=0

# run_case <name> <expected exit> <body>
run_case() {
    local name=$1 want=$2 body=$3 got
    DCDR_STATE=$T DCDR_PREFIX=petset-selftest bash -c "source '$HERE/klib.sh'; APP=$name; $body; summary" >"$T/$name.out" 2>&1
    got=$?
    if [[ $got -eq $want ]]; then
        echo "ok: $name exits $got"
    else
        echo "FAIL: $name exited $got, want $want" >&2
        sed 's/^/    /' "$T/$name.out" >&2
        fails=$((fails + 1))
    fi
}

run_case green 0 'check eq 1 1; check_le le 3 5; check_ge ge 7 5; check_ok ok true'
run_case red-mismatch 1 'check eq 1 1; check differs 1 2'
run_case red-bound 1 'check_le over 9 5'
run_case red-empty 1 'check_le "an empty read is not zero" "" 5'
run_case red-command 1 'check_ok fails false'
run_case no-checks 1 ':'
run_case red-pods 1 'dck() { echo "pod/x"; }; expect_pods a y'
run_case green-pods 0 'dck() { printf "pod/y\npod/x\n"; }; expect_pods a x y'
run_case die 1 'die "precondition failed"'
exit $((fails > 0))
