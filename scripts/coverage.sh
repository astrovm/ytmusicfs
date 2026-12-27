#!/usr/bin/env bash
# Runs every test, and fails when a line or one side of a branch of the program never ran. On a
# Mac, only the files count that have something for a Mac alone. Linux checks the rest.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
# Branch coverage needs a nightly compiler. Pinned, because another one can count differently.
toolchain=nightly-2026-09-20
report=target/coverage.json
packages=(ytmusicfs ytmusicfs-gui milkdrop)
ignored=/tests/
if [[ $(uname -s) == Darwin ]]; then
    # The usual folder is behind a link, and tests compare paths. They also mount many folders.
    TMPDIR=$(cd "${TMPDIR:-/tmp}" && pwd -P)
    export TMPDIR
    ulimit -n 8192
    others=$(grep -rL 'target_os = "macos"' --include '*.rs' src gui/src milkdrop/src | grep -v '_mac\.rs$')
    ignored+="|^$PWD/($(paste -sd '|' - <<<"$others"))$"
fi
# Without their names, the report leaves out every package except the main one.
only_program=("${packages[@]/#/--package=}" --branch --ignore-filename-regex "$ignored")
mkdir -p target
# What an earlier run covered must not count, nor programs from before the last change.
cargo "+$toolchain" llvm-cov clean --workspace
# One after the other. Built together, they would share the features of their libraries, and the
# command would not be tested as it is released.
for package in "${packages[@]}"; do
    cargo "+$toolchain" llvm-cov --locked --package "$package" --branch --no-report
done
cargo "+$toolchain" llvm-cov report "${only_program[@]}" --json --output-path "$report"
status=0
cargo "+$toolchain" llvm-cov report "${only_program[@]}" \
    --fail-uncovered-lines 0 --show-missing-lines || status=$?
# The totals above count each compiled copy of a function on its own, such as the one in the unit
# tests and the one in the program. A line or branch side counts here when any copy ran it.
cargo "+$toolchain" llvm-cov report "${only_program[@]}" --lcov |
    awk -F '[:,]' '/^DA:/ { all++; ran += $3 > 0 } END { print "Lines: " ran " of " all " covered" }'
jq -r --arg root "$PWD/" '
    [.data[].files[] | (.filename | ltrimstr($root)) as $file | .branches[]
        | {place: "\($file):\(.[0]):\(.[1])", yes: .[4], no: .[5]}]
    | group_by(.place)
    | map({place: .[0].place, yes: (map(.yes) | add), no: (map(.no) | add)})
    | (map([.yes, .no][]) | "Branches: \(map(select(. > 0)) | length) of \(length) covered"),
      (.[] | select(.yes == 0) | "\(.place): never true"),
      (.[] | select(.no == 0) | "\(.place): never false")
' "$report" | tee target/branches.txt
if grep -q ': never ' target/branches.txt; then status=1; fi
exit "$status"
