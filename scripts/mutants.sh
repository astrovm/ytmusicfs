#!/usr/bin/env bash
# Mutation testing: cargo-mutants changes the code in small ways, such as
# flipping a comparison or emptying a function, and runs the tests for each
# change. A change no test notices is a missed mutant: code whose behavior
# nothing checks.
# Usage: scripts/mutants.sh diff BASE [K/N]   mutants in the lines of the programs changed since
#                                       BASE, or the Kth of N equal parts of them
#        scripts/mutants.sh parts BASE  the numbers of the parts for CI, such as [0,1,2]
#        scripts/mutants.sh shard K/N   the Kth of N equal parts of every mutant
# Exits 2 when a mutant was missed and 3 when one timed out (cargo-mutants).
# The unchanged code is tested first: when that fails, every mutant would look caught.
# Results land in build/mutants/mutants.out, or MUTANTS_OUTPUT. MUTANTS_JOBS mutants are
# tested at once, each in its own copy of the project.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
usage='Usage: scripts/mutants.sh diff BASE [K/N] | parts BASE | shard K/N'
version=27.1.0
toolchain=$(sed -n 's/^channel = "\(.*\)"$/\1/p' rust-toolchain.toml)
if [[ $(cargo mutants --version 2>/dev/null) != "cargo-mutants $version" ]]; then
    # Unlocked, so it builds with crossbeam-epoch 0.9.20 or later: its lock
    # file pins 0.9.18 (RUSTSEC-2026-0204). CI installs a prebuilt binary.
    cargo "+$toolchain" install cargo-mutants --version "$version"
fi
output=${MUTANTS_OUTPUT:-build/mutants}
mkdir -p "$output"
jobs=()
part=()
args=(-p ytmusicfs -p ytmusicfs-gui -p milkdrop --no-shuffle --output "$output"
    --timeout "${MUTANTS_TIMEOUT:-120}")
# A CI checkout is disposable: mutate it in place, so the restored build
# cache serves every mutant. Each mutant then rebuilds only this package, and
# incremental builds reuse most of the previous one (rust-cache turns them
# off for the whole job). Elsewhere cargo-mutants works on copies.
if [[ -n ${CI:-} ]]; then
    args+=(--in-place)
    export CARGO_INCREMENTAL=1
else
    jobs=(--jobs "${MUTANTS_JOBS:-2}")
    # Copies that share a build folder run each other's test programs.
    unset CARGO_TARGET_DIR
fi
case "${1:-}" in
    diff | parts)
        base=${2:?$usage}
        diff="$output/changes.diff"
        git diff "$(git merge-base "$base" HEAD)" HEAD -- \
            'src/*.rs' 'gui/src/*.rs' 'milkdrop/src/*.rs' > "$diff"
        args+=(--in-diff "$diff")
        if [[ $1 == parts ]]; then
            # An hour or two each, and not more than what CI runs at once with something left.
            count=0
            [[ ! -s $diff ]] || count=$(cargo mutants "${args[@]}" --list | wc -l)
            parts=$(((count + 74) / 75))
            jq -cn --argjson parts "$((parts < 1 ? 1 : parts > 32 ? 32 : parts))" '[range($parts)]'
            exit 0
        fi
        if [[ ! -s $diff ]]; then
            echo 'No changes to mutate.'
            exit 0
        fi
        [[ -z ${3:-} ]] || part=(--shard "$3" --sharding round-robin)
        ;;
    shard)
        part=(--shard "${2:?$usage}" --sharding round-robin)
        ;;
    *)
        echo "$usage" >&2
        exit 2
        ;;
esac
# Only test programs get its limits, not rustc.
export "CARGO_TARGET_$(uname -m | tr '[:lower:]' '[:upper:]')_UNKNOWN_LINUX_GNU_RUNNER=$PWD/scripts/mutants-runner.sh"
# The unit tests catch most mutants. Only those that they miss get the slower tests, which build
# and run the whole program.
status=0
cargo mutants "${args[@]}" "${jobs[@]}" "${part[@]}" -- --lib || status=$?
[[ $status == 2 || $status == 3 ]] || exit "$status"
results="$output/mutants.out"
if [[ -s $results/missed.txt ]]; then
    # By name: cargo-mutants would divide what is left into other parts.
    mapfile -t missed < <(sed 's/[][\\.*^$+?(){}|]/\\&/g; s/.*/--re=^&$/' "$results/missed.txt")
    first=$(mktemp -d)
    trap 'rm -rf "$first"' EXIT
    cp "$results"/{missed,caught,timeout}.txt "$first"
    # Without their own mount tables (scripts/mutants-runner.sh), whole programs must be tested
    # one at a time.
    if ((${#jobs[@]})) && ! unshare --mount true 2>/dev/null; then jobs=(--jobs 1); fi
    status=0
    cargo mutants "${args[@]}" "${jobs[@]}" "${missed[@]}" || status=$?
    if [[ $status != 0 && $status != 2 && $status != 3 ]]; then
        # A broken run must not look like one that missed nothing.
        cp "$first"/*.txt "$results"
        exit "$status"
    fi
    for list in caught timeout; do cat "$first/$list.txt" >>"$results/$list.txt"; done
fi
[[ ! -s $results/missed.txt ]] || exit 2
[[ ! -s $results/timeout.txt ]] || exit 3
