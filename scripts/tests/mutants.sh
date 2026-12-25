#!/usr/bin/env bash
# Checks scripts/mutants.sh and scripts/mutants-comment.sh with a fake cargo
# and a fake gh, so no build or network is involved.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
root=$PWD
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() { echo "FAIL $*" >&2; exit 1; }
expect_code() {
    local expected=$1 status=0
    shift
    "$@" >"$work/output" 2>&1 || status=$?
    [[ $status == "$expected" ]] || { cat "$work/output" >&2; fail "exit $status, wanted $expected: $*"; }
}

# A repository shaped like this one, with a fake cargo that records its arguments.
repo="$work/repo"
mkdir -p "$repo/scripts" "$repo/src/nested" "$repo/tests" "$work/bin"
cp scripts/mutants.sh "$repo/scripts/"
printf '[toolchain]\nchannel = "1.0.0"\n' >"$repo/rust-toolchain.toml"
printf 'fn a() {}\n' >"$repo/src/a.rs"
printf 'fn n() {}\n' >"$repo/src/nested/n.rs"
printf 'fn b() {}\n' >"$repo/tests/b.rs"
printf 'notes\n' >"$repo/src/notes.md"
cat >"$work/bin/cargo" <<'CARGO'
#!/bin/bash
if [[ $1 == mutants && $2 == --version ]]; then echo "cargo-mutants ${FAKE_VERSION:-27.1.0}"; exit 0; fi
printf '%s\n' "$*" >>"$CARGO_CALLS"
env | grep '_RUNNER=' >"$CARGO_CALLS.runner"
echo "${CARGO_TARGET_DIR-unset}" >"$CARGO_CALLS.target"
[[ $* == *--iterate ]] && exit "${FAKE_SECOND_STATUS:-${FAKE_STATUS:-0}}"
[[ $1 == mutants ]] && exit "${FAKE_STATUS:-0}"
exit 0
CARGO
chmod +x "$work/bin/cargo"
git -C "$repo" init -q -b main
# The test commits are not Conventional Commits: keep any global commit hooks out.
git -C "$repo" config core.hooksPath /dev/null
git -C "$repo" add -A
git -C "$repo" -c user.name=t -c user.email=t@example.com commit -q -m base
git -C "$repo" checkout -q -b change
mutants() {
    : >"$work/calls"
    (cd "$repo" && env -u CI PATH="$work/bin:$PATH" CARGO_CALLS="$work/calls" "$@")
}

# Nothing changed in the program: nothing to mutate.
printf 'fn b() { 1; }\n' >"$repo/tests/b.rs"
printf 'more notes\n' >>"$repo/src/notes.md"
git -C "$repo" -c user.name=t -c user.email=t@example.com commit -q -am other
expect_code 0 mutants scripts/mutants.sh diff main
grep -q 'No changes to mutate' "$work/output" || fail 'no message for an empty diff'
[[ ! -s $work/calls ]] || fail 'cargo ran with nothing to mutate'

# Only changed Rust files of the program go to cargo-mutants, nested ones included.
printf 'fn a() { 1; }\n' >"$repo/src/a.rs"
printf 'fn n() { 2; }\n' >"$repo/src/nested/n.rs"
git -C "$repo" -c user.name=t -c user.email=t@example.com commit -q -am core
expect_code 0 mutants scripts/mutants.sh diff main
grep -Fq 'mutants -p ytmusicfs' "$work/calls" || fail 'not limited to the program'
grep -Fq -- '--in-diff build/mutants/changes.diff' "$work/calls" || fail 'no --in-diff'
grep -Fq -- '--baseline' "$work/calls" && fail 'the unchanged code is not tested first'
grep -Fq -- '--in-place' "$work/calls" && fail 'in-place outside CI'
grep -Fq -- '--jobs 2' "$work/calls" || fail 'not two at once'
expect_code 0 mutants env CARGO_TARGET_DIR=/shared scripts/mutants.sh diff main
grep -Fxq unset "$work/calls.target" || fail 'copies share a build folder'
diff="$repo/build/mutants/changes.diff"
grep -q 'a/src/a.rs' "$diff" || fail 'a.rs missing from the diff'
grep -q 'a/src/nested/n.rs' "$diff" || fail 'nested file missing from the diff'
grep -q 'b.rs' "$diff" && fail 'tests in the diff'
grep -q 'notes.md' "$diff" && fail 'markdown in the diff'

# CI mutates in place; the output directory can move.
expect_code 0 mutants env CI=true MUTANTS_OUTPUT=build/other scripts/mutants.sh diff main
grep -Fq -- '--in-place' "$work/calls" || fail 'no --in-place in CI'
grep -Fq -- '--jobs' "$work/calls" && fail 'copies in CI'
grep -Fq -- '--output build/other' "$work/calls" || fail 'output directory ignored'
expect_code 0 mutants env CI=true CARGO_TARGET_DIR=/cached scripts/mutants.sh diff main
grep -Fxq /cached "$work/calls.target" || fail 'build folder ignored in CI'

# A part of everything.
expect_code 0 mutants env MUTANTS_JOBS=5 scripts/mutants.sh shard 3/64
grep -Fq -- '--jobs 5' "$work/calls" || fail 'number of jobs ignored'
grep -Fq -- '--shard 3/64 --sharding round-robin' "$work/calls" || fail 'shard arguments wrong'

# The unit tests come first. What they miss is tried again with every test, whose exit status
# (2 missed, 3 timeout) passes through; the workflow decides.
[[ $(grep -c '^mutants' "$work/calls") == 1 ]] || fail 'tried again although all were caught'
grep -q -- ' -- --lib$' "$work/calls" || fail 'the unit tests are not first'
expect_code 2 mutants env FAKE_STATUS=2 scripts/mutants.sh shard 0/64
[[ $(sed -n 1p "$work/calls") == *' -- --lib' ]] || fail 'the unit tests are not first'
[[ $(sed -n 2p "$work/calls") == *' --iterate' ]] || fail 'survivors are not tried again'
expect_code 3 mutants env FAKE_STATUS=3 scripts/mutants.sh shard 0/64
expect_code 0 mutants env FAKE_STATUS=3 FAKE_SECOND_STATUS=0 scripts/mutants.sh shard 0/64
expect_code 4 mutants env FAKE_STATUS=4 scripts/mutants.sh shard 0/64
[[ $(grep -c '^mutants' "$work/calls") == 1 ]] || fail 'went on after a broken run'

# Bad arguments; a wrong cargo-mutants version is installed first.
expect_code 2 mutants scripts/mutants.sh
expect_code 1 mutants scripts/mutants.sh shard
expect_code 0 mutants env FAKE_VERSION=26.0.0 scripts/mutants.sh shard 0/64
grep -Fq '+1.0.0 install cargo-mutants --version 27.1.0' "$work/calls" || fail 'old cargo-mutants kept'

# Mutation results keep one comment on the pull request, gone once every
# mutant is caught, through a synthetic GitHub API.
cat >"$work/bin/gh" <<'GH'
#!/bin/bash
printf '%s\n' "$*" >>"$GH_CALLS"
[[ $* == *--paginate* ]] && cat "$GH_OLD"
exit 0
GH
chmod +x "$work/bin/gh"
results="$work/mutants"
mkdir -p "$results"
printf 'a.rs:1:1: replace f with g\n' >"$results/missed.txt"
printf 'a.rs:2:1: one\na.rs:3:1: two\n' >"$results/caught.txt"
comment() {
    : >"$work/calls"
    printf '%s' "$1" >"$work/old"
    env PATH="$work/bin:$PATH" GH_CALLS="$work/calls" GH_OLD="$work/old" GITHUB_REPOSITORY=o/r PR=7 RUN=https://run \
        FORK="${2:-false}" GITHUB_STEP_SUMMARY="$work/summary" "$root/scripts/mutants-comment.sh" "$results"
}
printf 'a.rs:4:1: three\n' >"$results/previously_caught.txt"
comment ''
grep -q '^api repos/o/r/issues/7/comments -f body=<!-- mutants -->' "$work/calls" || fail 'no new comment'
grep -q '3 of 4 changes caught by a test' "$work/calls" || fail 'wrong tally'
rm "$results/previously_caught.txt"
grep -q 'a.rs:1:1: replace f with g' "$work/calls" || fail 'lived mutant not listed'
comment 99
grep -q '^api -X PATCH repos/o/r/issues/comments/99 -f body=' "$work/calls" || fail 'comment not edited'
comment '' true
[[ ! -s $work/calls ]] || fail 'a fork commented'
grep -q 'a.rs:1:1: replace f with g' "$work/summary" || fail 'no run summary'
rm "$results/missed.txt"
comment 99
grep -q '^api -X DELETE repos/o/r/issues/comments/99$' "$work/calls" || fail 'comment kept after all caught'
# Only a missed mutant and no caught list: zero caught, not a blank.
printf 'a.rs:1:1: replace f with g\n' >"$results/missed.txt"
rm "$results/caught.txt"
comment ''
grep -q '0 of 1 changes caught by a test' "$work/calls" || fail 'no caught list is not zero'
# A list too long for one comment is cut between lines, the fence stays closed, and the run page keeps every row.
for i in $(seq 1 3000); do printf 'src/long_file_name.rs:%s:9: replace f with g\n' "$i"; done >"$results/missed.txt"
comment ''
body_size=$(wc -c <"$work/calls")
((body_size <= 60000)) || fail "comment body is $body_size bytes"
grep -q 'more not shown here' "$work/calls" || fail 'no note about the cut rows'
[[ $(grep -c '^```$' "$work/calls") == 2 ]] || fail 'unbalanced fence after the cut'
grep -q 'long_file_name.rs:1000:9' "$work/calls" || fail 'first row lost'
grep -q 'long_file_name.rs:999:9' "$work/calls" && fail 'row past the limit kept'
grep -q 'Full report' "$work/calls" || fail 'no link after the cut'
[[ $(grep -c 'long_file_name' "$work/summary") -ge 3000 ]] || fail 'run summary lost rows'
printf 'a.rs:1:1: replace f with g\n' >"$results/missed.txt"
# Nothing to mutate leaves no results at all, which is the same as all caught.
rm -r "$results"
comment 99
grep -q '^api -X DELETE repos/o/r/issues/comments/99$' "$work/calls" || fail 'comment kept with no results'
# A test that allocates forever must abort, not take the runner down with it.
if command -v prlimit >/dev/null; then
    expect_code 0 mutants scripts/mutants.sh shard 0/64
    grep -q 'prlimit --as=8589934592$' "$work/calls.runner" || fail 'tests run without a memory limit'
fi
echo 'PASS mutation helper scripts'
