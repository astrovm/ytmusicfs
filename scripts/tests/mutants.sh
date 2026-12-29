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
mkdir -p "$repo/scripts" "$repo/src/nested" "$repo/gui/src" "$repo/milkdrop/src" "$repo/tests" "$work/bin"
cp scripts/mutants.sh "$repo/scripts/"
printf '[toolchain]\nchannel = "1.0.0"\n' >"$repo/rust-toolchain.toml"
printf 'fn a() {}\n' >"$repo/src/a.rs"
printf 'fn n() {}\n' >"$repo/src/nested/n.rs"
printf 'fn w() {}\n' >"$repo/gui/src/window.rs"
printf 'fn m() {}\n' >"$repo/milkdrop/src/m.rs"
printf 'fn b() {}\n' >"$repo/tests/b.rs"
printf 'notes\n' >"$repo/src/notes.md"
cat >"$work/bin/cargo" <<'CARGO'
#!/bin/bash
if [[ $1 == mutants && $2 == --version ]]; then echo "cargo-mutants ${FAKE_VERSION:-27.1.0}"; exit 0; fi
printf '%s\n' "$*" >>"$CARGO_CALLS"
env | grep '_RUNNER=' >"$CARGO_CALLS.runner"
echo "${CARGO_TARGET_DIR-unset}" >"$CARGO_CALLS.target"
[[ $1 == mutants ]] || exit 0
if [[ $* == *--list* ]]; then cat "$FAKE_LIST"; exit 0; fi
run=second
[[ $* == *' -- --lib' ]] && run=first
output=$(sed 's/.*--output \([^ ]*\) .*/\1/' <<<"$*")/mutants.out
rm -rf "$output"
mkdir -p "$output"
cp "$FAKE_RESULTS/$run"/*.txt "$output"
exit "$(cat "$FAKE_RESULTS/$run/status")"
CARGO
chmod +x "$work/bin/cargo"
git -C "$repo" init -q -b main
# The test commits are not Conventional Commits: keep any global commit hooks out.
git -C "$repo" config core.hooksPath /dev/null
git -C "$repo" add -A
git -C "$repo" -c user.name=t -c user.email=t@example.com commit -q -m base
git -C "$repo" checkout -q -b change
# What cargo-mutants says: the run, its exit status, and what it missed, timed out and caught.
says() {
    mkdir -p "$work/says/$1"
    echo "$2" >"$work/says/$1/status"
    printf '%s' "$3" >"$work/says/$1/missed.txt"
    printf '%s' "$4" >"$work/says/$1/timeout.txt"
    printf '%s' "$5" >"$work/says/$1/caught.txt"
}
says first 0 '' '' $'a.rs:9:9: caught\n'
says second 0 '' '' ''
printf '#!/bin/bash\nexit 1\n' >"$work/bin/unshare"
chmod +x "$work/bin/unshare"
mutants() {
    : >"$work/calls"
    (cd "$repo" && env -u CI PATH="$work/bin:$PATH" CARGO_CALLS="$work/calls" FAKE_RESULTS="$work/says" "$@")
}
found() { [[ $(cat "$repo/build/mutants/mutants.out/$1.txt") == "$2" ]] || fail "$1: $(cat "$repo/build/mutants/mutants.out/$1.txt")"; }

# Nothing changed in the program: nothing to mutate.
printf 'fn b() { 1; }\n' >"$repo/tests/b.rs"
printf 'more notes\n' >>"$repo/src/notes.md"
git -C "$repo" -c user.name=t -c user.email=t@example.com commit -q -am other
expect_code 0 mutants scripts/mutants.sh diff main
grep -q 'No changes to mutate' "$work/output" || fail 'no message for an empty diff'
[[ ! -s $work/calls ]] || fail 'cargo ran with nothing to mutate'

# Only changed Rust files of the programs go to cargo-mutants, nested ones included.
printf 'fn a() { 1; }\n' >"$repo/src/a.rs"
printf 'fn n() { 2; }\n' >"$repo/src/nested/n.rs"
printf 'fn w() { 3; }\n' >"$repo/gui/src/window.rs"
printf 'fn m() { 4; }\n' >"$repo/milkdrop/src/m.rs"
git -C "$repo" -c user.name=t -c user.email=t@example.com commit -q -am core
expect_code 0 mutants scripts/mutants.sh diff main
grep -Fq 'mutants -p ytmusicfs -p ytmusicfs-gui -p milkdrop ' "$work/calls" || fail 'not limited to the programs'
grep -Fq -- '--in-diff build/mutants/changes.diff' "$work/calls" || fail 'no --in-diff'
grep -Fq -- '--baseline' "$work/calls" && fail 'the unchanged code is not tested first'
grep -Fq -- '--in-place' "$work/calls" && fail 'in-place outside CI'
grep -Fq -- '--jobs 2' "$work/calls" || fail 'not two at once'
expect_code 0 mutants env CARGO_TARGET_DIR=/shared scripts/mutants.sh diff main
grep -Fxq unset "$work/calls.target" || fail 'copies share a build folder'
diff="$repo/build/mutants/changes.diff"
grep -q 'a/src/a.rs' "$diff" || fail 'a.rs missing from the diff'
grep -q 'a/src/nested/n.rs' "$diff" || fail 'nested file missing from the diff'
grep -q 'a/gui/src/window.rs' "$diff" || fail 'the window missing from the diff'
grep -q 'a/milkdrop/src/m.rs' "$diff" || fail 'MilkDrop missing from the diff'
grep -q 'b.rs' "$diff" && fail 'tests in the diff'
grep -q 'notes.md' "$diff" && fail 'markdown in the diff'

# CI mutates in place; the output directory can move.
expect_code 0 mutants env CI=true MUTANTS_OUTPUT=build/other scripts/mutants.sh diff main
grep -Fq -- '--in-place' "$work/calls" || fail 'no --in-place in CI'
grep -Fq -- '--jobs' "$work/calls" && fail 'copies in CI'
grep -Fq -- '--output build/other' "$work/calls" || fail 'output directory ignored'
expect_code 0 mutants env CI=true CARGO_TARGET_DIR=/cached scripts/mutants.sh diff main
grep -Fxq /cached "$work/calls.target" || fail 'build folder ignored in CI'

# CI divides many mutants into parts, and each one runs its own.
expect_code 0 mutants scripts/mutants.sh diff main 2/5
grep -Fq -- '--shard 2/5 --sharding round-robin -- --lib' "$work/calls" || fail 'no part of the changes'
divided() {
    local count=$1 wanted=$2
    seq "$count" >"$work/list"
    expect_code 0 mutants env FAKE_LIST="$work/list" scripts/mutants.sh parts main
    [[ $(cat "$work/output") == "$wanted" ]] || fail "$count mutants: $(cat "$work/output")"
}
divided 0 '[0]'
divided 75 '[0]'
divided 76 '[0,1]'
divided 99999 "[$(seq -s , 0 31)]"
expect_code 0 mutants scripts/mutants.sh parts HEAD
[[ $(cat "$work/output") == '[0]' ]] || fail 'no part without changes'

# A part of everything.
expect_code 0 mutants env MUTANTS_JOBS=5 scripts/mutants.sh shard 3/64
grep -Fq -- '--jobs 5' "$work/calls" || fail 'number of jobs ignored'
grep -Fq -- '--shard 3/64 --sharding round-robin' "$work/calls" || fail 'shard arguments wrong'

# The unit tests come first. What they miss is tried again with every test, whose exit status
# (2 missed, 3 timeout) passes through; the workflow decides.
[[ $(grep -c '^mutants' "$work/calls") == 1 ]] || fail 'tried again although all were caught'
grep -q -- ' -- --lib$' "$work/calls" || fail 'the unit tests are not first'
lived=$'a.rs:1:2: replace f -> Vec<u8> with vec![1]\n'
says first 2 "$lived"$'a.rs:3:4: replace + with *\n' $'a.rs:5:6: slow\n' $'a.rs:7:8: caught\n'
says second 2 "$lived" '' $'a.rs:3:4: replace + with *\n'
expect_code 2 mutants scripts/mutants.sh shard 3/64
again=$(sed -n 2p "$work/calls")
wanted='--re=^a\.rs:1:2: replace f -> Vec<u8> with vec!\[1\]$ --re=^a\.rs:3:4: replace \+ with \*$'
[[ $again == *"$wanted" ]] || fail "survivors are not tried again by name: $again"
[[ $again != *--shard* ]] || fail 'survivors are divided again'
found missed "${lived%$'\n'}"
found timeout 'a.rs:5:6: slow'
found caught $'a.rs:3:4: replace + with *\na.rs:7:8: caught'
# Programs that are tested at once must not see each other's mounts.
[[ $again == *'--jobs 1 '* ]] || fail 'whole programs are tested at once'
printf '#!/bin/bash\n' >"$work/bin/unshare"
expect_code 2 mutants scripts/mutants.sh shard 3/64
sed -n 2p "$work/calls" | grep -Fq -- '--jobs 2 ' || fail 'not two at once in their own mount tables'
grep -q '_RUNNER=/.*/scripts/mutants-runner.sh$' "$work/calls.runner" || fail 'tests run without limits'
printf '#!/bin/bash\nexit 1\n' >"$work/bin/unshare"
says second 0 '' '' "$lived"
expect_code 3 mutants scripts/mutants.sh shard 0/64
says first 2 "$lived" '' ''
expect_code 0 mutants scripts/mutants.sh shard 0/64
says first 3 '' $'a.rs:5:6: slow\n' ''
expect_code 3 mutants scripts/mutants.sh shard 0/64
[[ $(grep -c '^mutants' "$work/calls") == 1 ]] || fail 'tried a slow one again'
says first 2 "$lived" '' ''
says second 4 '' '' ''
expect_code 4 mutants scripts/mutants.sh shard 0/64
found missed "${lived%$'\n'}"
says first 4 '' '' ''
expect_code 4 mutants scripts/mutants.sh shard 0/64
[[ $(grep -c '^mutants' "$work/calls") == 1 ]] || fail 'went on after a broken run'
says first 0 '' '' ''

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
comment ''
grep -q '^api repos/o/r/issues/7/comments -f body=<!-- mutants -->' "$work/calls" || fail 'no new comment'
grep -q '2 of 3 changes caught by a test' "$work/calls" || fail 'wrong tally'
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

# What runs a test program: its status passes through, and it can't use all the memory.
cat >"$work/runner" <<RUNNER
#!/bin/bash
PATH="$work/bin:\$PATH" TMPDIR="$work/tmp" CALLS="$work/calls" exec "$root/scripts/mutants-runner.sh" "\$@"
RUNNER
chmod +x "$work/runner"
mkdir "$work/tmp"
expect_code 7 "$work/runner" bash -c 'ulimit -v; exit 7'
grep -Fxq 12582912 "$work/output" || fail 'tests run without a memory limit'
[[ -z $(ls -A "$work/tmp") ]] || fail 'the folder of the test was kept'
# The tests send signals to programs, which must not ignore more of them than usual.
expect_code 0 "$work/runner" grep SigIgn /proc/self/status
grep -Fxq "$(grep SigIgn /proc/self/status)" "$work/output" || fail 'tests ignore signals'
gone() {
    for _ in {1..100}; do
        kill -0 "$1" 2>/dev/null || return 0
        sleep 0.05
    done
    fail "$2"
}
# The first failed test of a mutant ends the program, and nobody waits for the others.
mkdir -p "$work/changed"/{,gui/,milkdrop/}src
while read -r source folder; do
    rm -f "$work/changed"/{,gui/,milkdrop/}src/a.rs
    echo 'fn a() { /* ~ changed by cargo-mutants ~ */ }' >"$work/changed/$source/a.rs"
    # shellcheck disable=SC2016
    expect_code 101 timeout 30 env --chdir="$work/changed/$folder" "$work/runner" bash -c 'echo $$ >"$1"
        echo "test a ... ok"; echo "test b ... FAILED"; exec sleep 60' _ "$work/started"
    [[ $(grep '^test ' "$work/output") == $'test a ... ok\ntest b ... FAILED' ]] || fail "wrong results: $(cat "$work/output")"
    gone "$(cat "$work/started")" 'a program goes on after a failed test'
    rm "$work/started"
done <<'FOLDERS'
src .
src gui
gui/src .
gui/src milkdrop
milkdrop/src .
milkdrop/src gui
FOLDERS
# Unchanged code goes on, and says at the end why a test failed.
expect_code 9 "$work/runner" bash -c 'echo "test b ... FAILED"; sleep 0.2; echo why; exit 9'
grep -Fxq why "$work/output" || fail 'nobody knows why the unchanged code fails'
# These words mean nothing elsewhere, and the last ones are not lost on a busy computer.
cat >"$work/bin/sed" <<SED
#!/bin/bash
$(command -v sed) "\$@" | { sleep 0.3; cat; }
SED
chmod +x "$work/bin/sed"
printf 'no test ... FAILED yet\nit FAILED\ntest c ... ok\nthe end' >"$work/lines"
expect_code 0 env --chdir="$work/changed" "$work/runner" cat "$work/lines"
cmp "$work/lines" "$work/output" || fail 'the results of a test are not complete'
rm "$work/bin/sed"
# Something that goes on can hold the output open.
# shellcheck disable=SC2016
expect_code 0 timeout 10 "$work/runner" bash -c 'setsid bash -c "echo \$\$ >\"\$1\"; exec sleep 60" _ "$1" &
    until [[ -s $1 ]]; do sleep 0.05; done' _ "$work/started"
gone "$(cat "$work/started")" 'a process that left the group goes on'
rm "$work/started"
# Neither does one with another environment, as every program has while it starts.
# shellcheck disable=SC2016
expect_code 0 "$work/runner" bash -c 'env -u TMPDIR sleep 20 </dev/null >/dev/null 2>&1 &
    echo $! >"$1"' _ "$work/started"
gone "$(cat "$work/started")" 'a process of the group goes on'
rm "$work/started"
# A test that ignores SIGTERM ends too, with everything it mounted, and nothing else.
cat >"$work/bin/findmnt" <<'FINDMNT'
#!/bin/bash
[[ -z ${INTERRUPT:-} ]] || kill -TERM "$PPID"
if [[ -n ${LATE:-} ]]; then
    echo >>"$LATE.looks"
    if [[ $WHEN == always || " $WHEN " == *" $(wc -l <"$LATE.looks") "* ]]; then
        sleep 20 </dev/null >/dev/null 2>&1 &
        echo $! >>"$LATE"
    fi
fi
echo /home/me/music
for folder in "$TMPDIR"/{a,b}; do grep -Fq " $folder" "$CALLS" || echo "$folder"; done
FINDMNT
cat >"$work/bin/umount" <<'UMOUNT'
#!/bin/bash
printf 'umount %s\n' "$*" >>"$CALLS"
[[ $* == */a ]]
UMOUNT
cat >"$work/bin/fusermount3" <<'FUSERMOUNT'
#!/bin/bash
printf 'fusermount3 %s\n' "$*" >>"$CALLS"
FUSERMOUNT
chmod +x "$work"/bin/{findmnt,umount,fusermount3}
: >"$work/calls"
# shellcheck disable=SC2016
"$work/runner" bash -c 'trap "" TERM; echo "test d ... ok"; setsid sleep 20 & sleep 0.2; echo "$TMPDIR $$" >"$1"
    while :; do sleep 0.1; done' _ "$work/started" >"$work/output" 2>&1 &
running=$!
until [[ -s $work/started ]]; do sleep 0.05; done
read -r folder process <"$work/started"
kill -TERM "$running" "$process"
status=0
wait "$running" || status=$?
[[ $status == 143 ]] || fail "a test that was ended says $status"
gone "$process" 'a test that ignores SIGTERM goes on'
grep -Fxq 'test d ... ok' "$work/output" || fail 'the results before the limit are lost'
[[ $(cat "$work/calls") == "umount --force --lazy $folder/a
umount --force --lazy $folder/b
fusermount3 -uz $folder/b" ]] || fail "wrong mounts removed: $(cat "$work/calls")"
# The limit can end while the runner cleans up.
expect_code 101 env --chdir="$work/changed" INTERRUPT=1 "$work/runner" bash -c 'echo "test b ... FAILED"; sleep 60'
[[ -z $(ls -A "$work/tmp") ]] || fail 'something is left after a signal'
# So can a program start that left the group. This runner looks for such programs more than once.
late() {
    rm -f "$work/late"*
    expect_code 101 timeout --kill-after 1 20 env --chdir="$work/changed" LATE="$work/late" WHEN="$1" "$work/runner" \
        bash -c 'echo "test b ... FAILED"; sleep 60'
}
late '1 3'
[[ $(wc -l <"$work/late") == 2 ]] || fail 'the cleaning ended too early'
while read -r process; do gone "$process" 'something that started during the cleaning goes on'; done <"$work/late"
late always
# It does not look longer than it has to.
late never
[[ $(wc -l <"$work/late.looks") -lt 10 ]] || fail 'the cleaning takes too long'
# Each test program has its own mount table where that is possible.
cat >"$work/bin/unshare" <<'UNSHARE'
#!/bin/bash
[[ $2 == true ]] && exit
echo "$OWN_MOUNTS $1"
shift
exec "$@"
UNSHARE
expect_code 3 "$work/runner" bash -c 'exit 3'
grep -Fxq -- '1 --mount' "$work/output" || fail 'programs share the mount table'
echo 'PASS mutation helper scripts'
