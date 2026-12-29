#!/usr/bin/env bash
# Runs one test program for scripts/mutants.sh, with limits that a mutant cannot escape.
# Usage: scripts/mutants-runner.sh PROGRAM [ARGUMENTS...]
set -uo pipefail
# YTMusicFS refuses to mount twice on one computer. With their own mount tables, programs that
# are tested at once don't see each other.
if [[ -z ${OWN_MOUNTS:-} ]] && unshare --mount true 2>/dev/null; then
    OWN_MOUNTS=1 exec unshare --mount "$0" "$@"
fi
TMPDIR=$(mktemp -d) || exit
export TMPDIR
program=
finish() {
    trap - EXIT
    # The limit can end while this cleans up.
    trap '' TERM
    [[ -z $program ]] || kill -KILL -- "-$program" 2>/dev/null
    # What left the group of the test has its folder in the environment. A program that starts
    # while this looks can escape once, so it looks until it has found nothing twice.
    quiet=0
    for _ in {1..20}; do
        mapfile -t left < <(export -n TMPDIR; grep -lzs "^TMPDIR=$TMPDIR" /proc/[0-9]*/environ)
        if kill -KILL "${left[@]//[!0-9]/}" 2>/dev/null; then quiet=0; else ((++quiet)); fi
        # A test that is killed while it reads its own mount waits for that mount forever.
        findmnt --raw --noheadings --output TARGET | grep -F "$TMPDIR/" | while read -r folder; do
            umount --force --lazy "$folder" 2>/dev/null || fusermount3 -uz "$folder"
        done
        ((quiet < 2)) || break
    done
    rm -rf --one-file-system "$TMPDIR"
    exit "$1"
}
trap 'finish $?' EXIT
# cargo-mutants ends a test that hangs with SIGTERM. The tests handle that signal, so a mutant
# could ignore it: with job control they are in another process group and don't get it. They
# also don't start with SIGINT ignored, as other background commands do.
trap 'finish 143' TERM
# The first failed test is enough. After some changes many tests fail, each only after it has
# waited for something, and all of them together would take longer than the limit.
trap 'finish 101' USR1
stop='/ \.\.\. FAILED$/q1'
# The tests only say at their end why they failed. Nobody asks that about a mutant, but when the
# unchanged code fails, its log is all there is.
folders=(src gui/src milkdrop/src)
grep -rqsF '~ changed by cargo-mutants ~' "${folders[@]}" "${folders[@]/#/../}" || stop=
mkfifo "$TMPDIR/results"
set -m
{
    sed --unbuffered "$stop" "$TMPDIR/results"
    [[ $? != 1 ]] || kill -USR1 $$
} 2>/dev/null &
reader=$!
# A mutant can allocate forever. Without a limit it fills the runner's memory and GitHub shuts
# the runner down, which loses every mutant in the part. With one, the test aborts and the
# mutant counts as caught. The tests of the window reserve 9 GiB, and a hosted runner has 16.
prlimit --as=$((12 << 30)) "$@" </dev/null >"$TMPDIR/results" &
program=$!
wait "$program"
status=$?
# The last lines. Something that the test left behind can hold the output open for longer.
for _ in {1..20}; do
    kill -0 "$reader" 2>/dev/null || break
    sleep 0.05
done
finish "$status"
