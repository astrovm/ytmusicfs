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
finish() {
    trap - EXIT TERM
    # Whatever the test started has its folder in the environment, also after leaving its group.
    mapfile -t left < <(grep -lzs "^TMPDIR=$TMPDIR" /proc/[0-9]*/environ | grep -o '[0-9]\+')
    kill -KILL "${left[@]}" 2>/dev/null
    # A test that is killed while it reads its own mount waits for that mount forever.
    findmnt --raw --noheadings --output TARGET | grep -F "$TMPDIR/" | while read -r folder; do
        umount --force --lazy "$folder" 2>/dev/null || fusermount3 -uz "$folder"
    done
    rm -rf --one-file-system "$TMPDIR"
    exit "$1"
}
trap 'finish $?' EXIT
# cargo-mutants ends a test that hangs with SIGTERM. The tests handle that signal, so a mutant
# could ignore it: with job control they are in another process group and don't get it. They
# also don't start with SIGINT ignored, as other background commands do.
trap 'finish 143' TERM
set -m
# A mutant can allocate forever. Without a limit it fills the runner's memory and GitHub shuts
# the runner down, which loses every mutant in the part. With one, the test aborts and the
# mutant counts as caught. 8 GiB is half of a hosted runner.
prlimit --as=$((8 << 30)) "$@" </dev/null &
wait $!
