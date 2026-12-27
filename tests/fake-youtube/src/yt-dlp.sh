#!/bin/sh
# Stands in for yt-dlp. The folder it is in holds the answers and gets a list of the calls.
folder=${0%/*}
for last; do :; done

# Each answer is used once, and the last one again and again.
answers=$folder/answers/${last##*=}
number=1
while [ -e "$answers/$number.used" ] && [ -e "$answers/$((number + 1))" ]; do
    number=$((number + 1))
done
[ -e "$answers/$number" ] && : > "$answers/$number.used"
# A test that sees this can start another call, which gets the next answer.
printf '%s\n' "$*" >> "$folder/calls"

if [ "$3" = --cookies-from-browser ]; then
    if [ -e "$folder/locked" ]; then
        echo "WARNING: find-generic-password failed" >&2
        echo "WARNING: cannot decrypt v10 cookies: no key found" >&2
    fi
    if [ -e "$folder/cookies.txt" ]; then
        # The real one refuses to start from an empty file.
        [ -e "$last" ] && exit 3
        read -r first < "$folder/cookies.txt"
        # The real one deletes this copy of the browser's database only when it ends by itself.
        : > "${TMPDIR:-/tmp}/yt_dlp_cookies"
        [ "$first" = HANG ] && sleep 100
        cat "$folder/cookies.txt" > "$last"
    fi
    echo "Usage: yt-dlp [OPTIONS] URL [URL...]" >&2
    echo >&2
    echo "yt-dlp: error: You must provide at least one URL." >&2
    echo "Type yt-dlp --help to see a list of all options." >&2
    exit 2
fi

# The real one rewrites its cookies when it ends.
[ "$4" = --cookies ] && [ -s "$5" ] || exit 4
echo "changed by yt-dlp" >> "$5"

if [ ! -e "$answers/$number" ]; then
    echo "ERROR: [youtube] ${last##*=}: Video unavailable. This video is not available" >&2
    echo null
    exit 1
fi
read -r first < "$answers/$number"
case $first in
HANG) sleep 100 ;;
WAIT)
    while [ ! -e "$folder/go" ]; do sleep 0.02; done
    sed 1d "$answers/$number"
    ;;
ERROR:*)
    cat "$answers/$number" >&2
    echo null
    exit 1
    ;;
*) cat "$answers/$number" ;;
esac
