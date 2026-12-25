#!/bin/sh
# Stands in for any program. It notes how it was called, and fails if there is a text for that.
folder=${0%/*}
name=${0##*/}
printf '%s\n' "$name $*" >> "$folder/calls"
if [ -e "$folder/$name.fails" ]; then
    cat "$folder/$name.fails" >&2
    exit 1
fi
