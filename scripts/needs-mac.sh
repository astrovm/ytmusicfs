#!/usr/bin/env bash
# Says if a change needs the checks on a Mac: `true` or `false`.
# Usage: git diff --name-only --no-renames BASE HEAD | scripts/needs-mac.sh
# Only a new version for Homebrew does not. The release workflow writes that file from
# `packaging/homebrew/`, which is what `scripts/tests/mac-package.sh` tries.
set -euo pipefail
changed=$(cat)
if [[ $changed == Casks/ytmusicfs.rb ]]; then
    echo false
else
    echo true
fi
