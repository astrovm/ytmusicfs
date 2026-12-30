#!/usr/bin/env bash
# Tests scripts/needs-mac.sh.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
cask=Casks/ytmusicfs.rb

# expect ANSWER FILE…
expect() {
    local expected=$1 answer
    shift
    answer=$(if (($#)); then printf '%s\n' "$@"; fi | scripts/needs-mac.sh)
    [[ $answer == "$expected" ]] || { echo "Got $answer, not $expected, for: $*" >&2; exit 1; }
}

[[ -f $cask ]] || { echo "$cask has another name now" >&2; exit 1; }
expect false "$cask"
# Each other file needs a Mac, also together with that one.
while IFS= read -r file; do
    [[ $file == "$cask" ]] || expect true "$file"
done < <(git ls-files)
expect true "$cask" Cargo.toml
expect true Cargo.toml "$cask"
expect true Casks/another.rb
expect true "more/$cask"
expect true "$cask.md"
# Nothing at all is not an answer to trust.
expect true
echo 'needs-mac.sh knows which changes need a Mac.'
