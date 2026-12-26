#!/usr/bin/env bash
# Writes the file that Homebrew installs a release from, `Casks/ytmusicfs.rb`.
# Usage: scripts/homebrew.sh VERSION SHA256SUMS [TAP]
# SHA256SUMS is the one of the release. TAP is the folder for `Casks`, this repository when it is
# not said.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
version=${1:?Which version?}
sums=${2:?Which SHA256SUMS?}
tap=${3:-.}
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "Not a version: $version" >&2; exit 1; }
values=(-e "s/@VERSION@/$version/")
for arch in AARCH64 X86_64; do
    file=YTMusicFS-v$version-macos-$(tr '[:upper:]' '[:lower:]' <<<"$arch").zip
    sum=$(awk -v name="$file" '$2 == name { print $1 }' "$sums")
    [[ $sum =~ ^[0-9a-f]{64}$ ]] || { echo "No checksum for $file" >&2; exit 1; }
    values+=(-e "s/@SHA256_$arch@/$sum/")
done
mkdir -p "$tap/Casks"
sed "${values[@]}" packaging/homebrew/ytmusicfs.cask.rb >"$tap/Casks/ytmusicfs.rb"
