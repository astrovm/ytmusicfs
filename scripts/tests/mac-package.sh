#!/usr/bin/env bash
# Installs the app in build/packages with Homebrew, tries it, and removes it. It changes the
# Homebrew and the applications of this Mac, so it only runs on GitHub's.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
[[ ${GITHUB_ACTIONS:-} == true ]] || { echo 'Only for the runners of GitHub.' >&2; exit 2; }
version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)
packages=$PWD/build/packages
contents=/Applications/YTMusicFS.app/Contents
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

fail() {
    echo "$1" >&2
    exit 1
}

# The one for the other kind of processor is made on another runner, and not downloaded here.
for arch in aarch64 x86_64; do
    file=YTMusicFS-v$version-macos-$arch.zip
    if [[ -e $packages/$file ]]; then
        (cd "$packages" && shasum -a 256 "$file")
    else
        echo "$(shasum -a 256 <<<"$file" | cut -d ' ' -f 1)  $file"
    fi
done >"$scratch/sums"
export HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_ANALYTICS=1 HOMEBREW_DEVELOPER=1
brew tap-new --no-git astrovm/ytmusicfs >/dev/null
brew trust astrovm/ytmusicfs
tap=$(brew --repository astrovm/ytmusicfs)
scripts/homebrew.sh "$version" "$scratch/sums" "$tap"
brew style --cask astrovm/ytmusicfs/ytmusicfs
sed -i '' "s|https://github.com/.*/download/v#{version}|file://$packages|" "$tap/Casks/ytmusicfs.rb"
brew install --cask astrovm/ytmusicfs/ytmusicfs

command=$(brew --prefix)/bin/ytmusicfs
[[ $("$command" --version) == "YTMusicFS $version" ]] || fail 'It is another version.'
! xattr -p com.apple.quarantine "${contents%/*}" 2>/dev/null || fail 'macOS would refuse to open it.'
codesign --verify --deep --strict "${contents%/*}"
for program in "$contents"/MacOS/*; do
    oldest=$(vtool -show-build "$program" | awk '$1 == "minos" { print $2 }')
    [[ $oldest == 26.* ]] || fail "${program##*/} needs macOS $oldest."
    # Everything else must be in the app.
    ! otool -L "$program" | tail -n +2 | grep -vE '^\s+(/usr/lib/|/System/)' ||
        fail "${program##*/} needs these files."
done

# Mounts at login must start a file that is still there after an update.
mkdir -p "$scratch/home/.config/ytmusicfs"
echo '{"last_mount_point": "/music", "last_browser": "firefox"}' \
    >"$scratch/home/.config/ytmusicfs/config.json"
HOME=$scratch/home "$command" service install >/dev/null
agent=$(cat "$scratch"/home/Library/LaunchAgents/*.plist)
[[ $agent == *"<string>$command</string>"* || $agent == *"<string>$contents/MacOS/ytmusicfs</string>"* ]] ||
    fail "At login, it starts something else: $agent"

# The way the Finder opens it, and then many times, because a crash can be rare.
is_ready() {
    grep -qx 'ytmusicfs-gui: ready' "$scratch/log" ||
        { cat "$scratch/log" >&2; fail 'The window did not open.'; }
}
open -W --stdout "$scratch/log" --stderr "$scratch/log" --env HOME="$scratch/home" \
    "${contents%/*}" --args --smoke-test
is_ready
for _ in {1..10}; do
    HOME=$scratch/home "$contents/MacOS/ytmusicfs-gui" --smoke-test >"$scratch/log" 2>&1 ||
        { cat "$scratch/log" >&2; fail 'It ended with an error.'; }
    is_ready
done

brew uninstall --cask astrovm/ytmusicfs/ytmusicfs
[[ ! -e ${contents%/*} && ! -e $command ]] || fail 'Something is left.'
echo 'The app works.'
