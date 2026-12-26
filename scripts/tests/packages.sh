#!/usr/bin/env bash
# Tries the packages in build/packages as someone who downloaded them would, in empty home
# folders and on virtual screens.
# Usage: scripts/tests/packages.sh archive|appimage|flatpak
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
arch=$(uname -m)
version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)
packages=$PWD/build/packages
id=io.github.astrovm.YTMusicFS
oldest=docker.io/library/ubuntu:22.04
scratch=$(mktemp -d)
trap clean_up EXIT
mkdir "$scratch/home"
# Not the desktop of whoever runs this: its services would replace the real ones.
mkdir -m 700 "$scratch/run"

fail() {
    echo "$1" >&2
    exit 1
}

clean_up() {
    # Services that the Flatpak's session started, which can outlive it.
    grep -lzsx "XDG_RUNTIME_DIR=$scratch/run" /proc/[0-9]*/environ | cut -d / -f 3 | xargs -r kill || true
    # The Flatpak's session mounts the documents of its programs here.
    ! mountpoint --quiet "$scratch/run/doc" || fusermount3 -uz "$scratch/run/doc"
    rm -rf --one-file-system "$scratch"
}

# Succeeds when the output of a program has a line. It reads all of it: with a pipe to `grep -q`,
# the program can fail because nobody reads the rest.
prints() {
    local line=$1 output
    shift
    output=$("$@") && grep -qxF -- "$line" <<<"$output"
}

# Mounts at login must start a file that is still there after a restart.
service_starts() {
    local expected=$1
    shift
    mkdir -p "$scratch/bin" "$scratch/home/.config/ytmusicfs"
    ln -sf "$(command -v true)" "$scratch/bin/systemctl"
    echo '{"last_mount_point": "/music", "last_browser": "firefox"}' \
        >"$scratch/home/.config/ytmusicfs/config.json"
    PATH=$scratch/bin:$PATH clean "$@" service install >/dev/null
    prints "ExecStart=\"$expected\" mount --foreground --log" \
        cat "$scratch/home/.config/systemd/user/ytmusicfs.service" ||
        fail 'The service does not start a file that stays.'
}

# Runs a program without anything from this session.
clean() {
    env -i HOME="$scratch/home" PATH="$PATH" XDG_RUNTIME_DIR="$scratch/run" \
        DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent "$@"
}

is_ready() {
    grep -qx 'ytmusicfs-gui: ready' "$1" || { cat "$1" >&2; fail 'The window did not open.'; }
}

case "${1:-}" in
    archive)
        folder=ytmusicfs-v$version-linux-$arch
        tar -C "$scratch" -xzf "$packages/$folder.tar.gz"
        program=$scratch/$folder/ytmusicfs
        [[ $(clean "$program" --version) == "YTMusicFS $version" ]]
        # It needs nothing from the system, also not its C library.
        for system in "$oldest" docker.io/library/alpine:3; do
            prints "Version: $version" \
                podman run --rm --volume "$program:/ytmusicfs:ro" "$system" /ytmusicfs status ||
                fail "It does not start on $system."
        done
        ;;
    appimage)
        # A name in small letters once looked like a mount of its own.
        image=$scratch/ytmusicfs.AppImage
        cp "$packages/YTMusicFS-v$version-$arch.AppImage" "$image"
        [[ $(clean "$image" --version) == "YTMusicFS $version" ]]
        prints 'Active mount: none' clean "$image" status || fail 'It sees its own mount.'
        service_starts "$image" "$image"
        clean xvfb-run --auto-servernum "$image" --smoke-test >"$scratch/log" 2>&1 || true
        is_ready "$scratch/log"
        # Only what every desktop has, on the oldest system it is for.
        podman run --rm --env APPIMAGE_EXTRACT_AND_RUN=1 --env DEBIAN_FRONTEND=noninteractive \
            --volume "$image:/ytmusicfs.AppImage:ro" "$oldest" sh -euc '
                apt-get update >/dev/null
                apt-get install -y --no-install-recommends libegl1 libfontconfig1 libfreetype6 \
                    libgl1-mesa-dri libxcb1 mesa-vulkan-drivers xvfb xauth fonts-dejavu-core >/dev/null
                xvfb-run --auto-servernum /ytmusicfs.AppImage --smoke-test
            ' >"$scratch/log" 2>&1 || true
        is_ready "$scratch/log"
        ;;
    flatpak)
        # An own installation, so that this leaves nothing behind.
        export FLATPAK_USER_DIR=$scratch/flatpak
        flatpak install --user -y --noninteractive --no-deps \
            "$packages/YTMusicFS-v$version-$arch.flatpak" >/dev/null
        app=$FLATPAK_USER_DIR/app/$id/current/active/files/bin/ytmusicfs
        service_starts "$(readlink -f "$FLATPAK_USER_DIR/app/$id/current")/active/files/bin/ytmusicfs" \
            "$(readlink -f "$app")"
        # The window asks the command outside the sandbox, through the session bus.
        env -u WAYLAND_DISPLAY HOME="$scratch/home" XDG_RUNTIME_DIR="$scratch/run" \
            dbus-run-session -- xvfb-run --auto-servernum \
            flatpak run --user "$id" --smoke-test >"$scratch/log" 2>&1 || true
        is_ready "$scratch/log"
        ;;
    *)
        echo 'Usage: scripts/tests/packages.sh archive|appimage|flatpak' >&2
        exit 2
        ;;
esac
echo "The $1 works."
