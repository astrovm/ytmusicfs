#!/usr/bin/env bash
# Makes the downloads of a release, for the kind of processor it runs on.
# Usage: scripts/package.sh build      the programs. On Linux, in a container, into build/programs
#        scripts/package.sh archive    the command alone, as .tar.gz
#        scripts/package.sh appimage   needs APPIMAGETOOL and APPIMAGE_RUNTIME, the paths of
#                                      appimagetool and of the program that starts an AppImage
#        scripts/package.sh flatpak    needs flatpak-builder and the runtime in packaging/*.yml
#        scripts/package.sh mac        the app, on a Mac. It is signed with SIGNING_IDENTITY from
#                                      SIGNING_KEYCHAIN, when they are set.
# The last four pack what `build` made, into build/packages.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
id=io.github.astrovm.YTMusicFS
arch=$(uname -m | sed 's/^arm64$/aarch64/')
version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)
name=YTMusicFS-v$version
programs=build/programs
packages=build/packages

# The libraries of the window that a desktop can lack, and those they need. Every desktop has
# the rest, and must use its own: https://github.com/AppImage/AppImages/blob/master/excludelist
copy_libraries() {
    local folder=$1 known library path
    known=$(ldconfig -p)
    mkdir -p "$folder"
    for library in libxkbcommon.so.0 libxkbcommon-x11.so.0 libxcb-xkb.so.1 libXcursor.so.1 \
        libXrender.so.1 libXfixes.so.3 libXi.so.6 libXext.so.6; do
        path=$(awk -v name="$library" '$1 == name { print $NF; exit }' <<<"$known")
        [[ -n $path ]] || { echo "Missing $library" >&2; exit 1; }
        cp -L "$path" "$folder/"
    done
}

copy_licenses() {
    local crates folder=$1
    crates=$(echo "${CARGO_HOME:-$HOME/.cargo}"/registry/src/*/)
    cp "$crates"gpui-0.*/LICENSE-APACHE "$folder/GPUI-LICENSE"
    # This license asks to say where the source is.
    {
        echo 'YTMusicFS reads songs with Symphonia, without changes to it.'
        echo 'Its source is at https://github.com/pdeljanov/Symphonia, with this license:'
        echo
        cat "$crates"symphonia-0.*/LICENSE
    } >"$folder/SYMPHONIA-LICENSE"
    cp "$crates"re_rav1d-0.*/COPYING "$folder/RAV1D-LICENSE"
    cp milkdrop/LICENSES.txt "$folder/MILKDROP-LICENSES"
}

# Every size of the icon, in the file that a Mac wants.
draw_icon() {
    local folder=build/YTMusicFS.iconset pair
    rm -rf "$folder"
    mkdir -p "$folder"
    for pair in 16:16x16 32:16x16@2x 32:32x32 64:32x32@2x 128:128x128 256:128x128@2x \
        256:256x256 512:256x256@2x 512:512x512 1024:512x512@2x; do
        sips -s format png -z "${pair%%:*}" "${pair%%:*}" gui/assets/icon.svg \
            --out "$folder/icon_${pair#*:}.png" >/dev/null
    done
    iconutil -c icns "$folder" -o "$1"
    rm -r "$folder"
}

# Without a certificate, it can start, but macOS forgets what the user allowed at every update.
sign() {
    local options=(--force --timestamp=none --sign "${SIGNING_IDENTITY:--}")
    [[ -z ${SIGNING_KEYCHAIN:-} ]] || options+=(--keychain "$SIGNING_KEYCHAIN")
    codesign "${options[@]}" --identifier "$id.command" "$1/Contents/MacOS/ytmusicfs"
    codesign "${options[@]}" --identifier "$id" "$1"
    codesign --verify --deep --strict "$1"
}

case "${1:-}" in
    build)
        if [[ $(uname -s) == Darwin ]]; then
            # One after the other, as on Linux. Built together, they would share the features of
            # their libraries.
            cargo build --release --locked --package ytmusicfs
            exec cargo build --release --locked --package ytmusicfs-gui
        fi
        command -v podman >/dev/null || { echo 'Missing tool: podman' >&2; exit 1; }
        image=localhost/ytmusicfs-packages
        podman build -t "$image" -f packaging/Containerfile packaging
        exec podman run --rm --cpus "${CARGO_BUILD_JOBS:-4}" --volume "$PWD:/app" \
            --env CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}" \
            --env CARGO_HOME=/app/target/packages/cargo-home \
            --env CARGO_TARGET_DIR=/app/target/packages \
            "$image" scripts/package.sh --inside
        ;;
    --inside)
        target=$arch-unknown-linux-musl
        # The mounted rust-toolchain.toml selects the compiler that needs this target.
        rustup toolchain install --no-self-update
        rustup target add "$target"
        cargo build --release --locked --target "$target" --package ytmusicfs
        # The window finds the libraries next to it by itself. An environment variable for them
        # would also reach yt-dlp and the file manager.
        # shellcheck disable=SC2016
        RUSTFLAGS='-C link-arg=-Wl,--disable-new-dtags,-rpath,$ORIGIN/../lib' \
            cargo build --release --locked --package ytmusicfs-gui
        rm -rf "$programs"
        mkdir -p "$programs"
        cp "$CARGO_TARGET_DIR/$target/release/ytmusicfs" "$CARGO_TARGET_DIR/release/ytmusicfs-gui" \
            "$programs/"
        copy_licenses "$programs"
        copy_libraries "$programs/lib"
        ;;
    archive)
        folder=ytmusicfs-v$version-linux-$arch
        rm -rf "build/$folder"
        mkdir -p "build/$folder" "$packages"
        cp "$programs/ytmusicfs" LICENSE README.md "build/$folder/"
        tar -C build --owner 0 --group 0 -czf "$packages/$folder.tar.gz" "$folder"
        rm -r "build/$folder"
        ;;
    appimage)
        : "${APPIMAGETOOL:?Set APPIMAGETOOL to the path of appimagetool}"
        # Without it, the tool downloads one that changes and that nobody checks.
        : "${APPIMAGE_RUNTIME:?Set APPIMAGE_RUNTIME to the path of the AppImage runtime}"
        app=build/AppDir
        share=$app/usr/share
        rm -rf "$app"
        mkdir -p "$app/usr/bin" "$share/licenses/ytmusicfs" "$packages"
        cp packaging/AppRun "$app/"
        cp "$programs"/ytmusicfs{,-gui} "$app/usr/bin/"
        cp -r "$programs/lib" "$app/usr/"
        cp LICENSE "$programs"/{GPUI-LICENSE,SYMPHONIA-LICENSE,RAV1D-LICENSE,MILKDROP-LICENSES} \
            "$share/licenses/ytmusicfs/"
        install -Dm644 -t "$share/metainfo" "packaging/$id.metainfo.xml"
        install -Dm644 -t "$share/applications" "packaging/$id.desktop"
        install -Dm644 gui/assets/icon.svg "$share/icons/hicolor/scalable/apps/$id.svg"
        cp "packaging/$id.desktop" "$app/"
        cp gui/assets/icon.svg "$app/$id.svg"
        # File managers show this one, and they need a PNG.
        cp gui/assets/icon-256.png "$app/.DirIcon"
        # Lets AppImage programs update it from the releases.
        updates="gh-releases-zsync|astrovm|ytmusicfs|latest|YTMusicFS-v*-$arch.AppImage.zsync"
        file=$name-$arch.AppImage
        ARCH=$arch "$APPIMAGETOOL" --appimage-extract-and-run --runtime-file "$APPIMAGE_RUNTIME" \
            -u "$updates" "$app" "$packages/$file"
        # The tool leaves it in the current folder.
        [[ ! -e $file.zsync ]] || mv "$file.zsync" "$packages/"
        [[ -e $packages/$file.zsync ]] || { echo 'No update information: install zsync' >&2; exit 1; }
        ;;
    flatpak)
        mkdir -p "$packages"
        flatpak-builder --user --force-clean --state-dir=build/flatpak-state \
            --repo=build/flatpak-repo build/flatpak "packaging/$id.yml"
        # Tells where the runtime is, for computers that do not know Flathub.
        flatpak build-bundle --runtime-repo=https://flathub.org/repo/flathub.flatpakrepo \
            build/flatpak-repo "$packages/$name-$arch.flatpak" "$id"
        ;;
    mac)
        app=build/YTMusicFS.app
        contents=$app/Contents
        target=${CARGO_TARGET_DIR:-target}/release
        rm -rf "$app"
        mkdir -p "$contents/MacOS" "$contents/Resources" "$packages"
        cp "$target"/ytmusicfs{,-gui} "$contents/MacOS/"
        cp LICENSE "$contents/Resources/"
        copy_licenses "$contents/Resources"
        draw_icon "$contents/Resources/YTMusicFS.icns"
        sed "s/@VERSION@/$version/" packaging/Info.plist >"$contents/Info.plist"
        plutil -lint "$contents/Info.plist" >/dev/null
        sign "$app"
        ditto -c -k --keepParent "$app" "$packages/$name-macos-$arch.zip"
        ;;
    *)
        echo 'Usage: scripts/package.sh build|archive|appimage|flatpak|mac' >&2
        exit 2
        ;;
esac
