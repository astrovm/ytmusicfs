#!/usr/bin/env bash
# Puts the certificate that signs a release into a keychain of its own, for `scripts/package.sh
# mac`. A user's permissions for the app only survive an update signed with the same one.
# It needs MACOS_SIGNING_P12, a PKCS #12 file as base64, and MACOS_SIGNING_PASSWORD. They can come
# from scripts/create-macos-signing.sh of https://github.com/astrovm/PkgDeck.
set -euo pipefail
: "${MACOS_SIGNING_P12:?}" "${MACOS_SIGNING_PASSWORD:?}" "${RUNNER_TEMP:?}" "${GITHUB_ENV:?}"
umask 077
keychain=$RUNNER_TEMP/signing.keychain-db
archive=$(mktemp "$RUNNER_TEMP/signing.XXXXXX")
trap 'rm "$archive"' EXIT
password=$(openssl rand -hex 32)
echo "::add-mask::$password"
base64 --decode <<<"$MACOS_SIGNING_P12" >"$archive"
security create-keychain -p "$password" "$keychain"
security set-keychain-settings -lut 21600 "$keychain"
security unlock-keychain -p "$password" "$keychain"
security import "$archive" -f pkcs12 -k "$keychain" -P "$MACOS_SIGNING_PASSWORD" -T /usr/bin/codesign
security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$password" "$keychain" \
    >/dev/null
# codesign only builds the chain of a certificate from the keychains in this list.
others=$(security list-keychains -d user | tr -d '"')
# shellcheck disable=SC2086 # One word for each. On this runner, no path has a space.
security list-keychains -d user -s $others "$keychain"
identities=$(security find-identity -p codesigning "$keychain" |
    awk '$2 ~ /^[0-9A-F]{40}$/ { print $2 }' | sort -u)
[[ $(wc -w <<<"$identities") -eq 1 ]] ||
    { echo 'The archive must have exactly one certificate that can sign code.' >&2; exit 1; }
printf 'SIGNING_KEYCHAIN=%s\nSIGNING_IDENTITY=%s\n' "$keychain" "$identities" >>"$GITHUB_ENV"
