#!/usr/bin/env bash
# Runs the checks in a container, without the host's home folder, credentials or services. The
# tests mount real FUSE filesystems, so it gets /dev/fuse and may mount inside its namespace.
# Usage: scripts/check-container.sh [test|test-window|lint|coverage|check|mutants ARGUMENTS...]
set -euo pipefail

if [[ ${1:-} != --inside ]]; then
    command -v podman >/dev/null || { echo 'Missing tool: podman' >&2; exit 1; }
    repo=$(cd "$(dirname "$0")/.." && pwd)
    image=localhost/ytmusicfs-checks
    scratch=${CHECK_SCRATCH:-$repo/target/agent/tmp}
    mkdir -p "$scratch"
    nice -n 10 podman build -t "$image" -f "$repo/scripts/Containerfile.test" "$repo/scripts"
    exec nice -n 10 podman run --rm --cpus "${CARGO_BUILD_JOBS:-4}" --memory 12g \
        --pids-limit 16384 \
        --device /dev/fuse --cap-add SYS_ADMIN --security-opt apparmor=unconfined \
        --volume "$repo:/app" --volume "$scratch:/tmp" \
        --env CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}" \
        --env MUTANTS_JOBS --env MUTANTS_OUTPUT --env MUTANTS_TIMEOUT \
        --env CARGO_HOME=/app/target/agent/cargo-home \
        --env CARGO_TARGET_DIR=/app/target/agent/container \
        "$image" bash scripts/check-container.sh --inside "$@"
fi

[[ -f /run/.containerenv || -f /.dockerenv ]] || {
    echo 'The inner checks require a container.' >&2
    exit 1
}
shift
mode=${1:-check}
if (($#)); then shift; fi

lint() {
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets -- -D warnings
    shellcheck packaging/AppRun scripts/*.sh scripts/tests/*.sh tests/fake-youtube/src/*.sh
    scripts/tests/mutants.sh
}

case "$mode" in
    test) cargo test --locked "$@" ;;
    test-window) cargo test --locked --package ytmusicfs-gui "$@" ;;
    lint) lint ;;
    coverage) scripts/coverage.sh ;;
    check)
        lint
        scripts/coverage.sh
        ;;
    mutants) scripts/mutants.sh "$@" ;;
    *)
        echo "Unknown check: $mode" >&2
        exit 2
        ;;
esac
