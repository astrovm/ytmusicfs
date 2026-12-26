---
name: verify-ytmusicfs
description: Verify YTMusicFS status, mount and playback, liked-song repair or window changes against a local YouTube Music fixture.
---

# Verify YTMusicFS

Run the affected journeys from the root of a clean, writable Linux checkout.
Record `git status --short` and `git rev-parse HEAD`. The container script
needs Podman and permission to mount with `/dev/fuse`. The first build can
download tools and crates.

The tests use temporary homes, a local server and a fake `yt-dlp`.
`tests/fake-youtube/` sets the executable bits on its scripts even when
already set. Use a disposable writable copy if the checkout is read-only.
Keep personal browser profiles and desktop sockets outside the container.
Never run `repair` on a real account to test this flow.

## Status and failed sign-in

```sh
scripts/check-container.sh test --test program -- the_installed_program_works a_mount_that_fails
```

`tests/program.rs` checks that a new home reports `Active mount: none`.
An invalid settings file warns in text mode and leaves `status --json`
parseable. A signed-out Brave fixture must exit 1, leave the saved browser
unset and remove its temporary cookies.

## Confirm or cancel liked-song repairs

```sh
scripts/check-container.sh test --lib -- repair_changes_the_account_after_a_yes repair_changes_nothing_without_a_yes
scripts/check-container.sh test --test program -- a_signal_while_repair_asks
```

The two cases in `src/cli.rs` start with two unavailable likes. Yes replaces
one and removes one, leaving `new1` and `fine`. A blank answer, EOF, `n` or
`yep` must keep all three original likes and send zero like or unlike requests.
Interrupting the prompt with SIGINT must exit 130 and remove temporary cookies.

## Read a mounted track and unmount

```sh
scripts/check-container.sh test --test program -- a_background_mount a_signal_does_not_wait_for_a_paused_player
```

The mount must outlive its launcher. The test reads all 700,000 fixture bytes
at `music/playlists/Mix/Artist - One.m4a`, rejects a second mount, requests a
cache clear and checks that status returns to `Active mount: none`. The second
case must exit on SIGTERM even with a file open.

## Close and reopen the window

```sh
scripts/check-container.sh test-window --test window -- a_person_mounts_and_unmounts
```

`gui/tests/window.rs` uses Xvfb and xdotool inside the image. It mounts by
keyboard, reads the same track under `Music/ytmusic`, quits with Ctrl+Q and
checks the mount is still present. Reopening and choosing Unmount must remove
it. A ready message alone only proves startup.

## Evidence and cleanup

Record the revision, command and an `... ok` line for **each** requested name.
The program and window runners can exit successfully with zero matches. Treat
a missing name, panic, timeout or surviving mount as incomplete. If FUSE is
unavailable, use an isolated Rust container with the pinned toolchain and
cached crates. Replace `scripts/check-container.sh test` with
`cargo test --locked --offline` for the first two sections only. Report the
mount and window checks as pending.

The harnesses dispose of temporary homes and attempt to unmount on failure.
Check that the test container exited and `git status --short` is unchanged.
Leave unrelated mounts and caches alone. This verifies synthetic reads and
fixture requests. Live sign-in, playback through a music player and real
account changes remain untested.
