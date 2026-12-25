# YTMusicFS

**Your YouTube Music library as a folder.**

YTMusicFS is a YouTube Music FUSE filesystem. It mounts your library as a standard filesystem, so you can browse and play your music with any traditional audio player.

![Audacious with Winamp skin](https://github.com/user-attachments/assets/f148ef9e-90b1-4eca-86fd-02973209ff88)

## Requirements

- Linux with FUSE 3
- A YouTube Music account, logged in with a browser that `yt-dlp` can read cookies from, such as Brave, Chrome, or Firefox
- [`yt-dlp`](https://github.com/yt-dlp/yt-dlp), which finds the audio streams
- One JavaScript runtime, which `yt-dlp` needs for high quality streams
- Rust and a C compiler, to build it

## ⬇️ Install

**1. Install system dependencies:**

| Distro | Command |
| --- | --- |
| Debian/Ubuntu | `sudo apt install fuse3 build-essential git pipx` |
| Fedora/RHEL | `sudo dnf install fuse3 gcc git pipx` |
| Arch Linux | `sudo pacman -S fuse3 base-devel git python-pipx` |

Install Rust with [rustup](https://rustup.rs).

**2. Install yt-dlp.**
YouTube changes often, and an old `yt-dlp` stops working, so use one you can update yourself:

```bash
pipx install 'yt-dlp[default]'
```

`[default]` adds the scripts that `yt-dlp` runs in the JavaScript runtime.
If songs stop loading, run `pipx upgrade yt-dlp` first.

**3. Add a JavaScript runtime.**
`yt-dlp` needs one of `deno`, `node`, `bun`, or `quickjs` on the `PATH`.
Use your preferred install method; it does not need to come from the system package manager.

**4. Install YTMusicFS:**

```bash
git clone https://github.com/astrovm/ytmusicfs
cd ytmusicfs
cargo install --locked --path .
```

This puts `ytmusicfs` in `~/.cargo/bin`. Check the setup with `ytmusicfs doctor`.

To upgrade after pulling new changes, unmount and install again:

```bash
git pull
ytmusicfs unmount
cargo install --locked --path .
```

### Upgrade from the Python version

Your settings, saved library and downloaded songs are kept.

```bash
ytmusicfs unmount
pipx uninstall ytmusicfs
cargo install --locked --path .
ytmusicfs doctor
```

If you use the systemd service, run `ytmusicfs service install` again, because the program has moved.

## 🚀 Use

### Log in

YTMusicFS reads cookies from your browser when you mount with `--browser`.
Log in to YouTube Music in that browser before mounting.

### Mount

Create a mount point and mount with browser cookies.
This is the normal way to run YTMusicFS because it enables high quality streams and private library access.

```bash
mkdir -p ~/Music/ytmusic
ytmusicfs mount --mount-point ~/Music/ytmusic --browser brave
```

YTMusicFS remembers the last mount point and browser. After the first successful mount, you can just use:

```bash
ytmusicfs mount
```

- **`--browser brave`** tells `yt-dlp` which local browser profile to read cookies from. The cookies stay on your computer, in a private temporary folder that is deleted when you unmount.
- **Other browsers.** Replace `brave` with yours. Supported browsers include `brave`, `chrome`, `firefox`, and others supported by yt-dlp.

For debugging or custom paths:

```bash
ytmusicfs mount \
  --mount-point ~/Music/ytmusic \
  --browser brave \
  --cache-dir ~/.cache/ytmusicfs \
  --foreground \
  --debug
```

### Browse and play

Browse with your file manager or the terminal:

```bash
ls ~/Music/ytmusic
ls ~/Music/ytmusic/playlists
ls ~/Music/ytmusic/liked_songs
```

Play music with any audio player:

```bash
audacious ~/Music/ytmusic/playlists/MyFavorites/Song.m4a
mpv ~/Music/ytmusic/liked_songs/Artist\ -\ Song.m4a
```

| Folder | What's in it |
| --- | --- |
| `/playlists/` | Your YouTube Music playlists |
| `/liked_songs/` | Your liked songs |
| `/albums/` | Albums in your library |
| `/.ytmusicfs/status.json` | Lightweight mount status for debugging, including current refresh state |

### Unmount

```bash
ytmusicfs unmount                               # the active mount
ytmusicfs unmount --mount-point ~/Music/ytmusic # a specific path
```

## Commands

Every command looks like `ytmusicfs <command> [options]`.

| Command | What it does |
| --- | --- |
| `mount` | Mount YouTube Music as a filesystem |
| `unmount` | Unmount the active YouTube Music filesystem |
| `status` | Show saved settings and active mount state |
| `doctor` | Check the local setup: the FUSE helper, `yt-dlp`, a JavaScript runtime, and cache directory permissions |
| `config` | Show or update saved mount settings |
| `cache` | Inspect or clear the persistent cache |
| `repair` | Replace unavailable liked-song IDs with playable matches |
| `logs` | Show recent log lines (default last 50) |
| `service` | Manage an optional systemd user service |

### Status and config

```bash
ytmusicfs status
ytmusicfs config show
ytmusicfs doctor
```

Set saved defaults without mounting:

```bash
ytmusicfs config set mount-point ~/Music/ytmusic
ytmusicfs config set browser brave
```

### Cache

```bash
ytmusicfs cache stats
ytmusicfs cache clear
ytmusicfs cache refresh
```

- **`cache clear`** removes metadata and cached audio.
- **`cache refresh`** removes metadata only and keeps cached audio.
- **Works while mounted.** The mount process detects and applies the change automatically within a few seconds. If you mounted with `--cache-dir`, give the same one here.

### Repair dead liked songs

When a track is dead, YTMusicFS searches for a verified playable replacement and plays that one instead, in every folder that has the track.
That automatic repair does not change your YouTube Music account.
Each mount checks the dead tracks again, at most once a day when nothing was found, and replaced tracks after 30 days. A track that plays again comes back.

To also fix the liked state in your account, run:

```bash
ytmusicfs repair
```

- **Works while mounted.** The mount process detects and applies the change automatically within a few seconds without needing a remount.
- **Only dead tracks.** It only handles tracks in `/liked_songs` that are marked unavailable or were already replaced locally.
- **Current state first.** It fetches your liked songs again before it plans anything. It leaves a track alone when YouTube does not list it this time, or when it plays again.
- **Careful matching.** For each one, it searches YouTube Music by artist and title and verifies that the replacement can stream.
- **Asks first.** It prints the exact account changes before asking for confirmation.
- **What it changes.** If confirmed, it likes the replacement video, removes the like from the unavailable video, and updates the local cache.
- **Tracks without a replacement.** When a second search finds none either, or when nobody knows the name of a deleted video anymore, it offers to remove the like and the track.
- **Safe on failure.** It skips weak matches and reports failed API calls. A network error or a rate limit never counts as a dead track.

### Logs

```bash
ytmusicfs logs           # last 50 lines
ytmusicfs logs --tail 20 # last 20 lines
ytmusicfs logs --path    # print log file path
```

### Systemd user service

Install and manage an optional user service.
It uses the saved mount settings, so run one successful `ytmusicfs mount --mount-point ... --browser ...` first.
It also keeps the `PATH` of the shell you install it from, so install it again if you move `yt-dlp` or the JavaScript runtime.

```bash
ytmusicfs service install
ytmusicfs service start
ytmusicfs service stop
ytmusicfs service status
```

<details>
<summary><b>Full command line options</b></summary>

### ytmusicfs mount

```
Mount YouTube Music filesystem

Usage: ytmusicfs mount [OPTIONS]

Options:
  -m, --mount-point <MOUNT_POINT>  Mount point directory
  -f, --foreground                 Run in foreground
  -b, --browser <BROWSER>          Browser to use for cookies (e.g., 'chrome', 'firefox', 'brave')
  -c, --cache-dir <CACHE_DIR>      Cache directory
  -d, --debug                      Enable debug logging
  -h, --help                       Print help
```

### ytmusicfs unmount

```
Unmount YouTube Music filesystem

Usage: ytmusicfs unmount [OPTIONS]

Options:
  -m, --mount-point <MOUNT_POINT>  Mount point directory. Defaults to the active ytmusicfs mount
  -c, --cache-dir <CACHE_DIR>      Cache directory
  -d, --debug                      Enable debug logging
  -h, --help                       Print help
```

### Other commands

Every command has `--help`. All of them take `--debug`, and those that use the cache take `--cache-dir <CACHE_DIR>`.

```
ytmusicfs status
ytmusicfs doctor
ytmusicfs config show
ytmusicfs config set {browser,mount-point} <VALUE>
ytmusicfs cache {stats,clear,refresh}
ytmusicfs repair
ytmusicfs logs [--tail <N>] [--path]
ytmusicfs service {install,start,stop,restart,status}
```

</details>

## Features

- **Filesystem interface.** Access your YouTube Music library through a standard filesystem.
- **Traditional player support.** Play songs with any audio player that can read files.
- **Complete library access.** Browse playlists, liked songs, and albums.
- **Persistent authentication.** Uses your local browser cookies.
- **Better audio and private playlists.** Browser cookies give access to higher quality audio streams (up to 256kbps) and private playlists.
- **Disk caching.** Caches metadata and audio to improve browsing performance and enable offline playback of previously streamed songs.
- **On-demand streaming.** Streams audio directly from YouTube Music servers.
- **Automatic refresh.** Every mount refreshes your lists of playlists and albums and your liked songs in the background.

## How mounting and refresh work

- **Instant library.** On mount, YTMusicFS shows your saved library right away.
- **Background refresh.** It refreshes the playlist and album lists from YouTube Music in the background, so new playlists appear a few seconds after mounting.
- **First mount waits.** With nothing saved yet, the first mount waits for that fetch.
- **Liked songs later.** The expensive liked-song refresh runs later in a delayed background worker that waits for the mounted filesystem to be idle, so file managers do not wait on YouTube Music. After `ytmusicfs cache refresh` or `ytmusicfs cache clear`, it starts at once.
- **Songs inside a playlist or album.** They are saved for 30 days. To see changes sooner, run `ytmusicfs cache refresh`.
- **Same names.** When two songs, playlists or albums would have the same name, the later ones get their YouTube ID added, such as `Artist - Song [dQw4w9WgXcQ].m4a`.
- **Check progress.** The `/.ytmusicfs/status.json` file shows current refresh state.
- **No Premium, faster starts.** When an account does not receive the highest quality stream (format 141, which needs YouTube Music Premium), YTMusicFS retries extraction for a few tracks and then stops retrying, so songs start faster on accounts without Premium.

## Limitations

- **Links expire.** Stream URLs from YouTube Music expire after some time.
- **Estimated sizes.** File sizes are estimated from track duration until a song is first streamed or cached; reads still end at the real end of the audio.
- **Seeking.** May not be perfectly smooth in all players.
- **Metadata.** Things like album art may be limited depending on your player.

## 🛠️ Troubleshooting

**Authentication issues.**

- Log in to https://music.youtube.com in the browser passed to `--browser`.
- Keep that browser installed and available to `yt-dlp`.

**Playback issues.**

- Update `yt-dlp` first, for example with `pipx upgrade yt-dlp`. Most playback problems are changes on YouTube that a new version handles.
- Run `ytmusicfs doctor`, and look at `ytmusicfs logs`.
- Some players may not handle streaming URLs well; try different players.
- If audio stops, the stream URL may have expired; simply restart playback.
- If a liked song exists in YouTube Music but ytmusicfs reports `No such file or directory`, its cached video ID may be unavailable. Each mount looks for it again and repairs the local cache automatically; `ytmusicfs cache refresh` starts over with every track. Run `ytmusicfs repair` only when you also want to update your account likes.

**Audacious is slow with big folders.**

- Enable `Settings` > `Advanced` > `Do not load metadata for songs until played` before adding large directories such as `/liked_songs`. Otherwise Audacious may probe many uncached audio files while building the playlist, which is much slower than loading cached paths and streaming songs when they are played.
- Also disable `Settings` > `Song Info` > `Show popup information` so Audacious does not request extra song details while browsing.

**Performance issues.**

- Keep the cache directory on a fast disk for quicker metadata lookups.
- Reduce network calls by browsing directories fully before playing.

<details>
<summary><b>Development</b></summary>

The compiler is pinned in `rust-toolchain.toml`, and `rustup` installs it by itself.

```bash
cargo fmt --all
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked
```

Or run the checks in a container, which needs only `podman` and `/dev/fuse`:

```bash
scripts/check-container.sh test
scripts/check-container.sh coverage
scripts/check-container.sh check    # lint and coverage
```

- **`src/`** has one file per part, and each has its tests at its end. Many of them mount a real filesystem.
- **`tests/fake-youtube/`** is a local YouTube and a pretend `yt-dlp`. No test uses the network or an account.
- **`tests/program.rs`** runs the installed program the way a user does.
- **`tests/fixtures/python-cache.sql`** is a cache written by the Python version. It must keep working.

Every line and both sides of every branch must be tested; `scripts/coverage.sh` fails otherwise.

Mutation testing checks that the tests would notice a change to the code.
CI runs it on every pull request that touches `src/`, on the changed lines only,
and keeps one comment listing the changes no test caught.
Every Saturday it also runs a quarter of all the code and lists what lived in the open
"Missed mutants" issue.
It never blocks a merge: a lived change is a lead, not a failure.
It uses [cargo-mutants](https://mutants.rs), set up in `.cargo/mutants.toml` and driven by
`scripts/mutants.sh`. Changes that no test can notice go into that file, each with the reason.

</details>
