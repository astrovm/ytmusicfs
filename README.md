# YTMusicFS

**YouTube Music in a classic player, and as a folder.**

- **The player** looks and works like Winamp 2, with its skins. It plays directly from YouTube Music.
- **The folder** is a FUSE filesystem with your library, so any other audio player can play it too.

It runs on Linux and macOS.

![The player with its equalizer and playlist](https://github.com/user-attachments/assets/11a52f8a-a6e4-43ba-92f3-0109e8d57db8)

A command for the terminal does everything except the player.

## Requirements

- One of these systems:
  - **Linux** on a 64-bit Intel, AMD or ARM processor, with FUSE 3 for the folder, and with PipeWire or PulseAudio for the player. Desktops have one of them.
  - **macOS** 26 or later for the player, and 27 or later for the folder. Macs with an Intel processor only get the player, because macOS 26 is their last version.
- A YouTube Music account, logged in with Firefox, Chrome, Brave, Chromium, Edge, Vivaldi or Opera

## ⬇️ Install

### On a Mac

```bash
brew tap astrovm/ytmusicfs https://github.com/astrovm/ytmusicfs
brew trust astrovm/ytmusicfs
brew install --cask astrovm/ytmusicfs/ytmusicfs
```

[Homebrew](https://brew.sh) installs the player and the command `ytmusicfs`. Trusting the tap lets `brew upgrade` update them.
Then open **YTMusicFS**, press `Command+P`, and **Download** the two programs that it needs. They are the ones of step 3 below.

macOS protects the cookies of your browser. YTMusicFS tells you what is missing, and opens the right page of **System Settings**:

- **All browsers, on macOS 27.** Turn on your browser for **YTMusicFS** in **Privacy & Security** > **Files & Folders**.
- **Chrome, Brave, Edge and others like them.** macOS also asks for the password of your Mac, to use the browser's key in your keychain. **Allow** asks again when YTMusicFS reads the cookies again, about every 20 minutes while you use it. **Always Allow** asks only once, but it allows the program `security` of macOS, so other programs that you run can read this key too.
- **Safari** is not offered, because it needs more. Give **YTMusicFS** access in **Privacy & Security** > **Full Disk Access**, and run `ytmusicfs config set browser safari`.

### On Linux

**1. Install FUSE 3.** Most desktops already have it. The player works without it, and the settings tell you when it is missing.

| Distro | Command |
| --- | --- |
| Debian/Ubuntu | `sudo apt install fuse3` |
| Fedora/RHEL | `sudo dnf install fuse3` |
| Arch Linux | `sudo pacman -S fuse3` |

**2. Get YTMusicFS.** [Install it with Flatpak](https://flatpak.4st.li/apps/io.github.astrovm.YTMusicFS/install/), or run:

```bash
flatpak install https://flatpak.4st.li/io.github.astrovm.YTMusicFS.flatpakref
```

The player is then in your app menu, and it updates with your other Flatpaks.

Or download a file from the [latest release](https://github.com/astrovm/ytmusicfs/releases/latest):

| File | What you get | How to start it |
| --- | --- | --- |
| `.AppImage` | The player and the command, in one file | `chmod +x YTMusicFS-*.AppImage`, then open it. With a command, such as `./YTMusicFS-*.AppImage status`, it is `ytmusicfs`. |
| `.flatpak` | The player, in your app menu, without updates | `flatpak install ./YTMusicFS-*.flatpak` |
| `.tar.gz` | The command alone, for any distribution | `tar xf ytmusicfs-*.tar.gz`, then copy `ytmusicfs` to a folder in your `PATH`, such as `~/.local/bin` |

`x86_64` is for Intel and AMD processors, and `aarch64` for ARM.
The player needs Ubuntu 22.04, Debian 12, Fedora 36 or newer as an AppImage, and any distribution with Flatpak as a Flatpak. The AppImage uses the OpenGL libraries of your distribution (`libGL.so.1` and `libEGL.so.1`), which desktops already have.

**3. Get yt-dlp and Deno.**
[`yt-dlp`](https://github.com/yt-dlp/yt-dlp) finds the audio streams, and it needs a JavaScript runtime for the high quality ones.
Press `Ctrl+P` in the player and then **Download**, or run:

```bash
ytmusicfs setup
```

- **Where.** They go to `~/.local/share/ytmusicfs/bin`, about 140 MB. Nothing else on your computer uses them.
- **Checked.** Each download must match the SHA-256 that its project publishes.
- **Always new.** YouTube changes often, and an old `yt-dlp` stops working. While it plays or is mounted, YTMusicFS updates its own copy once a day.
- **Your own copy also works.** Without `ytmusicfs setup`, it uses the `yt-dlp` in your `PATH`, with `deno`, `node`, `bun`, or `quickjs`. You update those yourself.

### Build it yourself

You need Rust from [rustup](https://rustup.rs) and a C compiler (`build-essential` on Debian/Ubuntu, `gcc` on Fedora/RHEL, `base-devel` on Arch Linux, `xcode-select --install` on a Mac).

```bash
git clone --recurse-submodules https://github.com/astrovm/ytmusicfs
cd ytmusicfs
cargo install --locked --path .        # the command
cargo install --locked --path gui      # the player
```

This puts `ytmusicfs` and `ytmusicfs-gui` in `~/.cargo/bin`. On a Mac, `scripts/package.sh build` and then `scripts/package.sh mac` make the app. The player also needs CMake (`brew install cmake` on a Mac). On Linux, it needs a C++ compiler and the development files of libxcb, libxkbcommon, Fontconfig, FreeType, OpenGL and EGL as well: `sudo apt install cmake libxcb1-dev libxkbcommon-dev libxkbcommon-x11-dev libfontconfig-dev libfreetype-dev libgl-dev libegl-dev` on Debian/Ubuntu.

To upgrade, unmount, run `git pull` and `git submodule update --init --recursive`, and install again.

### Upgrade from the Python version

Your settings, saved library and downloaded songs are kept.

```bash
ytmusicfs unmount
pipx uninstall ytmusicfs
```

Then install this version, and check it with `ytmusicfs doctor`.

If you use the systemd service, run `ytmusicfs service install` again, because the program has moved.

## 🚀 Use

### Log in

YTMusicFS reads the cookies of your browser.
Log in to YouTube Music in that browser first.
The player uses the first browser that it finds, and you can choose another one in its settings.

### The player

Open **YTMusicFS** from your app menu. Press `L` to search, `Shift+L` for your playlists, liked songs and albums, or `M` for the mixes that YouTube Music makes for you.
You can also paste links to songs, playlists and albums with `Ctrl+V`.
The player gets the songs of a playlist or album again when it has them for more than a day. **Look for changes** in the library does it at once, and gets your likes again.

- **Main window.** Time, spectrum or wave, volume, balance, position, shuffle and repeat.
- **Equalizer.** Ten bands and a preamplifier, with 17 presets. You can save your own, also for a single song. After that song, the sliders go back to where they were.
- **Playlist.** Select, move, sort and remove songs, and open or save the list as an M3U file. It is still there the next time.
- **Mixes.** **Play a mix of it** in the menu of a song plays this song and similar ones. Your playlist stays: **Go back to your playlist** in the **This song** and **Playback** menus brings it back, and the song goes on. The player keeps one playlist this way. Songs that you add while a mix plays belong to the mix.
- **Similar songs.** When the last song of the playlist plays, the player adds up to 25 similar ones after it. They stay in the playlist. **Go on with similar songs** in the **Playback** menu turns that off.
- **Likes.** Like a song in its menu, or take the like back. The menu of the song that plays opens with the right button on its title. When you select several songs, **Likes of … songs** in their menu does it for all of them. The folder of YTMusicFS shows the change too.
- **Skins.** The **Skins** menu has the original skin of Winamp 2, and classic versions of the looks of Winamp 3, 5 and 5.5. The first time you choose one, it downloads it from the [Winamp Skin Museum](https://skins.webamp.org/), and then it is on your computer. You can also open any classic skin (`.wsz`) with `Alt+S`, or drop it on the player. It finds the skins of Audacious too.
- **MilkDrop.** `Ctrl+Shift+K` shows pictures that move with the music beside the other windows. See [MilkDrop](#milkdrop).
- **Video of the song.** `Alt+V` shows the music video there instead, in time with the song. See [The video of a song](#the-video-of-a-song).
- **Eight sizes.** The **Size** menu goes from 100%, which is the size of Winamp, to 400%. `Ctrl++` and `Ctrl+-` go one step, and `Ctrl+D` goes to 100% and back. While that does not fit on your screen, MilkDrop is narrower or everything is smaller. X11 counts all your screens as one. `Ctrl+W` or two clicks on a title show only the title.
- **Menus.** The right button opens the menu for what is below the pointer: the playback, the visualization, the equalizer, the songs or MilkDrop. `Left` or `Escape` goes back one menu. Leave the pointer on a button to see what it does, and its key.

The keys are those of Winamp:

| Key | What it does |
| --- | --- |
| `Z` `X` `C` `V` `B` | Previous, play, pause, stop, next |
| `Shift+V` | Get quieter and stop |
| `Ctrl+Shift+V` | Stop after this song |
| `Left` `Right` | 5 seconds back or forward |
| `Ctrl+J` | Jump to a time in the song |
| `Up` `Down` | Volume |
| `L` `Shift+L` `M` | Search, library, your mixes |
| `Ctrl+Shift+M` | Play a mix of the song that plays |
| `Ctrl+Shift+L` | Like the song that plays, or take the like back |
| `J` | Find a song in the playlist |
| `Ctrl+Z` | First song of the playlist |
| `1` `3` | 10 songs back or forward |
| `S` `R` | Shuffle, repeat |
| `Alt+G` `Alt+E` | Show or hide the equalizer and the playlist |
| `Ctrl+T` | Time that is left |
| `Ctrl+V` | Paste links |
| `Ctrl+Tab` | Go to the next window of the player |
| `Ctrl+Shift+1` `Ctrl+Shift+2` `Ctrl+Shift+3` | Sort by title, artist or length |
| `Ctrl+Shift+K` `Alt+V` | MilkDrop, video of the song |
| `Ctrl++` `Ctrl+-` `Ctrl+0` | Larger, smaller, the size of Winamp |
| `Alt+F` `Alt+S` `Ctrl+P` | Menu, skins, settings |
| The menu key or `Shift+F10` | The menu of the window that you use |

In the playlist, `Enter` plays, `Shift+Enter` puts the selected songs after the current one, `Delete` removes, and `Alt+Up` and `Alt+Down` move the selected songs. `Ctrl+Shift` with an arrow key makes the playlist or MilkDrop larger or smaller. In the equalizer, `1` to `0` raise a band and `Q` to `P` lower it.
`Tab` goes through all buttons, and screen readers know their names.

On a Mac, `Command` does the same as `Ctrl`, and `Option` is `Alt`. `Command+Q` closes the player, and `Command+H` hides it. The menu bar has the menus of the player too, except the one for selected songs. The player remembers whether it stays above other windows.

**What is different from Winamp**

- Its windows are always attached to each other, because Wayland does not let a program place its windows.
- The skin that comes with it is new. The skins of Winamp belong to their authors, so you download them from the **Skins** menu.
- It plays only YouTube Music. There are no plug-ins, and no songs from your disk.
- Skins do not change the pointer. The modern skins of Winamp 3 and later (`.wal`) do not work, only the classic ones.

### MilkDrop

MilkDrop has 150 presets, drawn by [projectM](https://github.com/projectM-visualizer/projectm). They come in another order each time.
It has the frame of your skin. Pull its corner to change its size. Its menu, with the right button or in **Visualization**, has the name of the preset and everything below.

| Key | What it does |
| --- | --- |
| `Space` | Blend into the next preset |
| `H` | Go to the next preset at once |
| `Backspace` | Previous preset |
| `Alt+Enter`, `F11` or two clicks | Full screen |
| `Escape` | Leave the full screen, or close its own window |

These keys work after a click on MilkDrop, or after `Ctrl+Tab` got there.

- **In its own window.** MilkDrop leaves the player, and you can put it on another screen. Move the pointer there to see the name of the preset and the buttons. **Show in the player** puts it back.
- **Each for 30 seconds.** Choose another time, or keep a preset until you change it.
- **Do not show again.** This preset does not come back. **Show all again** brings all of them back.
- The other keys of the player work here too, such as those for the volume and the next song.
- It draws smaller pictures while your computer is too slow for large ones.

### The video of a song

**Video of the song** in the menu, or `Alt+V`, shows it where MilkDrop usually is. It can have its own window or fill the screen in the same way.

- The first video takes about ten seconds, because YouTube has to be asked for it. MilkDrop plays until then. The video of the next song is ready before that song starts.
- When the network or your computer is too slow for a video, or something else is wrong with it, the player says why and MilkDrop goes on. The next time that the song starts, the player tries again.
- A song without a video says so, and MilkDrop plays. Most songs only have the picture of their album.
- You hear the song, not the sound of the video. A part that is only in the video is left out.
- It has up to 480 lines. It is not kept on your computer.

### The settings

Press `Ctrl+P` in the player.

- **Player** has the windows, the size, the skins, the visualization and MilkDrop, like the menus. Choose the browser with your account there too.
- **Folder** mounts and unmounts your music folder, and opens it in your file manager. Choose the folder there, and whether to mount at login.
- **Cache** shows how much music is on your computer, deletes it, and repairs liked songs that no longer play.
- **Logs** shows what YTMusicFS did.

The mount goes on when you close the player.
Everything works with the keyboard: `Tab` goes to the next control, and the arrow keys, `Page Up` and `Page Down` scroll.
`Ctrl` with `+`, `-` and `0` changes the text size, also in the window that finds music.

Everything below is for the terminal. The settings of the player do the same.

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

For example Audacious, here with a Winamp skin:

![Audacious plays from the folder](https://github.com/user-attachments/assets/f148ef9e-90b1-4eca-86fd-02973209ff88)

### Unmount

```bash
ytmusicfs unmount                               # the active mount
ytmusicfs unmount --mount-point ~/Music/ytmusic # a specific path
```

## Commands

Every command looks like `ytmusicfs <command> [options]`.

| Command | What it does |
| --- | --- |
| `setup` | Download `yt-dlp` and Deno, or update them |
| `mount` | Mount YouTube Music as a filesystem |
| `unmount` | Unmount the active YouTube Music filesystem |
| `status` | Show saved settings and active mount state, with `--json` for other programs |
| `doctor` | Check the local setup: the FUSE helper, `yt-dlp`, a JavaScript runtime, and cache directory permissions |
| `config` | Show or update saved mount settings |
| `cache` | Inspect or clear the persistent cache |
| `repair` | Replace unavailable liked-song IDs with playable matches |
| `logs` | Show recent log lines (default last 50) |
| `service` | Manage an optional user service, which mounts at login |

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

### Mount at login

Install and manage an optional user service, of systemd on Linux and of launchd on a Mac.
It uses the saved mount settings, so run one successful `ytmusicfs mount --mount-point ... --browser ...` first.
It also keeps the `PATH` of the shell you install it from, so install it again if you move your own `yt-dlp` or JavaScript runtime.
**Mount at login** in the settings of the player does the same.
On a Mac, run `ytmusicfs service stop` and `ytmusicfs service uninstall` before you uninstall YTMusicFS. If it does not start at login, look for it in **System Settings** > **General** > **Login Items & Extensions**.

```bash
ytmusicfs service install
ytmusicfs service start
ytmusicfs service stop
ytmusicfs service restart
ytmusicfs service status
ytmusicfs service uninstall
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
      --log                        Write the log file also when running in foreground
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
ytmusicfs setup
ytmusicfs status [--json]
ytmusicfs doctor
ytmusicfs config show
ytmusicfs config set {browser,mount-point} <VALUE>
ytmusicfs cache {stats,clear,refresh}
ytmusicfs repair
ytmusicfs logs [--tail <N>] [--path]
ytmusicfs service {install,uninstall,start,stop,restart,status}
```

</details>

## Features

- **Classic player.** Plays from YouTube Music with an equalizer, a playlist, a spectrum, MilkDrop, music videos and Winamp skins.
- **Mixes and likes.** Plays songs like the one you hear, and the mixes that YouTube Music makes for you.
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
- **Liked songs later.** The expensive liked-song refresh runs later in a delayed background worker that waits for the mounted filesystem to be idle, so file managers do not wait on YouTube Music. On the first mount, and after `ytmusicfs cache refresh` or `ytmusicfs cache clear`, it starts at once.
- **Songs inside a playlist or album.** The mounted folder shows what was saved for up to 30 days. To see changes sooner, run `ytmusicfs cache refresh`.
- **Same names.** When two songs, playlists or albums would have the same name, the later ones get their YouTube ID added, such as `Artist - Song [dQw4w9WgXcQ].m4a`.
- **Check progress.** The `/.ytmusicfs/status.json` file shows current refresh state.
- **No Premium, faster starts.** When an account does not receive the highest quality stream (format 141, which needs YouTube Music Premium), YTMusicFS retries extraction for a few tracks and then stops retrying, so songs start faster on accounts without Premium.

## Limitations

- **Songs on a Mac.** A program that opens a song for the first time waits some seconds for its real size, because macOS must know it. Finder also opens the songs that it shows, one after the other, but the folder does not wait for them.
- **Links expire.** Stream URLs from YouTube Music expire after some time.
- **Estimated sizes.** File sizes are estimated from track duration until a song is first streamed or cached; reads still end at the real end of the audio.
- **Seeking.** May not be perfectly smooth in all players.
- **Metadata.** Things like album art may be limited depending on your player.

## 🛠️ Troubleshooting

**Authentication issues.**

- Log in to https://music.youtube.com in the browser passed to `--browser`.
- Keep that browser installed and available to `yt-dlp`.

**Playback issues.**

- Update `yt-dlp` first with `ytmusicfs setup`. Most playback problems are changes on YouTube that a new version handles.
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
cargo test --locked                           # the command
cargo test --locked --package ytmusicfs-gui   # the player; needs Xvfb, xdotool and PulseAudio
cargo test --locked --package milkdrop
```

On a Mac, run `export TMPDIR=$(realpath "$TMPDIR")` before the tests, because they compare paths and the usual folder is behind a link.

Or run the checks in a container, which needs only `podman` and `/dev/fuse`:

```bash
scripts/check-container.sh test
scripts/check-container.sh test-window
scripts/check-container.sh coverage
scripts/check-container.sh check    # lint and coverage
```

- **`src/`** has one file per part, and each has its tests at its end. Many of them mount a real filesystem.
- **`gui/`** is the player and its settings. It runs the command for everything, and has no other way to the library.
- **`gui/src/player/`** has the windows, **`gui/src/skin/`** reads skins, and **`gui/src/sound/`** decodes and plays songs.
- **`gui/src/visual/`** draws MilkDrop and has its own window, and **`gui/assets/milkdrop/`** has its presets.
- **`gui/src/video/`** reads and decodes the videos of songs.
- **`milkdrop/`** draws the presets with projectM, which is in `third_party/projectm/`. This is the only package with unsafe code. `CMakeLists.txt` has our changes to projectM.
- **`gui/tests/window.rs`** uses the real windows on a virtual screen, and records what they play.
- **`gui/tests/pictures/`** has pictures of the windows. After a change on purpose, `UPDATE_PICTURES=1 cargo test --package ytmusicfs-gui --lib draw` writes them again.
- **`scripts/default-skin.py`** draws the skin that comes with the player.
- **`tests/fake-youtube/`** is a local YouTube and a pretend `yt-dlp`. No test uses the network or an account.
- **`tests/program.rs`** runs the installed program the way a user does.
- **`tests/fixtures/python-cache.sql`** is a cache written by the Python version. It must keep working.

Every line and both sides of every branch must be tested; `scripts/coverage.sh` fails otherwise. On a Mac, it looks only at the files with something for a Mac alone, such as those named `*_mac.rs`.

Mutation testing checks that the tests would notice a change to the code.
CI runs it on every pull request that touches the code, on the changed lines only, in up to 32 parts,
and keeps one comment listing the changes no test caught.
Every Saturday it also runs a quarter of all the code and lists what lived in the open
"Missed mutants" issue.
It never blocks a merge: a lived change is a lead, not a failure.
It uses [cargo-mutants](https://mutants.rs), set up in `.cargo/mutants.toml` and driven by
`scripts/mutants.sh`. Changes that no test can notice go into that file, each with the reason.

`scripts/package.sh build` makes the programs, on Linux in a container. Then `archive`, `appimage` and `flatpak` pack them, or `mac` on a Mac.
CI does that for every pull request, for both kinds of processor, and `scripts/tests/packages.sh` and `scripts/tests/mac-package.sh` try the results. Only a new version for Homebrew skips the Macs, because it does not change the app.
To release, set the version in `Cargo.toml`, `gui/Cargo.toml` and the metainfo file in `packaging/`, merge, and push a tag such as `v0.2.0`.

</details>

## Credits

- [projectM](https://github.com/projectM-visualizer/projectm) (LGPL 2.1 or later) draws MilkDrop, which [Ryan Geiss](https://www.geisswerks.com/milkdrop/) made for Winamp.
- The presets and their textures belong to their authors. The name of a preset usually says who they are. They come from the packs of projectM and state no license.
- [rav1d](https://github.com/memorysafety/rav1d) (BSD 2-Clause) decodes the videos of songs.
- [All licenses of MilkDrop and what it uses](milkdrop/LICENSES.txt).
