//! Runs the real program as separate processes: background mounts, signals and shutdown.
//!
//! A background mount starts the program it is in again. So this test has no test harness: when
//! a server's address is in the environment, it is `ytmusicfs` with that server.

use std::fs;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Output, Stdio};
use std::time::Duration;

use fake_youtube::{Answer, YouTube, audio, eventually, search};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use serde_json::json;
use tempfile::TempDir;
use ytmusicfs::config::Config;
use ytmusicfs::store::Store;
use ytmusicfs::system::{Platform, active_mounts};

const ORIGIN: &str = "YTMUSICFS_TEST_ORIGIN";

fn main() -> ExitCode {
    if let Ok(origin) = std::env::var(ORIGIN) {
        return ytmusicfs::cli::main(&origin, &origin);
    }
    let tests: [(&str, fn()); 14] = [
        ("the_installed_program_works", the_installed_program_works),
        ("a_background_mount", a_background_mount),
        ("a_mount_that_fails", a_mount_that_fails),
        (
            "a_mount_without_settings_file",
            a_mount_without_settings_file,
        ),
        ("a_mount_that_cannot_leave", a_mount_that_cannot_leave),
        (
            "a_mount_outlives_its_first_reader",
            a_mount_outlives_its_first_reader,
        ),
        ("a_signal_unmounts", a_signal_unmounts),
        ("a_mount_after_a_crash", a_mount_after_a_crash),
        ("two_mounts_at_once", two_mounts_at_once),
        ("a_mount_waits_for_its_turn", a_mount_waits_for_its_turn),
        ("an_ignored_signal", an_ignored_signal),
        ("a_signal_while_repair_asks", a_signal_while_repair_asks),
        ("a_signal_before_the_mount", a_signal_before_the_mount),
        (
            "a_signal_does_not_wait_for_a_paused_player",
            a_signal_does_not_wait_for_a_paused_player,
        ),
    ];
    let filters: Vec<_> = std::env::args()
        .skip(1)
        .filter(|argument| !argument.starts_with('-'))
        .collect();
    let mut results = Vec::new();
    for (name, test) in tests {
        let wanted = filters.is_empty() || filters.iter().any(|filter| name.contains(filter));
        if wanted {
            // One after another, because there can only be one mount at a time.
            let result = std::thread::Builder::new()
                .name(name.to_owned())
                .spawn(test)
                .unwrap()
                .join();
            println!(
                "test {name} ... {}",
                if result.is_ok() { "ok" } else { "FAILED" }
            );
            results.push(result.is_ok());
        }
    }
    if results.iter().all(|passed| *passed) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// A user with a browser that is logged in, an empty home folder and a small library.
struct User {
    youtube: YouTube,
    home: TempDir,
}

impl User {
    fn new() -> Self {
        let youtube = YouTube::new();
        youtube.set_library(&[("PL1", "Mix")], &[]);
        youtube.set_playlist("PL1", &[("a1", "One", "Artist", 61)]);
        youtube.set_playlist("LM", &[]);
        youtube.set_track("a1", "141", &audio(700_000, 1));
        Self {
            youtube,
            home: tempfile::tempdir().unwrap(),
        }
    }

    fn path(&self, path: &str) -> PathBuf {
        self.home.path().join(path)
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(std::env::current_exe().unwrap());
        let path = std::env::var("PATH").unwrap();
        command
            .args(arguments)
            .env_clear()
            .env(ORIGIN, &self.youtube.origin)
            .env("HOME", self.home.path())
            .env("TMPDIR", self.home.path())
            .env(
                "PATH",
                format!("{}:{path}", self.youtube.programs().display()),
            )
            .current_dir(self.home.path())
            .stdin(Stdio::null());
        // Lets the coverage of these processes count.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        command
    }

    fn run(&self, arguments: &[&str]) -> Output {
        self.command(arguments).output().unwrap()
    }

    /// Runs a command that must work, and returns what it prints.
    fn succeed(&self, arguments: &[&str]) -> String {
        let output = self.run(arguments);
        let text = String::from_utf8(output.stdout).unwrap();
        let errors = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{arguments:?}: {text}{errors}");
        text
    }

    fn mount(&self) -> String {
        self.succeed(&["mount", "-m", "music", "-b", "brave"])
    }

    fn log(&self) -> String {
        fs::read_to_string(self.path(".cache/ytmusicfs/logs/ytmusicfs.log")).unwrap_or_default()
    }

    /// Folders and files with cookies that a process left behind.
    fn cookie_folders(&self) -> usize {
        let entries = fs::read_dir(self.home.path()).unwrap();
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        let cookies = |name: &String| name.starts_with("ytmusicfs-") || name.starts_with("yt_dlp");
        names.filter(cookies).count()
    }

    fn is_mounted(&self) -> bool {
        self.path("music/playlists").exists()
    }
}

impl Drop for User {
    fn drop(&mut self) {
        if self.is_mounted() {
            // Only after a failed test.
            let _unmounted = self.run(&["unmount"]);
        }
    }
}

fn the_installed_program_works() {
    let home = tempfile::tempdir().unwrap();
    let run = |arguments: &[&str], home: &Path| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ytmusicfs"));
        let output = command.args(arguments).env("HOME", home).output().unwrap();
        (
            output.status.code(),
            String::from_utf8(output.stdout).unwrap(),
        )
    };
    let version = format!("YTMusicFS {}\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(run(&["--version"], home.path()), (Some(0), version));
    let (code, status) = run(&["status"], home.path());
    assert_eq!(code, Some(0));
    assert!(status.contains("Active mount: none"));
    assert_eq!(run(&["nonsense"], home.path()), (Some(2), String::new()));
    // A warning must not end up in what another program reads.
    let config = home.path().join(".config/ytmusicfs/config.json");
    fs::write(&config, "{").unwrap();
    let (_, text) = run(&["config", "show"], home.path());
    assert!(text.contains("WARNING - Ignoring invalid config file"));
    let (code, report) = run(&["status", "--json"], home.path());
    assert_eq!(code, Some(0));
    let report: serde_json::Value = serde_json::from_str(&report).unwrap();
    assert_eq!(report["version"], env!("CARGO_PKG_VERSION"));
    a_service_starts_what_stays(home.path());
    let mut command = Command::new(env!("CARGO_BIN_EXE_ytmusicfs"));
    let output = command.arg("status").env("HOME", "").output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stderr, b"HOME is not set\n");
}

/// Our copies of programs count too, and a service refers to an AppImage, not to its mount.
fn a_service_starts_what_stays(home: &Path) {
    let program = Path::new(env!("CARGO_BIN_EXE_ytmusicfs"));
    let is_mac = cfg!(target_os = "macos");
    let ours = home.join(".local/share/ytmusicfs/bin");
    fs::create_dir_all(&ours).unwrap();
    for name in ["deno", "systemctl"] {
        fake_youtube::write_program(&ours.join(name), "");
    }
    let run = |arguments: &[&str]| {
        let mut command = Command::new(program);
        command
            .args(arguments)
            .env("HOME", home)
            .env("PATH", "/no/such/folder")
            .env("APPDIR", program.parent().unwrap())
            .env("APPIMAGE", "/apps/YTMusicFS.AppImage");
        String::from_utf8(command.output().unwrap().stdout).unwrap()
    };
    let report: serde_json::Value = serde_json::from_str(&run(&["status", "--json"])).unwrap();
    assert_eq!(report["checks"]["js_runtime"], true);
    // A Mac may have the one of Homebrew, which is not in `PATH` for apps.
    let homebrew = ["/opt/homebrew/bin/yt-dlp", "/usr/local/bin/yt-dlp"];
    let is_there = is_mac && homebrew.iter().any(|program| Path::new(program).exists());
    assert_eq!(report["checks"]["yt_dlp"], is_there);
    let config = r#"{"last_mount_point": "/music", "last_browser": "brave"}"#;
    fs::write(home.join(".config/ytmusicfs/config.json"), config).unwrap();
    let (done, file, start) = if is_mac {
        (
            "Installed ",
            "Library/LaunchAgents/io.github.astrovm.YTMusicFS.mount.plist",
            "<string>/apps/YTMusicFS.AppImage</string>",
        )
    } else {
        (
            "systemctl enable: ok",
            ".config/systemd/user/ytmusicfs.service",
            "ExecStart=\"/apps/YTMusicFS.AppImage\" mount --foreground --log\n",
        )
    };
    assert!(run(&["service", "install"]).contains(done));
    let service = fs::read_to_string(home.join(file)).unwrap();
    assert!(service.contains(start), "{service}");
}

fn a_background_mount() {
    let user = User::new();
    let text = user.mount();
    assert!(text.contains("YTMusicFS version"));
    assert!(text.contains(&format!("Mounting at {}", user.path("music").display())));
    // An internal line that nobody should see.
    assert!(!text.contains("ready"));
    // The command ended, and the mount works.
    let track = user.path("music/playlists/Mix/Artist - One.m4a");
    assert!(fs::read(track).unwrap() == audio(700_000, 1));
    let status = user.succeed(&["status"]);
    let music = user.path("music");
    assert!(status.contains(&format!("Active mount: {}\n", music.display())));
    assert!(status.contains("Saved browser: brave\n"));

    let again = user.run(&["mount"]);
    assert_eq!(again.status.code(), Some(1));
    let again = String::from_utf8(again.stdout).unwrap();
    assert!(again.contains("YTMusicFS is already mounted at"));

    let cleared = user.succeed(&["cache", "clear"]);
    assert!(cleared.contains("Cache clear: trigger sent to mount at"));

    user.succeed(&["unmount"]);
    assert!(!user.is_mounted());
    eventually("the end of the mount", || user.log().contains("Unmounted"));
    eventually("the cookies to go", || user.cookie_folders() == 0);
    assert!(user.succeed(&["status"]).contains("Active mount: none\n"));
    let log = user.succeed(&["logs"]);
    assert!(log.contains("Mounting at") && log.contains("Shutting down"));
}

fn a_mount_that_fails() {
    let user = User::new();
    user.youtube
        .set_cookies(Some("# Netscape HTTP Cookie File\n"));
    let output = user.run(&["mount", "-m", "music", "-b", "brave"]);
    assert_eq!(output.status.code(), Some(1));
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("Mount failed: brave is not logged in to YouTube Music"));
    assert_eq!(user.cookie_folders(), 0);
    // Settings that never worked are not saved.
    assert!(
        user.succeed(&["status"])
            .contains("Saved browser: not set\n")
    );
}

fn a_mount_without_settings_file() {
    let user = User::new();
    // Nothing can be saved there.
    for file in ["config.json", "mount.lock"] {
        fs::create_dir_all(user.path(".config/ytmusicfs").join(file).join("folder")).unwrap();
    }
    let text = user.mount();
    assert!(text.contains("Failed to save the settings: "), "{text}");
    assert!(user.is_mounted());
    user.succeed(&["unmount"]);
}

/// Someone who starts the background part directly keeps a mount, even though it cannot leave
/// a terminal whose process group it leads.
fn a_mount_that_cannot_leave() {
    let user = User::new();
    let arguments = [
        "mount",
        "-m",
        "music",
        "-b",
        "brave",
        "--background-child",
        "-d",
    ];
    let mut command = user.command(&arguments);
    let mut child = command
        .process_group(0)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    // Nobody reads that it is ready either.
    drop(child.stdout.take());
    eventually("the mount", || user.is_mounted());
    eventually("the message", || {
        user.log()
            .contains("Failed to leave the terminal: Operation not permitted")
    });
    user.succeed(&["unmount"]);
    assert!(child.wait().unwrap().success());
    assert!(user.log().contains(" - DEBUG - "));
}

fn a_signal_unmounts() {
    for signal in [Signal::SIGTERM, Signal::SIGINT, Signal::SIGHUP] {
        let user = User::new();
        let mut command = user.command(&["mount", "-f", "-m", "music", "-b", "brave"]);
        // A mount in the foreground leaves its messages to whoever started it.
        let writes_log = signal == Signal::SIGTERM;
        command.args(writes_log.then_some("--log"));
        let mut child = command.stdout(Stdio::null()).spawn().unwrap();
        eventually("the mount", || user.is_mounted());
        kill(Pid::from_raw(child.id().cast_signed()), signal).unwrap();
        assert!(child.wait().unwrap().success());
        assert!(!user.is_mounted());
        assert_eq!(user.cookie_folders(), 0);
        assert_eq!(user.log().contains("Mounting at"), writes_log);
    }
}

/// launchd starts a mount that crashed again, while the old one is still in the mount table.
fn a_mount_after_a_crash() {
    let user = User::new();
    let is_mac = Platform::HERE == Platform::Mac;
    // Looking into the folder would wait for the program that is gone.
    let is_mounted =
        || !active_mounts(Platform::HERE, Path::new(Platform::HERE.mounts())).is_empty();
    let end = |pid: u32| kill(Pid::from_raw(pid.cast_signed()), Signal::SIGKILL).unwrap();
    let start = || {
        let mut command = user.command(&["mount", "-f", "-m", "music", "-b", "brave"]);
        command.stdout(Stdio::null()).spawn().unwrap()
    };
    let mut child = start();
    eventually("the mount", || user.is_mounted());
    end(child.id());
    child.wait().unwrap();
    if !is_mac {
        // Nothing unmounts it there.
        user.succeed(&["unmount"]);
    }
    let mut child = start();
    let track = user.path("music/playlists/Mix/Artist - One.m4a");
    eventually("the next mount", || {
        fs::read(&track).is_ok_and(|bytes| bytes == audio(700_000, 1))
    });
    if is_mac {
        // The part of the program that unmounts when the rest is gone.
        let pid = child.id().to_string();
        let parts = Command::new("/usr/bin/pgrep").args(["-P", &pid]).output();
        let parts = String::from_utf8(parts.unwrap().stdout).unwrap();
        assert_eq!(parts.lines().count(), 1, "{parts}");
        end(parts.trim().parse().unwrap());
    }
    end(child.id());
    child.wait().unwrap();
    assert!(is_mounted());
    user.succeed(&["unmount", "-m", "music"]);
    assert!(!is_mounted());
}

/// The service and a person can start one at the same time.
fn two_mounts_at_once() {
    let user = User::new();
    // Both would make the file of the cache.
    user.succeed(&["mount", "-m", "music", "-b", "brave"]);
    user.succeed(&["unmount"]);
    let mut children = [(); 2].map(|()| {
        let mut command = user.command(&["mount", "-f", "-m", "music", "-b", "brave"]);
        command.stdout(Stdio::piped()).spawn().unwrap()
    });
    eventually("the end of one", || {
        children
            .iter_mut()
            .any(|child| child.try_wait().unwrap().is_some())
    });
    let mounts = || active_mounts(Platform::HERE, Path::new(Platform::HERE.mounts()));
    eventually("the mount", || !mounts().is_empty());
    assert_eq!(mounts().len(), 1);
    user.succeed(&["unmount"]);
    assert_eq!(mounts().len(), 0);
    let mut results = children.map(|child| {
        let output = child.wait_with_output().unwrap();
        let words = String::from_utf8(output.stdout).unwrap();
        assert!(
            output.status.success() || words.contains("is already mounted"),
            "{words}"
        );
        output.status.code()
    });
    results.sort_unstable();
    assert_eq!(results, [Some(0), Some(1)]);
}

/// Another one looks whether it can mount, and has not mounted yet.
fn a_mount_waits_for_its_turn() {
    let user = User::new();
    let config = Config::new(user.home.path(), None).unwrap();
    let turn = config.take_turn("mount").unwrap();
    let start = || {
        let mut command = user.command(&["mount", "-f", "-m", "music", "-b", "brave"]);
        let mut child = command.stdout(Stdio::null()).spawn().unwrap();
        std::thread::sleep(Duration::from_secs(1));
        assert!(child.try_wait().unwrap().is_none());
        assert!(!user.is_mounted());
        child
    };
    let mut child = start();
    kill(Pid::from_raw(child.id().cast_signed()), Signal::SIGTERM).unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(128 + 15));
    let mut child = start();
    drop(turn);
    eventually("the mount", || user.is_mounted());
    user.succeed(&["unmount"]);
    assert!(child.wait().unwrap().success());
}

/// For example `ytmusicfs mount | head -1`.
fn a_mount_outlives_its_first_reader() {
    let user = User::new();
    let mut command = user.command(&["mount", "-m", "music", "-b", "brave"]);
    let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
    drop(child.stdout.take());
    assert!(child.wait().unwrap().success());
    assert!(user.is_mounted());
    let track = user.path("music/playlists/Mix/Artist - One.m4a");
    assert!(fs::read(track).unwrap() == audio(700_000, 1));
    user.succeed(&["unmount"]);
}

/// `nohup` starts a program that way.
fn an_ignored_signal() {
    let user = User::new();
    let script = r#"trap "" HUP; exec "$0" mount -f -m music -b brave"#;
    let mut command = Command::new("sh");
    command
        .args(["-c", script])
        .arg(std::env::current_exe().unwrap())
        .env_clear()
        .current_dir(user.home.path());
    for (name, value) in user.command(&[]).get_envs() {
        command.env(name, value.unwrap());
    }
    let mut child = command.stdout(Stdio::null()).spawn().unwrap();
    eventually("the mount", || user.is_mounted());
    let pid = Pid::from_raw(child.id().cast_signed());
    kill(pid, Signal::SIGHUP).unwrap();
    let track = user.path("music/playlists/Mix/Artist - One.m4a");
    assert!(fs::read(track).unwrap() == audio(700_000, 1));
    assert!(child.try_wait().unwrap().is_none());
    kill(pid, Signal::SIGTERM).unwrap();
    assert!(child.wait().unwrap().success());
}

fn a_signal_while_repair_asks() {
    let user = User::new();
    let song = ("new", "One", "Artist", 61);
    user.youtube
        .set_answers("search", vec![Answer::Json(search(&[song]))]);
    user.youtube.set_track("new", "141", b"");
    user.youtube
        .set_playlist("LM", &[("dead", "One", "Artist", 61)]);
    user.succeed(&["config", "set", "browser", "brave"]);
    let store = Store::open(&user.path(".cache/ytmusicfs/cache.db")).unwrap();
    let dead =
        json!({"videoId": "dead", "path": "/liked_songs/Artist - One.m4a", "reason": "gone"});
    store.set("unavailable:dead", &dead);
    let liked = json!([{"videoId": "dead", "filename": "Artist - One.m4a"}]);
    store.set("/liked_songs_processed", &liked);
    drop(store);
    let mut command = user.command(&["repair"]);
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    // Waiting for the program would close this, which is an answer too.
    let input = child.stdin.take();
    let mut text = Vec::new();
    let mut output = child.stdout.take().unwrap();
    while !text.ends_with(b"? [y/N] ") {
        let mut byte = [0];
        let count = output.read(&mut byte).unwrap();
        assert_eq!(count, 1, "{}", String::from_utf8_lossy(&text));
        text.push(byte[0]);
    }
    assert_eq!(user.cookie_folders(), 1);
    kill(Pid::from_raw(child.id().cast_signed()), Signal::SIGINT).unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(128 + 2));
    assert_eq!(user.cookie_folders(), 0);
    drop(input);
}

fn a_signal_before_the_mount() {
    // Several times, because its threads end in any order.
    for _ in 0..10 {
        let user = User::new();
        user.youtube.set_cookies(Some("HANG\n"));
        let mut command = user.command(&["mount", "-f", "-m", "music", "-b", "brave"]);
        let mut child = command.stdout(Stdio::null()).spawn().unwrap();
        eventually("the browser", || !user.youtube.calls().is_empty());
        kill(Pid::from_raw(child.id().cast_signed()), Signal::SIGTERM).unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(128 + 15));
        assert_eq!(user.cookie_folders(), 0);
    }
}

fn a_signal_does_not_wait_for_a_paused_player() {
    let user = User::new();
    let mut command = user.command(&["mount", "-f", "-m", "music", "-b", "brave"]);
    let mut child = command.stdout(Stdio::null()).spawn().unwrap();
    eventually("the mount", || user.is_mounted());
    let open = fs::File::open(user.path("music/.ytmusicfs/status.json")).unwrap();
    kill(Pid::from_raw(child.id().cast_signed()), Signal::SIGTERM).unwrap();
    assert!(child.wait().unwrap().success());
    if Platform::HERE == Platform::Mac {
        // It keeps a folder that someone uses until the program has gone, and unmounts it then.
        eventually("the end of the mount", || !user.is_mounted());
    }
    assert!(!user.is_mounted());
    assert_eq!(user.cookie_folders(), 0);
    drop(open);
}
