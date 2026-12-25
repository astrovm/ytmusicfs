//! Runs the real program as separate processes: background mounts, signals and shutdown.
//!
//! A background mount starts the program it is in again. So this test has no test harness: when
//! a server's address is in the environment, it is `ytmusicfs` with that server.

use std::fs;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Output, Stdio};

use fake_youtube::{YouTube, audio, eventually};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use tempfile::TempDir;

const ORIGIN: &str = "YTMUSICFS_TEST_ORIGIN";

fn main() -> ExitCode {
    if let Ok(origin) = std::env::var(ORIGIN) {
        return ytmusicfs::cli::main(&origin);
    }
    let tests: [(&str, fn()); 8] = [
        ("the_installed_program_works", the_installed_program_works),
        ("a_background_mount", a_background_mount),
        ("a_mount_that_fails", a_mount_that_fails),
        (
            "a_mount_without_settings_file",
            a_mount_without_settings_file,
        ),
        ("a_mount_that_cannot_leave", a_mount_that_cannot_leave),
        ("a_signal_unmounts", a_signal_unmounts),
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

    /// Cookie folders that a process left behind.
    fn cookie_folders(&self) -> usize {
        let entries = fs::read_dir(self.home.path()).unwrap();
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        names.filter(|name| name.starts_with("ytmusicfs-")).count()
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
    let mut command = Command::new(env!("CARGO_BIN_EXE_ytmusicfs"));
    let output = command.arg("status").env("HOME", "").output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stderr, b"HOME is not set\n");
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
    fs::create_dir_all(user.path(".config/ytmusicfs/config.json/folder")).unwrap();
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
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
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
        let mut child = command.stdout(Stdio::null()).spawn().unwrap();
        eventually("the mount", || user.is_mounted());
        kill(Pid::from_raw(child.id().cast_signed()), signal).unwrap();
        assert!(child.wait().unwrap().success());
        assert!(!user.is_mounted());
        assert_eq!(user.cookie_folders(), 0);
        // A mount in the foreground leaves its messages to whoever started it.
        assert_eq!(user.log(), "");
    }
}

fn a_signal_before_the_mount() {
    let user = User::new();
    user.youtube.set_cookies(Some("HANG\n"));
    let mut command = user.command(&["mount", "-f", "-m", "music", "-b", "brave"]);
    let mut child = command.stdout(Stdio::null()).spawn().unwrap();
    eventually("the browser", || !user.youtube.calls().is_empty());
    kill(Pid::from_raw(child.id().cast_signed()), Signal::SIGTERM).unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(128 + 15));
    assert_eq!(user.cookie_folders(), 0);
}

fn a_signal_does_not_wait_for_a_paused_player() {
    let user = User::new();
    let mut command = user.command(&["mount", "-f", "-m", "music", "-b", "brave"]);
    let mut child = command.stdout(Stdio::null()).spawn().unwrap();
    eventually("the mount", || user.is_mounted());
    let open = fs::File::open(user.path("music/.ytmusicfs/status.json")).unwrap();
    kill(Pid::from_raw(child.id().cast_signed()), Signal::SIGTERM).unwrap();
    assert!(child.wait().unwrap().success());
    assert!(!user.is_mounted());
    assert_eq!(user.cookie_folders(), 0);
    drop(open);
}
