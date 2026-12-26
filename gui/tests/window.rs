//! Uses the real window on a virtual screen with the keyboard, the way a person does. It controls
//! the real `ytmusicfs`, which mounts a fake library.
//!
//! The window starts the program beside it. So this test has no test harness: when a server's
//! address is in the environment, it is `ytmusicfs` with that server.
#![cfg(test)]

use std::fs;
use std::io::{BufRead, BufReader, PipeReader, pipe};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Output, Stdio};
use std::time::Duration;

use fake_youtube::{YouTube, audio, eventually};
use tempfile::TempDir;

const ORIGIN: &str = "YTMUSICFS_TEST_ORIGIN";
const WINDOW: &str = env!("CARGO_BIN_EXE_ytmusicfs-gui");

fn main() -> ExitCode {
    if let Ok(origin) = std::env::var(ORIGIN) {
        return ytmusicfs::cli::main(&origin);
    }
    let tests: [(&str, fn()); 3] = [
        ("a_window_needs_a_display", a_window_needs_a_display),
        (
            "a_package_test_ends_by_itself",
            a_package_test_ends_by_itself,
        ),
        ("a_person_mounts_and_unmounts", a_person_mounts_and_unmounts),
    ];
    let filters: Vec<_> = std::env::args()
        .skip(1)
        .filter(|argument| !argument.starts_with('-'))
        .collect();
    for (name, test) in tests {
        if filters.is_empty() || filters.iter().any(|filter| name.contains(filter)) {
            // A failure ends the program with its message.
            test();
            println!("test {name} ... ok");
        }
    }
    ExitCode::SUCCESS
}

/// An X server without a screen.
struct Screen {
    server: Child,
    display: String,
}

impl Screen {
    fn new() -> Self {
        let (output, end) = pipe().unwrap();
        let server = Command::new("Xvfb")
            .args(["-displayfd", "1", "-screen", "0", "800x800x24"])
            // Without the last one, it starts over whenever its last window closes.
            .args(["-nolisten", "tcp", "-noreset"])
            .stdout(end)
            .stderr(Stdio::null())
            .spawn()
            .expect("this test needs Xvfb");
        let mut number = String::new();
        BufReader::new(output).read_line(&mut number).unwrap();
        Self {
            server,
            display: format!(":{}", number.trim()),
        }
    }

    fn xdotool(&self, words: &str) -> Output {
        Command::new("xdotool")
            .args(words.split(' '))
            .env("DISPLAY", &self.display)
            .output()
            .expect("this test needs xdotool")
    }

    fn press(&self, keys: &str) {
        let output = self.xdotool(&format!("key --delay 50 {keys}"));
        assert!(output.status.success(), "{output:?}");
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        self.server.kill().unwrap();
        self.server.wait().unwrap();
    }
}

/// Someone with a browser that is logged in and a playlist with one song.
struct User {
    youtube: YouTube,
    home: TempDir,
    /// The window, and beside it the command.
    programs: TempDir,
}

impl User {
    fn new() -> Self {
        let youtube = YouTube::new();
        youtube.add_program("deno");
        youtube.set_library(&[("PL1", "Mix")], &[]);
        youtube.set_playlist("PL1", &[("a1", "One", "Artist", 61)]);
        youtube.set_playlist("LM", &[]);
        youtube.set_track("a1", "141", &audio(700_000, 1));
        // On the same disk as the window, which is too large to copy.
        let built = Path::new(WINDOW).parent().unwrap();
        let user = Self {
            youtube,
            // Where fusermount3 may unmount: AppArmor stops it in unusual folders.
            home: tempfile::tempdir().unwrap(),
            programs: tempfile::tempdir_in(built).unwrap(),
        };
        fs::hard_link(WINDOW, user.program("ytmusicfs-gui")).unwrap();
        let script = format!(
            "#!/bin/sh\n{ORIGIN}={} '{}' \"$@\"\ncode=$?\necho \"$1\" >>\"$HOME/calls\"\nexit $code\n",
            user.youtube.origin,
            std::env::current_exe().unwrap().display(),
        );
        let command = user.program("ytmusicfs");
        fs::write(&command, script).unwrap();
        fs::set_permissions(&command, PermissionsExt::from_mode(0o755)).unwrap();
        let browser = user.path(".config/BraveSoftware/Brave-Browser");
        fs::create_dir_all(&browser).unwrap();
        fs::write(browser.join("Local State"), "{}").unwrap();
        user
    }

    fn path(&self, path: &str) -> PathBuf {
        self.home.path().join(path)
    }

    fn program(&self, name: &str) -> PathBuf {
        self.programs.path().join(name)
    }

    /// Starts the window. What it prints can be read, up to its end.
    fn open(&self, display: &str, arguments: &[&str]) -> (Child, BufReader<PipeReader>) {
        let (output, end) = pipe().unwrap();
        let path = std::env::var("PATH").unwrap();
        let mut command = Command::new(self.program("ytmusicfs-gui"));
        command
            .args(arguments)
            .env_clear()
            .env("DISPLAY", display)
            .env("HOME", self.home.path())
            .env("TMPDIR", self.home.path())
            // Not the desktop of whoever runs this test.
            .env("XDG_RUNTIME_DIR", self.home.path())
            .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/nonexistent")
            .env(
                "PATH",
                format!("{}:{path}", self.youtube.programs().display()),
            )
            .stdin(Stdio::null())
            .stdout(end.try_clone().unwrap())
            .stderr(end);
        // Lets the coverage of these processes count.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        (command.spawn().unwrap(), BufReader::new(output))
    }

    /// Opens the window, and waits until it has the keyboard and shows the status.
    fn open_and_wait(&self, screen: &Screen) -> Child {
        let _missing = fs::remove_file(self.path("calls"));
        let (window, _output) = self.open(&screen.display, &[]);
        eventually("the window", || {
            let found = screen.xdotool("search --name ^YTMusicFS$ windowfocus --sync");
            found.status.success()
        });
        eventually("the status", || {
            fs::read_to_string(self.path("calls")).is_ok_and(|calls| calls.contains("status"))
        });
        // The window still has to draw what the command printed.
        std::thread::sleep(Duration::from_secs(1));
        window
    }

    fn is_mounted(&self) -> bool {
        let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap();
        mounts.contains(&format!(" {} ", self.path("Music/ytmusic").display()))
    }
}

impl Drop for User {
    fn drop(&mut self) {
        if self.is_mounted() {
            // The test failed, and its folder cannot be deleted before this.
            let _failed = Command::new(self.program("ytmusicfs"))
                .arg("unmount")
                .env("HOME", self.home.path())
                .output();
        }
    }
}

fn a_window_needs_a_display() {
    let user = User::new();
    for display in ["", ":987654"] {
        let (mut window, output) = user.open(display, &[]);
        let output: Vec<_> = output.lines().map_while(Result::ok).collect();
        assert_eq!(window.wait().unwrap().code(), Some(1), "{output:?}");
        let last = output.last().unwrap();
        assert!(
            last.starts_with("YTMusicFS cannot open its window: "),
            "{output:?}"
        );
    }
}

fn a_package_test_ends_by_itself() {
    let (user, screen) = (User::new(), Screen::new());
    let (mut window, output) = user.open(&screen.display, &["--smoke-test"]);
    eventually("the end", || window.try_wait().unwrap().is_some());
    let output: Vec<_> = output.lines().map_while(Result::ok).collect();
    assert_eq!(window.wait().unwrap().code(), Some(0), "{output:?}");
    assert!(output.contains(&"ytmusicfs-gui: ready".to_owned()));
}

fn a_person_mounts_and_unmounts() {
    let (user, screen) = (User::new(), Screen::new());
    let mut window = user.open_and_wait(&screen);
    // Home, Cache, Logs, Mount.
    screen.press("Tab Tab Tab Tab Return");
    let song = user.path("Music/ytmusic/playlists/Mix/Artist - One.m4a");
    eventually("the mount", || song.exists());
    assert!(fs::read(&song).unwrap() == audio(700_000, 1));

    // The mount does not need the window.
    screen.press("ctrl+q");
    assert_eq!(window.wait().unwrap().code(), Some(0));
    assert!(user.is_mounted());
    let mut window = user.open_and_wait(&screen);
    // Home, Cache, Logs, Open folder, Unmount.
    screen.press("Tab Tab Tab Tab Tab Return");
    eventually("the end of the mount", || !user.is_mounted());
    screen.press("ctrl+w");
    assert_eq!(window.wait().unwrap().code(), Some(0));
}
