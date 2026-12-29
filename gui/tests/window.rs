//! Uses the real windows on a virtual screen, the way a person does. They control the real
//! `ytmusicfs`, which plays and mounts a fake library, and the sound is recorded.
//!
//! The window starts the program beside it. So this test has no test harness: when a server's
//! address is in the environment, it is `ytmusicfs` with that server.
#![cfg(test)]

use std::fs;
use std::io::{BufRead, BufReader, PipeReader, pipe};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Output, Stdio};
use std::time::Duration;

use fake_youtube::sound::SoundServer;
use fake_youtube::{Answer, YouTube, audio, eventually, search};
use tempfile::TempDir;
use ytmusicfs::system::{self, Platform};

const ORIGIN: &str = "YTMUSICFS_TEST_ORIGIN";
const WINDOW: &str = env!("CARGO_BIN_EXE_ytmusicfs-gui");

fn main() -> ExitCode {
    if let Ok(origin) = std::env::var(ORIGIN) {
        return ytmusicfs::cli::main(&origin, &origin);
    }
    let mut tests: Vec<(&str, fn())> = vec![(
        "a_package_test_ends_by_itself",
        a_package_test_ends_by_itself,
    )];
    // These need a virtual screen.
    if cfg!(not(target_os = "macos")) {
        tests.extend([
            ("a_window_needs_a_display", a_window_needs_a_display as fn()),
            ("a_person_mounts_and_unmounts", a_person_mounts_and_unmounts),
            ("a_person_plays_music", a_person_plays_music),
        ]);
    } else {
        tests.extend([
            (
                "the_windows_stay_above_others",
                the_windows_stay_above_others as fn(),
            ),
            (
                "a_player_that_grows_stays_on_the_screen",
                a_player_that_grows_stays_on_the_screen,
            ),
        ]);
    }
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

/// An X server without a screen. On a Mac, it is the real screen.
struct Screen {
    server: Option<Child>,
    display: String,
}

impl Screen {
    fn new() -> Self {
        if cfg!(target_os = "macos") {
            return Self {
                server: None,
                display: String::new(),
            };
        }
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
            server: Some(server),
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

    /// Does something with the keyboard or the pointer.
    fn act(&self, words: &str) {
        let output = self.xdotool(words);
        assert!(output.status.success(), "{output:?}");
    }

    fn press(&self, keys: &str) {
        self.act(&format!("key --delay 50 {keys}"));
    }

    /// Waits for a window and gives it the keyboard. There is no desktop that does this.
    fn focus(&self, name: &str) {
        eventually(name, || {
            let found = self.xdotool(&format!("search --name ^{name}$ windowfocus --sync"));
            found.status.success()
        });
        settle();
    }

    /// Uses the pointer at a place in the player, which has 175% of its original size here.
    fn point(&self, x: u32, y: u32, words: &str) {
        let find = "search --name ^YTMusicFS$ mousemove --window %1";
        self.act(&format!("{find} {x} {y} {words}"));
    }
}

/// Windows still have to draw what they know.
fn settle() {
    std::thread::sleep(Duration::from_secs(1));
}

impl Drop for Screen {
    fn drop(&mut self) {
        if let Some(server) = &mut self.server {
            server.kill().unwrap();
            server.wait().unwrap();
        }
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

    /// Opens the player, and waits until it has the keyboard.
    fn open_and_wait(&self, screen: &Screen) -> Child {
        let (window, _output) = self.open(&screen.display, &[]);
        screen.focus("YTMusicFS");
        window
    }

    /// Opens the settings with some keys, and waits until they show the status.
    fn open_settings(&self, screen: &Screen, keys: &str) {
        let _missing = fs::remove_file(self.path("calls"));
        screen.press(keys);
        eventually("the status", || {
            fs::read_to_string(self.path("calls")).is_ok_and(|calls| calls.contains("status"))
        });
        screen.focus("YTMusicFS.settings");
    }

    fn is_mounted(&self) -> bool {
        let mounts = system::active_mounts(Platform::HERE, Platform::HERE.mounts().as_ref());
        mounts.contains(&self.path("Music/ytmusic"))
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

    // Without a command that works, it says what is wrong.
    fs::write(
        user.program("ytmusicfs"),
        "#!/bin/sh\necho 'It is broken.' >&2\nexit 1\n",
    )
    .unwrap();
    let (mut window, output) = user.open(&screen.display, &["--smoke-test"]);
    eventually("the end", || window.try_wait().unwrap().is_some());
    let output: Vec<_> = output.lines().map_while(Result::ok).collect();
    assert!(
        output.contains(&"ytmusicfs-gui: It is broken.".to_owned()),
        "{output:?}"
    );
}

/// A window that does not stay open when its test fails.
struct Closed(Child);

impl Drop for Closed {
    fn drop(&mut self) {
        // It can have ended already.
        let _ended = self.0.kill();
    }
}

/// A window that can be seen on a Mac. Only the desktop knows these, and only there anyone can ask it.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Seen {
    level: i32,
    width: i32,
    height: i32,
    top: i32,
}

impl Seen {
    /// Whether it fills the screen.
    const fn is_full(&self) -> bool {
        self.width > 1000
    }

    /// Whether it is the player in its smallest size.
    fn is_player(&self) -> bool {
        (270..280).contains(&self.width)
    }
}

/// The player on the real screen of a Mac.
struct MacPlayer {
    window: Closed,
    /// It writes there until its end.
    _output: BufReader<PipeReader>,
}

impl MacPlayer {
    const COMMA: &str = "43";
    const Q: &str = "12";
    const EQUALS: &str = "24";

    fn open(user: &User, settings: &str) -> Self {
        fs::create_dir_all(user.path(".config/ytmusicfs")).unwrap();
        fs::write(user.path(".config/ytmusicfs/player.json"), settings).unwrap();
        let (window, output) = user.open("", &[]);
        let player = Self {
            window: Closed(window),
            _output: output,
        };
        eventually("the player", || !player.look().is_empty());
        settle();
        player
    }

    fn ask(&self, script: &str, word: &str) -> String {
        let mut ask = Command::new("osascript");
        let program = self.window.0.id().to_string();
        ask.args(["-l", "JavaScript", "-e", script, &program, word]);
        let output = ask.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    }

    fn look(&self) -> Vec<Seen> {
        const LOOK: &str = "
            ObjC.import('CoreGraphics');
            function run([program]) {
                const all = $.CGWindowListCopyWindowInfo($.kCGWindowListOptionOnScreenOnly, 0);
                return ObjC.deepUnwrap(ObjC.castRefToObject(all))
                    .filter(window => window.kCGWindowOwnerPID == program)
                    .map(({kCGWindowLayer, kCGWindowBounds: {Width, Height, Y}}) =>
                        [kCGWindowLayer, Width, Height, Y])
                    .map(numbers => numbers.map(Math.round).join(' '))
                    .join('\\n');
            }";
        let seen = self.ask(LOOK, "");
        let numbers = seen
            .split_whitespace()
            .map(|number| number.parse().unwrap());
        let numbers: Vec<i32> = numbers.collect();
        let windows = numbers.as_chunks().0.iter();
        let windows = windows.map(|&[level, width, height, top]| Seen {
            level,
            width,
            height,
            top,
        });
        windows.collect()
    }

    /// Holds Command, and presses the key with this number.
    fn press(&self, key: &str) {
        const PRESS: &str = "
            ObjC.import('CoreGraphics');
            function run([program, key]) {
                const programs = Application('System Events').processes;
                programs.whose({unixId: Number(program)})[0].frontmost = true;
                for (const isDown of [true, false]) {
                    const event = $.CGEventCreateKeyboardEvent(null, Number(key), isDown);
                    $.CGEventSetFlags(event, $.kCGEventFlagMaskCommand);
                    $.CGEventPostToPid(program, event);
                }
            }";
        self.ask(PRESS, key);
    }

    fn quit(mut self) {
        self.press(Self::Q);
        assert_eq!(self.window.0.wait().unwrap().code(), Some(0));
    }
}

/// The settings must not open behind the player, and it must not cover them when they fill the
/// screen, or move.
fn the_windows_stay_above_others() {
    const FILL_SCREEN: &str = "
        function run([program, isFull]) {
            const programs = Application('System Events').processes;
            const {windows} = programs.whose({unixId: Number(program)})[0];
            const settings = windows.byName('YTMusicFS settings');
            settings.attributes.byName('AXFullScreen').value = isFull == 'yes';
        }";
    let user = User::new();
    for (is_above, level) in [(false, 0), (true, 3)] {
        let saved = format!(r#"{{"size": 100, "is_above": {is_above}}}"#);
        let player = MacPlayer::open(&user, &saved);
        let alone = player.look();
        player.press(MacPlayer::COMMA);
        eventually("the settings, if this test may press keys", || {
            player.look().len() == 2
        });
        settle();
        let both = player.look();
        player.ask(FILL_SCREEN, "yes");
        eventually("the large settings", || {
            player.look().iter().any(Seen::is_full)
        });
        settle();
        let full = player.look();
        player.ask(FILL_SCREEN, "no");
        eventually("the usual windows", || {
            let windows = player.look();
            windows.len() == 2 && !windows.iter().any(Seen::is_full)
        });
        settle();
        let after = player.look();
        player.quit();
        let levels =
            |windows: &[Seen]| -> Vec<i32> { windows.iter().map(|window| window.level).collect() };
        assert_eq!(
            (levels(&alone), levels(&both)),
            (vec![level], vec![level; 2])
        );
        assert!(alone.iter().all(Seen::is_player), "{alone:?}");
        assert!(!full.iter().any(Seen::is_player), "{full:?}");
        let top = |windows: &[Seen]| {
            let player = windows.iter().find(|window| window.is_player());
            player.map(|player| player.top)
        };
        assert_eq!(top(&after), top(&both));
    }
}

/// A window grows to the right and down, so the desktop alone would let it go over the edge.
fn a_player_that_grows_stays_on_the_screen() {
    const HEIGHT: &str = "
        ObjC.import('CoreGraphics');
        function run() {
            return $.CGDisplayBounds($.CGMainDisplayID()).size.height;
        }";
    let user = User::new();
    let player = MacPlayer::open(&user, r#"{"size": 100}"#);
    let screen: i32 = player.ask(HEIGHT, "").trim().parse().unwrap();
    let small = player.look()[0];
    // The largest one that this screen has place for.
    for _ in 0..7 {
        player.press(MacPlayer::EQUALS);
        settle();
    }
    let large = player.look()[0];
    player.quit();
    assert!(small.top + large.height > screen, "{small:?} {large:?}");
    assert!(large.top >= 0, "{large:?}");
    assert!(large.top + large.height <= screen, "{large:?} {screen}");
}

fn a_person_mounts_and_unmounts() {
    let (user, screen) = (User::new(), Screen::new());
    let mut window = user.open_and_wait(&screen);
    user.open_settings(&screen, "ctrl+p");
    // Player, Folder. Then Cache, Logs, Mount.
    screen.press("Tab Tab Return Tab Tab Tab Return");
    let song = user.path("Music/ytmusic/playlists/Mix/Artist - One.m4a");
    eventually("the mount", || song.exists());
    assert!(fs::read(&song).unwrap() == audio(700_000, 1));

    // The mount does not need the window.
    screen.press("ctrl+q");
    assert_eq!(window.wait().unwrap().code(), Some(0));
    assert!(user.is_mounted());
    let mut window = user.open_and_wait(&screen);
    user.open_settings(&screen, "ctrl+p");
    // Player, Folder. Then Cache, Logs, Open folder, Unmount.
    screen.press("Tab Tab Return Tab Tab Tab Tab Return");
    eventually("the end of the mount", || !user.is_mounted());
    // Only this window closes.
    screen.press("ctrl+w");
    screen.focus("YTMusicFS");
    screen.press("ctrl+q");
    assert_eq!(window.wait().unwrap().code(), Some(0));
}

fn a_person_plays_music() {
    let (user, screen, sound) = (User::new(), Screen::new(), SoundServer::new());
    fs::create_dir(user.path("pulse")).unwrap();
    symlink(sound.socket(), user.path("pulse/native")).unwrap();
    let song = include_bytes!("tone.m4a");
    user.youtube.set_track("a1", "141", song);
    let found = Answer::Json(search(&[("a1", "One", "Artist", 3)]));
    user.youtube.set_answers("search", vec![found]);

    let mut window = user.open_and_wait(&screen);
    screen.press("l");
    screen.focus("YTMusicFS.music");
    screen.act("type --delay 50 one");
    screen.press("Return");
    eventually("the search", || !user.youtube.requests("search").is_empty());
    settle();
    // Search, Play all.
    screen.press("Tab Tab Return");
    let length = || sound.parts().iter().map(|part| part.1).sum::<f64>();
    eventually("the whole song", || length() > 2.9);
    settle();
    let parts = sound.parts();
    // Without holes and only once.
    assert!(parts.len() == 1 && parts[0].1 < 3.2, "{parts:?}");

    // The button that plays it again. The other window was in front of it.
    screen.press("Escape");
    screen.focus("YTMusicFS");
    screen.point(88, 170, "click 1");
    eventually("the song again", || length() > 4.);
    // These ask the desktop for something, and here is none.
    screen.point(262, 12, "mousedown 1 mousemove_relative 5 5 mouseup 1");
    screen.point(24, 63, "click 1");
    screen.press("alt+m");
    // A menu leads to the settings.
    let to_settings = "alt+f Up Up Up Return";
    user.open_settings(&screen, to_settings);
    screen.press("ctrl+w");
    screen.focus("YTMusicFS");
    screen.press("ctrl+q");
    assert_eq!(window.wait().unwrap().code(), Some(0));
    let saved = fs::read_to_string(user.path(".config/ytmusicfs/player.json")).unwrap();
    assert!(saved.contains(r#""title": "One""#), "{saved}");
    // One click on a title only moves the window.
    let saved: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(saved["shades"], serde_json::json!([false, false, false]));

    // MilkDrop opens in the player, and two clicks let it fill the screen. It has the keys of the
    // player there.
    let mut window = user.open_and_wait(&screen);
    screen.press("ctrl+shift+k");
    settle();
    screen.point(600, 200, "click --repeat 2 1");
    screen.focus("MilkDrop");
    screen.press("space F11");
    screen.focus("YTMusicFS");
    settle();
    screen.press("ctrl+Tab ctrl+Tab ctrl+Tab space F11");
    screen.focus("MilkDrop");
    // The video of the song takes its place, and gives the window its name.
    let pair = fake_youtube::pair(["a1", "v1"], ["ATV", "OMV"], &[]);
    user.youtube.set_answers("next", vec![Answer::Json(pair)]);
    let video = include_bytes!("video/steps.mp4");
    user.youtube.set_track("v1", "397", video);
    screen.press("r x alt+v");
    screen.focus("Video");
    screen.press("alt+v");
    screen.focus("MilkDrop");
    // A preset that loads keeps the graphics busy.
    screen.press("h");
    screen.press("ctrl+q");
    assert_eq!(window.wait().unwrap().code(), Some(0));
    let left = fs::read_dir(user.home.path()).unwrap();
    let left = left.map(|entry| entry.unwrap().file_name().into_string().unwrap());
    let left: Vec<_> = left.filter(|name| name.starts_with(".tmp")).collect();
    assert_eq!(left, [""; 0]);

    // The other window can end the program too.
    let mut window = user.open_and_wait(&screen);
    screen.press("l");
    screen.focus("YTMusicFS.music");
    screen.press("ctrl+q");
    assert_eq!(window.wait().unwrap().code(), Some(0));
}
