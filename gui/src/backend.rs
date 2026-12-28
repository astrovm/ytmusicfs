//! Runs the `ytmusicfs` command, which does all the work.

use std::ffi::{OsStr, OsString};
use std::io::{BufRead, BufReader, PipeReader, Read, Write, pipe};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use serde::Deserialize;

use crate::desktop;

/// What `ytmusicfs repair` ends its question with.
const QUESTION: &str = "[y/N] ";
/// Leaves the sandbox of a Flatpak. A mount from inside it would not be visible outside.
const LEAVE_SANDBOX: [&str; 2] = ["flatpak-spawn", "--host"];

/// The pages of macOS's settings that the command sends people to.
const PAGES: [(&str, &str); 3] = [
    (
        "System Settings > Privacy & Security > Files & Folders",
        "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_FilesAndFolders",
    ),
    (
        "System Settings > Privacy & Security > Full Disk Access",
        "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_AllFiles",
    ),
    (
        "System Settings > General > Login Items & Extensions",
        "x-apple.systempreferences:com.apple.LoginItems-Settings.extension",
    ),
];

/// The address of the page that a message of the command names.
pub fn settings_page(message: &str) -> Option<&'static str> {
    let page = PAGES.iter().find(|(name, _)| message.contains(name));
    page.map(|(_, address)| *address)
}

/// Everything `ytmusicfs status --json` says.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Report {
    pub version: String,
    pub mount_point: Option<PathBuf>,
    pub default_mount_point: PathBuf,
    pub browser: Option<String>,
    pub browsers: Vec<Browser>,
    /// What keeps the command from reading the browser.
    pub browser_problem: Option<String>,
    pub active_mount: Option<PathBuf>,
    pub checks: Checks,
    pub fuse_install_command: Option<String>,
    pub service: Service,
    pub cache: Cache,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Browser {
    pub label: String,
    pub value: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Checks {
    pub fusermount: bool,
    pub yt_dlp: bool,
    pub js_runtime: bool,
    pub cache_writable: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Service {
    pub available: bool,
    pub enabled: bool,
    pub broken: bool,
    /// Why the system does not start it.
    pub problem: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Cache {
    pub songs: usize,
    pub bytes: u64,
}

/// How to start `ytmusicfs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backend {
    program: PathBuf,
    /// Comes before every program that runs outside a sandbox.
    prefix: &'static [&'static str],
}

impl Backend {
    /// Finds the command that belongs to this window. `window` is the window's own program, and
    /// `flatpak_info` a file that only exists inside a Flatpak.
    #[must_use]
    pub fn find(window: &Path, flatpak_info: &Path) -> Self {
        let info = std::fs::read_to_string(flatpak_info).unwrap_or_default();
        // Where the files of this version are on the computer itself. An update moves them away,
        // also while the window is open, and changes the link `active` next to them.
        let paths = info.lines().find_map(|line| line.strip_prefix("app-path="));
        let version = paths.and_then(|path| path.strip_suffix("/files"));
        version.map_or_else(
            || Self {
                program: window.with_file_name("ytmusicfs"),
                prefix: &[],
            },
            |version| Self {
                program: Path::new(version).with_file_name("active/files/bin/ytmusicfs"),
                prefix: &LEAVE_SANDBOX,
            },
        )
    }

    fn command(&self, program: &OsStr, arguments: &[OsString]) -> Command {
        let mut words = self.prefix.iter().map(OsStr::new).chain([program]);
        let mut command = Command::new(words.next().unwrap_or(program));
        command.args(words).args(arguments).stdin(Stdio::null());
        command
    }

    fn ytmusicfs(&self, arguments: &[OsString]) -> Command {
        self.command(self.program.as_os_str(), arguments)
    }

    /// Runs a command to its end and returns what it prints.
    pub fn output(&self, arguments: &[&str]) -> Result<String, String> {
        let arguments: Vec<_> = arguments.iter().map(OsString::from).collect();
        let output = self
            .ytmusicfs(&arguments)
            .output()
            .map_err(|error| self.missing(&error))?;
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        if output.status.success() {
            return Ok(text);
        }
        Err(complaint(
            &format!("{text}\n{}", String::from_utf8_lossy(&output.stderr)),
            output.status,
        ))
    }

    /// Starts the command that plays songs. It ends when nobody can ask it anything anymore.
    pub fn player(&self) -> Result<(Child, ChildStdin, ChildStdout), String> {
        let mut command = self.ytmusicfs(&["player".into()]);
        command.stdin(Stdio::piped()).stdout(Stdio::piped());
        let child = command.stderr(Stdio::piped()).spawn();
        let mut child = child.map_err(|error| self.missing(&error))?;
        let pipes = child.stdin.take().zip(child.stdout.take());
        let (input, output) = pipes.ok_or("The player has no input")?;
        Ok((child, input, output))
    }

    pub fn report(&self) -> Result<Report, String> {
        let text = self.output(&["status", "--json"])?;
        serde_json::from_str(&text)
            .map_err(|error| format!("Could not read the status of YTMusicFS: {error}"))
    }

    /// Runs a command to its end, and tells what it prints meanwhile.
    pub fn run(&self, arguments: &[OsString], tell: &dyn Fn(String)) -> Result<(), String> {
        let (mut child, output) = self.start(arguments, Stdio::null())?;
        let mut text = String::new();
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            text.push_str(&line);
            text.push('\n');
            tell(message(&line).to_owned());
        }
        finish(&mut child, &text)
    }

    /// Looks for liked songs that no longer play. Nothing changes before the answer.
    pub fn repair(&self) -> Result<Repair, String> {
        let (mut child, mut output) = self.start(&["repair".into()], Stdio::piped())?;
        let (mut text, mut part) = (Vec::new(), [0; 4096]);
        loop {
            // A command that fails says why when it ends.
            let size = output.read(&mut part).unwrap_or(0);
            text.extend_from_slice(&part[..size]);
            if size == 0 {
                let text = String::from_utf8_lossy(&text);
                return finish(&mut child, &text).map(|()| Repair::Done(result(&text)));
            }
            if text.ends_with(QUESTION.as_bytes()) {
                break;
            }
        }
        let changes = changes(&String::from_utf8_lossy(&text));
        Ok(Repair::Asks(Question {
            input: child.stdin.take(),
            child,
            output,
            changes,
        }))
    }

    /// Shows a folder in the file manager. On some desktops the command only ends when someone
    /// closes that, so it has this long to fail.
    pub fn open(&self, folder: &Path, patience: Duration) -> Result<(), String> {
        let failed = || format!("Could not open {}", folder.display());
        let mut command = self.command(OsStr::new(desktop::OPEN), &[folder.into()]);
        command.stdout(Stdio::null()).stderr(Stdio::null());
        let mut child = command.spawn().map_err(|_| failed())?;
        let (ended, end) = mpsc::channel();
        // Nobody listens when it ends later.
        std::thread::spawn(move || drop(ended.send(child.wait())));
        match end.recv_timeout(patience) {
            Ok(Ok(status)) if !status.success() => Err(failed()),
            _ => Ok(()),
        }
    }

    /// Starts a command. What it prints and its complaints come out of the same pipe.
    fn start(&self, arguments: &[OsString], input: Stdio) -> Result<(Child, PipeReader), String> {
        let started = pipe().and_then(|(output, end)| {
            let mut command = self.ytmusicfs(arguments);
            command.stdin(input).stdout(end.try_clone()?).stderr(end);
            Ok((command.spawn()?, output))
        });
        started.map_err(|error| self.missing(&error))
    }

    fn missing(&self, error: &std::io::Error) -> String {
        format!("Could not start {}: {error}", self.program.display())
    }
}

/// What came out of looking for dead liked songs.
#[derive(Debug)]
pub enum Repair {
    Done(String),
    Asks(Question),
}

/// A liked song that no longer plays, and what would replace it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub song: String,
    pub replacement: Option<String>,
}

/// A repair that waits for an answer. Without one, nothing changes.
#[derive(Debug)]
pub struct Question {
    child: Child,
    input: Option<ChildStdin>,
    output: PipeReader,
    pub changes: Vec<Change>,
}

impl Question {
    pub fn answer(mut self, yes: bool) -> Result<String, String> {
        let answer = if yes { b"y\n" } else { b"n\n" };
        // A command that has ended says why below.
        let _sent = self.input.map(|mut input| input.write_all(answer));
        let mut text = Vec::new();
        let _size = self.output.read_to_end(&mut text);
        let text = String::from_utf8_lossy(&text);
        let counts = result(&text);
        match finish(&mut self.child, &text) {
            Ok(()) => Ok(counts),
            Err(error) if counts.is_empty() => Err(error),
            // It also ends like this when it could not check a song before the question.
            Err(_) if !yes => Ok(counts),
            Err(error) if error.ends_with(&counts) => Err(format!("Liked songs: {counts}")),
            // Some changes can have worked.
            Err(error) => Err(format!("{error} (liked songs: {counts})")),
        }
    }
}

/// Splits a line of the log into its level and message.
fn log_line(line: &str) -> Option<(&str, &str)> {
    line.split_once(" - YTMusicFS - ")?.1.split_once(" - ")
}

fn message(line: &str) -> &str {
    log_line(line).map_or(line, |(_, message)| message)
}

fn finish(child: &mut Child, text: &str) -> Result<(), String> {
    let status = child.wait().map_err(|error| error.to_string())?;
    if status.success() {
        Ok(())
    } else {
        Err(complaint(text, status))
    }
}

/// Waits for a command that should not end, and tells why it did.
pub fn end(child: &mut Child, text: &str) -> String {
    let reason = child.wait().map(|status| complaint(text, status));
    reason.unwrap_or_else(|error| error.to_string())
}

/// Finds the reason in what a command printed before it failed.
fn complaint(text: &str, status: ExitStatus) -> String {
    let mut lines = text.lines().filter(|line| !line.is_empty()).rev();
    let logged = lines
        .clone()
        .filter_map(log_line)
        .find(|(level, _)| *level == "ERROR");
    logged
        .map(|(_, message)| message)
        .or_else(|| lines.find(|line| log_line(line).is_none()))
        .map_or_else(|| format!("YTMusicFS failed: {status}"), str::to_owned)
}

/// The summary `ytmusicfs repair` ends with.
fn result(text: &str) -> String {
    let mut lines = text.lines().rev();
    let summary = lines.find_map(|line| line.split_once("Liked songs repair: "));
    summary.map(|(_, counts)| counts.into()).unwrap_or_default()
}

/// Reads the plan that `ytmusicfs repair` asks about.
fn changes(text: &str) -> Vec<Change> {
    let mut changes: Vec<Change> = Vec::new();
    let mut are_paths = false;
    for line in text.lines().filter(|line| log_line(line).is_none()) {
        if line.starts_with("Planned removals ") {
            are_paths = true;
        } else if let Some(song) = line.strip_prefix("- ") {
            // A title can have a slash too.
            let name = song.rsplit('/').next().filter(|_| are_paths);
            changes.push(Change {
                song: name.unwrap_or(song).to_owned(),
                replacement: None,
            });
        } else if let Some(song) = line.strip_prefix("  like:   ")
            && let Some(change) = changes.last_mut()
        {
            let title = song.split_once(" (").map_or(song, |(_, title)| title);
            change.replacement = Some(title.strip_suffix(')').unwrap_or(title).to_owned());
        }
    }
    changes
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::cell::RefCell;
    use std::collections::HashMap;
    use tempfile::TempDir;
    use ytmusicfs::system::{FILES_AND_FOLDERS, FULL_DISK_ACCESS, LOGIN_ITEMS};

    /// Stands in for `ytmusicfs`. It writes down what it is asked, and answers with the script
    /// that a test wrote for the first word.
    pub struct Fake {
        folder: TempDir,
        /// How many lines of these files a test has seen.
        seen: RefCell<HashMap<&'static str, usize>>,
    }

    impl Default for Fake {
        fn default() -> Self {
            let fake = Self {
                folder: tempfile::tempdir().unwrap(),
                seen: RefCell::default(),
            };
            fake.program(
                "ytmusicfs",
                "here=$(dirname \"$0\")\n\
                 [ \"$1\" = status ] || echo \"$*\" >>\"$here/calls\"\n\
                 [ ! -e \"$here/$1.sh\" ] || . \"$here/$1.sh\"\n",
            );
            fake.set_report(|_| {});
            fake
        }
    }

    impl Fake {
        pub fn path(&self, name: &str) -> PathBuf {
            self.folder.path().join(name)
        }

        pub fn program(&self, name: &str, script: &str) {
            fake_youtube::write_program(&self.path(name), script);
        }

        /// Sets what a command does.
        pub fn answer(&self, command: &str, script: &str) {
            std::fs::write(self.path(&format!("{command}.sh")), script).unwrap();
        }

        /// Changes the status of a computer that is ready for the first mount.
        pub fn set_report(&self, change: impl FnOnce(&mut Value)) {
            let mut report = json!({
                "version": "1.2.3",
                "mount_point": null,
                "default_mount_point": "/home/me/Music/ytmusic",
                "browser": null,
                "browsers": [
                    {"label": "Brave", "value": "brave"},
                    {"label": "Firefox", "value": "firefox"},
                ],
                "browser_problem": null,
                "active_mount": null,
                "checks": {
                    "fusermount": true,
                    "yt_dlp": true,
                    "js_runtime": true,
                    "cache_writable": true,
                },
                "fuse_install_command": "sudo apt install fuse3",
                "service": {
                    "available": true, "enabled": false, "broken": false, "problem": null,
                },
                "cache": {"songs": 0, "bytes": 0},
            });
            change(&mut report);
            std::fs::write(self.path("report"), report.to_string()).unwrap();
            self.answer("status", "cat \"$here/report\"");
        }

        /// Makes `ytmusicfs player` answer with what is in the file `song` and in the files
        /// `<request>.json` and `<request>.error`. It writes down what it was asked.
        pub fn set_player(&self) {
            std::fs::write(self.path("song"), include_bytes!("../tests/tone.m4a")).unwrap();
            self.answer("player", include_str!("../tests/player.sh"));
        }

        /// What the player was asked, without the numbers of the requests. It asks for the likes
        /// some time after the music began, which most tests are not about.
        pub fn requests(&self) -> Vec<Value> {
            let mut requests = self.all_requests();
            requests.retain(|request| request["do"] != "likes");
            requests
        }

        pub fn all_requests(&self) -> Vec<Value> {
            let requests = self.new_lines("requests").into_iter().map(|line| {
                let mut request: Value = serde_json::from_str(&line).unwrap();
                request.as_object_mut().unwrap().remove("id");
                request
            });
            requests.collect()
        }

        pub fn backend(&self) -> Backend {
            Backend::find(&self.path("ytmusicfs-gui"), Path::new("/missing"))
        }

        /// What the command was asked, except for the status.
        pub fn calls(&self) -> Vec<String> {
            self.new_lines("calls")
        }

        /// The whole lines in a file since the last time.
        fn new_lines(&self, name: &'static str) -> Vec<String> {
            let text = std::fs::read_to_string(self.path(name)).unwrap_or_default();
            let mut seen = self.seen.borrow_mut();
            let seen = seen.entry(name).or_default();
            let lines = text.split_inclusive('\n').skip(*seen);
            let lines = lines.filter_map(|line| line.strip_suffix('\n'));
            let lines: Vec<_> = lines.map(str::to_owned).collect();
            *seen += lines.len();
            lines
        }
    }

    impl Backend {
        /// Puts these words before each command.
        pub const fn with(mut self, prefix: &'static [&'static str]) -> Self {
            self.prefix = prefix;
            self
        }
    }

    fn said(fake: &Fake, arguments: &[&str]) -> (Result<(), String>, Vec<String>) {
        let lines = RefCell::new(Vec::new());
        let arguments: Vec<_> = arguments.iter().map(OsString::from).collect();
        let result = fake
            .backend()
            .run(&arguments, &|line| lines.borrow_mut().push(line));
        (result, lines.into_inner())
    }

    #[test]
    fn the_command_is_beside_the_window_or_outside_the_sandbox() {
        let folder = tempfile::tempdir().unwrap();
        let info = folder.path().join("info");
        let window = Path::new("/opt/app/ytmusicfs-gui");
        let backend = Backend::find(window, &info);
        let command = backend.ytmusicfs(&["status".into()]);
        assert_eq!(command.get_program(), "/opt/app/ytmusicfs");
        assert_eq!(command.get_args().collect::<Vec<_>>(), ["status"]);

        std::fs::write(
            &info,
            "[Instance]\narch=x86_64\napp-path=/flatpak/40a355fb/files\n",
        )
        .unwrap();
        let backend = Backend::find(window, &info);
        let command = backend.ytmusicfs(&["status".into()]);
        assert_eq!(command.get_program(), "flatpak-spawn");
        assert_eq!(
            command.get_args().collect::<Vec<_>>(),
            ["--host", "/flatpak/active/files/bin/ytmusicfs", "status"]
        );
        let command = backend.command(OsStr::new(desktop::OPEN), &["/music".into()]);
        assert_eq!(
            command.get_args().collect::<Vec<_>>(),
            ["--host", desktop::OPEN, "/music"]
        );
    }

    #[test]
    fn a_missing_command_is_named() {
        let folder = tempfile::tempdir().unwrap();
        let backend = Backend::find(&folder.path().join("gui"), Path::new("/missing"));
        let program = folder.path().join("ytmusicfs");
        let start = format!("Could not start {}: ", program.display());
        for error in [
            backend.output(&["logs"]).unwrap_err(),
            backend.report().unwrap_err(),
            backend.run(&["mount".into()], &drop).unwrap_err(),
            backend.repair().unwrap_err(),
        ] {
            assert!(error.starts_with(&start), "{error}");
        }
    }

    #[test]
    fn the_report_is_read() {
        let fake = Fake::default();
        fake.set_report(|report| report["cache"] = json!({"songs": 3, "bytes": 9}));
        let report = fake.backend().report().unwrap();
        assert_eq!(report.version, "1.2.3");
        assert_eq!(report.browsers[1].label, "Firefox");
        assert_eq!(report.cache, Cache { songs: 3, bytes: 9 });
        fake.answer("status", "echo nonsense");
        let error = fake.backend().report().unwrap_err();
        assert!(
            error.starts_with("Could not read the status of YTMusicFS: expected"),
            "{error}"
        );
    }

    #[test]
    fn progress_comes_without_the_date() {
        let fake = Fake::default();
        fake.answer(
            "setup",
            "echo '2026-12-25 10:00:00,000 - YTMusicFS - INFO - Reading cookies - all of them'\n\
             echo 'Downloading deno (43 MB)' >&2\nprintf 'no end'",
        );
        assert_eq!(
            said(&fake, &["setup", "now"]),
            (
                Ok(()),
                vec![
                    "Reading cookies - all of them".to_owned(),
                    "Downloading deno (43 MB)".to_owned(),
                    "no end".to_owned(),
                ]
            )
        );
        assert_eq!(fake.calls(), ["setup now"]);
    }

    #[test]
    fn the_reason_of_a_failure_is_found() {
        let log = "2026-12-25 10:00:00,000 - YTMusicFS -";
        for (printed, reason) in [
            // The last logged error counts, even when something follows.
            (
                format!("{log} ERROR - first\n{log} ERROR - Mount failed: no\n{log} INFO - bye\n"),
                "Mount failed: no",
            ),
            // Without one, the last line that is not from the log.
            (
                format!("systemctl daemon-reload: ok\nIt is broken.\n\n{log} INFO - bye\n"),
                "It is broken.",
            ),
            (
                format!("{log} INFO - bye\n"),
                "YTMusicFS failed: exit status: 3",
            ),
            (String::new(), "YTMusicFS failed: exit status: 3"),
        ] {
            let fake = Fake::default();
            std::fs::write(fake.path("text"), &printed).unwrap();
            fake.answer("mount", "cat \"$here/text\"; exit 3");
            assert_eq!(said(&fake, &["mount"]).0, Err(reason.to_owned()));
            assert_eq!(fake.backend().output(&["mount"]), Err(reason.to_owned()));
            fake.answer("mount", "cat \"$here/text\" >&2; exit 3");
            assert_eq!(fake.backend().output(&["mount"]), Err(reason.to_owned()));
        }
    }

    #[test]
    fn a_folder_opens_in_the_file_manager() {
        // Runs the given script in place of the file manager.
        struct Case(&'static [&'static str], u64, Result<(), String>);
        let failed = || Err("Could not open /music".to_owned());
        for Case(prefix, patience, result) in [
            Case(&["true"], 60, Ok(())),
            Case(&["false"], 60, failed()),
            Case(&["/missing"], 60, failed()),
            // The file manager itself, which stays open.
            Case(&["sh", "-c", "sleep 60; exit 1"], 0, Ok(())),
        ] {
            let backend = Backend {
                program: "ytmusicfs".into(),
                prefix,
            };
            let patience = Duration::from_secs(patience);
            assert_eq!(backend.open(Path::new("/music"), patience), result);
        }
    }

    /// A repair with one song to replace and one to remove.
    pub const PLAN: &str = "\
        echo '2026-12-25 10:00:00,000 - YTMusicFS - INFO - - not a song'\n\
        echo 'Planned liked-song account changes:'\n\
        echo '- 24/7 (Live)'\n\
        echo '  unlike: dead1'\n\
        echo '  like:   new1 (24 / 7 (Live))'\n\
        echo 'Planned removals (no replacement found):'\n\
        echo '- /liked_songs/Artist - Gone.m4a'\n\
        echo '  unlike: dead2'\n\
        printf 'Apply these account changes? [y/N] '\n\
        read -r answer\n\
        echo \"answer: $answer\" >>\"$here/calls\"\n\
        [ \"$answer\" = y ] || echo 'Repair cancelled. No account changes applied.'\n\
        echo 'Liked songs repair: checked 2, repaired 1'\n";

    #[test]
    fn a_repair_asks_before_it_changes_anything() {
        for (yes, answer) in [(true, "answer: y"), (false, "answer: n")] {
            let fake = Fake::default();
            fake.answer("repair", PLAN);
            let Repair::Asks(question) = fake.backend().repair().unwrap() else {
                panic!("no question");
            };
            assert_eq!(
                question.changes,
                [
                    Change {
                        song: "24/7 (Live)".into(),
                        replacement: Some("24 / 7 (Live)".into()),
                    },
                    Change {
                        song: "Artist - Gone.m4a".into(),
                        replacement: None,
                    },
                ]
            );
            assert_eq!(fake.calls(), ["repair"]);
            assert_eq!(question.answer(yes).unwrap(), "checked 2, repaired 1");
            assert_eq!(fake.calls(), [answer]);
        }
    }

    #[test]
    fn a_repair_can_end_without_a_question() {
        let fake = Fake::default();
        fake.answer("repair", "echo 'Liked songs repair: checked 0'");
        let result = fake.backend().repair().unwrap();
        assert!(matches!(result, Repair::Done(text) if text == "checked 0"));
        fake.answer("repair", "echo 'not logged in'; exit 1");
        assert_eq!(fake.backend().repair().unwrap_err(), "not logged in");
        // It can also fail after the answer.
        fake.answer(
            "repair",
            "printf 'Apply? [y/N] '; read -r answer; echo 'no connection'; exit 1",
        );
        let Repair::Asks(question) = fake.backend().repair().unwrap() else {
            panic!("no question");
        };
        assert_eq!(question.changes, []);
        assert_eq!(question.answer(true).unwrap_err(), "no connection");
        // One song failed, before or after the question.
        let counts = "checked 9, failed 1";
        let log = "echo '2026-12-25 10:00:00,000 - YTMusicFS - ERROR - Failed to repair A: busy'";
        let whole = format!("Failed to repair A: busy (liked songs: {counts})");
        let only_counts = format!("Liked songs: {counts}");
        for (log, yes, result) in [
            (log, true, Err(whole)),
            ("", true, Err(only_counts)),
            ("", false, Ok(counts.to_owned())),
        ] {
            let question = "printf 'Apply? [y/N] '; read -r answer";
            let end = format!("echo 'Liked songs repair: {counts}'; exit 1");
            fake.answer("repair", &format!("{question}\n{log}\n{end}"));
            let Repair::Asks(question) = fake.backend().repair().unwrap() else {
                panic!("no question");
            };
            assert_eq!(question.answer(yes), result);
        }
    }

    #[test]
    fn unknown_text_is_not_a_change() {
        assert_eq!(changes("  like:   x (y)\nhello"), []);
        assert_eq!(result("nothing"), "");
        let plan = changes("- A\n  like:   id\n");
        assert_eq!(plan[0].replacement.as_deref(), Some("id"));
    }

    #[test]
    fn the_command_and_the_window_name_the_same_pages() {
        let pages = [
            (FILES_AND_FOLDERS, "Privacy_FilesAndFolders"),
            (FULL_DISK_ACCESS, "Privacy_AllFiles"),
            (LOGIN_ITEMS, "com.apple.LoginItems-Settings.extension"),
        ];
        for (page, end) in pages {
            let address = settings_page(&format!("Turn it on in {page}.")).unwrap();
            assert!(address.starts_with("x-apple.systempreferences:"));
            assert!(address.ends_with(end), "{address}");
        }
        assert_eq!(settings_page("brave is not logged in"), None);
    }
}
