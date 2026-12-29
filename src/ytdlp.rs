//! Everything we ask `yt-dlp`: browser cookies, playlist contents and stream URLs.

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use log::{debug, info, warn};
use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use serde_json::Value;

use crate::browsers::Guard;
use crate::util::{is_within, lock};

/// The best stream YouTube Music offers, for Premium accounts only.
pub const BEST_FORMAT: &str = "141";

const FORMATS: &str = "141/140/bestaudio[ext=m4a]";
/// Pictures in AV1 without sound, 480 lines high or less. Any computer can draw those in time.
const VIDEO_FORMATS: &str = "397/396/395/394";
const PLAYLIST_LIMIT: usize = 10_000;
const PLAYLIST_ATTEMPTS: usize = 4;
const STREAM_ATTEMPTS: usize = 3;
const COOKIE_MAX_AGE: Duration = Duration::from_secs(20 * 60);
/// How often to try to end the programs that still run, and how long to wait in between.
const KILLS: usize = 200;
const KILL_PAUSE: Duration = Duration::from_millis(10);
/// Without Premium the best format never comes, so asking twice only adds delay.
const MAX_WASTED_RETRIES: u32 = 3;

const UNAVAILABLE: [&str; 3] = [
    "Video unavailable",
    "This video is not available",
    "This video is unavailable",
];
/// What `yt-dlp` says when macOS does not give it the key to the cookies.
const NO_KEY: &str = "find-generic-password failed";
/// What `yt-dlp` says when a video has none of the wanted formats.
pub const NO_FORMAT: &str = "Requested format is not available";
/// YouTube also says "unavailable" to someone who asks too often.
const RATE_LIMITED: [&str; 2] = ["try again later", "rate-limited"];

/// What an API request needs from the browser's session.
#[derive(Clone, Debug, PartialEq)]
pub struct Session {
    pub cookies: String,
    pub sapisid: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub id: String,
    pub title: Option<String>,
    pub artist: Option<String>,
    pub duration: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Playlist {
    pub entries: Vec<Entry>,
    /// How many tracks YouTube says there are.
    pub total: Option<usize>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Stream {
    pub url: String,
    pub format: String,
    pub headers: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum StreamError {
    /// YouTube says the track is gone.
    Unavailable(String),
    Failed(String),
    /// Something on this computer has to change first. YouTube was not even asked.
    Here(String),
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(reason) | Self::Failed(reason) | Self::Here(reason) => {
                f.write_str(reason)
            }
        }
    }
}

/// macOS keeps the browser from this program. Someone can allow it at any moment.
#[derive(Debug)]
pub struct Refused(String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

struct Jar {
    session: Session,
    taken: Instant,
}

#[derive(Default)]
struct Children {
    closed: bool,
    groups: HashSet<i32>,
}

#[derive(Default)]
struct Quality {
    best_seen: bool,
    wasted_retries: u32,
}

pub struct YtDlp {
    program: PathBuf,
    /// Where it finds the programs it needs.
    path: OsString,
    browser: String,
    guard: Option<Guard>,
    /// Holds the cookie files. Only this user can open it, and dropping it deletes them.
    folder: tempfile::TempDir,
    files: AtomicU64,
    jar: Mutex<Option<Jar>>,
    children: Mutex<Children>,
    quality: Mutex<Quality>,
}

impl YtDlp {
    pub fn new(program: PathBuf, browser: &str) -> Result<Self> {
        Ok(Self {
            program,
            path: std::env::var_os("PATH").unwrap_or_default(),
            browser: browser.to_owned(),
            guard: None,
            folder: tempfile::Builder::new()
                .prefix("ytmusicfs-")
                .permissions(Permissions::from_mode(0o700))
                .tempdir()?,
            files: AtomicU64::new(0),
            jar: Mutex::default(),
            children: Mutex::default(),
            quality: Mutex::default(),
        })
    }

    /// Makes `yt-dlp` look for the programs it needs in other folders than we do.
    pub fn with_path(self, path: OsString) -> Self {
        Self { path, ..self }
    }

    /// Tells what macOS refuses, instead of what `yt-dlp` thinks about it.
    pub fn with_guard(self, guard: Option<Guard>) -> Self {
        Self { guard, ..self }
    }

    /// Ends running `yt-dlp` processes, refuses new ones, and deletes the cookies.
    pub fn close(&self) {
        // A Mac misses a program that another one is just starting.
        let _all = (0..KILLS).any(|_| {
            self.kill() == 0 || {
                std::thread::sleep(KILL_PAUSE);
                false
            }
        });
        let _jar = lock(&self.jar);
        if let Err(error) = std::fs::remove_dir_all(self.folder.path()) {
            debug!("Failed to delete the cookie files: {error}");
        }
    }

    /// Returns how many groups of programs were still there.
    fn kill(&self) -> usize {
        let mut children = lock(&self.children);
        children.closed = true;
        let groups = children.groups.iter();
        // Fails when it ended by itself.
        let kill = |group: &&i32| killpg(Pid::from_raw(**group), Signal::SIGKILL).is_ok();
        groups.filter(kill).count()
    }

    /// The browser's current YouTube session, read again every 20 minutes.
    pub fn session(&self) -> Result<Session> {
        let mut jar = lock(&self.jar);
        self.refresh(&mut jar)?;
        let jar = jar.as_ref().context("No browser cookies")?;
        Ok(jar.session.clone())
    }

    fn jar_file(&self) -> PathBuf {
        self.folder.path().join("ytmusicfs-browser.cookies")
    }

    fn refresh(&self, jar: &mut Option<Jar>) -> Result<()> {
        if jar
            .as_ref()
            .is_some_and(|jar| is_within(jar.taken.elapsed(), COOKIE_MAX_AGE))
        {
            return Ok(());
        }
        match (self.export_cookies(jar.is_none()), jar.as_mut()) {
            (Ok(session), _) => {
                *jar = Some(Jar {
                    session,
                    taken: Instant::now(),
                });
            }
            (Err(error), Some(old)) => {
                warn!("Keeping the previous cookies: {error:#}");
                old.taken = Instant::now();
            }
            (Err(error), None) => return Err(error),
        }
        Ok(())
    }

    fn export_cookies(&self, is_first: bool) -> Result<Session> {
        let guard = self.guard.as_ref();
        if let Some(problem) = guard.and_then(Guard::problem) {
            bail!(Refused(problem));
        }
        // The window shows this while macOS asks.
        let hint = guard.filter(|_| is_first).map_or("", Guard::hint);
        info!("Reading cookies from {}{hint}", self.browser);
        // yt-dlp refuses to start from an empty file, so this one must not exist yet.
        let fresh = self.new_file();
        let output = self.run(vec![
            "--cookies-from-browser".into(),
            self.browser.clone().into(),
            "--cookies".into(),
            fresh.clone().into(),
        ])?;
        // It saves the cookies and then complains that there is nothing to download.
        let Ok(text) = std::fs::read_to_string(&fresh) else {
            bail!(
                "Failed to read cookies from {}: {}",
                self.browser,
                complaint(&output)
            );
        };
        let session = parse_cookies(&text).with_context(|| {
            let errors = String::from_utf8_lossy(&output.stderr);
            // Then it only saves the cookies that need no key.
            let refused = guard.filter(|_| errors.contains(NO_KEY));
            refused.map_or_else(
                || {
                    format!(
                        "{} is not logged in to YouTube Music. Log in to \
                         https://music.youtube.com there",
                        self.browser
                    )
                },
                Guard::no_key,
            )
        })?;
        std::fs::rename(&fresh, self.jar_file())?;
        Ok(session)
    }

    fn new_file(&self) -> PathBuf {
        let number = self.files.fetch_add(1, Ordering::Relaxed);
        self.folder
            .path()
            .join(format!("ytmusicfs-{number}.cookies"))
    }

    /// Runs `yt-dlp` on a URL with its own copy of the cookies, which it rewrites on exit.
    fn fetch(&self, options: &[&str], url: &str) -> Result<Output> {
        let copy = self.new_file();
        {
            let mut jar = lock(&self.jar);
            self.refresh(&mut jar)?;
            std::fs::copy(self.jar_file(), &copy).context("Failed to copy the cookies")?;
        }
        let mut arguments: Vec<OsString> = vec!["--no-warnings".into(), "--cookies".into()];
        arguments.push(copy.clone().into());
        arguments.extend(options.iter().map(OsString::from));
        arguments.extend(["--dump-single-json".into(), "--".into(), url.into()]);
        let output = self.run(arguments);
        let _removed = std::fs::remove_file(copy);
        output
    }

    fn run(&self, arguments: Vec<OsString>) -> Result<Output> {
        let mut children = lock(&self.children);
        if children.closed {
            bail!("Shutting down");
        }
        let child = Command::new(&self.program)
            .args(["--ignore-config", "--quiet"])
            .args(arguments)
            .env("PATH", &self.path)
            // So that a copy of the browser's cookies never stays behind.
            .env("TMPDIR", self.folder.path())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Its own group, so that ending it also ends the JavaScript runtime it starts.
            .process_group(0)
            .spawn()
            .with_context(|| format!("Failed to run {}", self.program.display()))?;
        let group = child.id().cast_signed();
        children.groups.insert(group);
        drop(children);
        let output = child.wait_with_output();
        lock(&self.children).groups.remove(&group);
        Ok(output?)
    }

    /// Lists a playlist, keeping the largest answer when YouTube only sends a part.
    pub fn playlist(&self, id: &str) -> Result<Playlist> {
        let mut best = Playlist::default();
        for attempt in 1..=PLAYLIST_ATTEMPTS {
            let playlist = match self.fetch_playlist(id) {
                Ok(playlist) => playlist,
                Err(error) if best.entries.is_empty() => return Err(error),
                Err(error) => {
                    warn!("Failed to list playlist {id} again: {error:#}");
                    break;
                }
            };
            if !is_partial(playlist.entries.len(), playlist.total) {
                return Ok(playlist);
            }
            warn!(
                "Playlist {id} returned {} of {} tracks on attempt {attempt}",
                playlist.entries.len(),
                playlist.total.unwrap_or_default(),
            );
            if best.total.is_none() || playlist.entries.len() > best.entries.len() {
                best = playlist;
            }
        }
        Ok(best)
    }

    fn fetch_playlist(&self, id: &str) -> Result<Playlist> {
        let output = self.fetch(
            &[
                "--flat-playlist",
                "--ignore-errors",
                "--playlist-items",
                &format!("1-{PLAYLIST_LIMIT}"),
                "--extractor-args",
                "youtubetab:skip=authcheck",
            ],
            &format!("https://music.youtube.com/playlist?list={id}"),
        )?;
        parse_playlist(&output.stdout).ok_or_else(|| anyhow!(complaint(&output)))
    }

    /// Finds the best stream of a track.
    pub fn stream(&self, id: &str) -> Result<Stream, StreamError> {
        let stream = self.stream_with_retries(id)?;
        if self.worth_retrying(&stream) {
            match self.fetch_stream(id, FORMATS) {
                Ok(better) if better.format == BEST_FORMAT => {
                    lock(&self.quality).best_seen = true;
                    info!("Selected format {} for {id} after a retry", better.format);
                    return Ok(better);
                }
                _ => lock(&self.quality).wasted_retries += 1,
            }
        }
        info!("Selected format {} for {id}", stream.format);
        Ok(stream)
    }

    /// Finds the pictures of a video, without its sound. Each attempt takes several seconds, and
    /// the song goes on without them, so there is only one.
    pub fn video(&self, id: &str) -> Result<Stream, StreamError> {
        let stream = self.fetch_stream(id, VIDEO_FORMATS)?;
        info!("Selected format {} for the video {id}", stream.format);
        Ok(stream)
    }

    fn worth_retrying(&self, stream: &Stream) -> bool {
        let mut quality = lock(&self.quality);
        if stream.format == BEST_FORMAT {
            quality.best_seen = true;
            return false;
        }
        quality.best_seen || quality.wasted_retries < MAX_WASTED_RETRIES
    }

    fn stream_with_retries(&self, id: &str) -> Result<Stream, StreamError> {
        let mut attempt = 1;
        loop {
            match self.fetch_stream(id, FORMATS) {
                Err(StreamError::Failed(reason))
                    if attempt < STREAM_ATTEMPTS && reason.contains(NO_FORMAT) =>
                {
                    warn!("No stream for {id} on attempt {attempt}: {reason}");
                    attempt += 1;
                }
                result => return result,
            }
        }
    }

    fn fetch_stream(&self, id: &str, formats: &str) -> Result<Stream, StreamError> {
        let mut options = vec![
            "--format",
            formats,
            "--extractor-args",
            "youtube:formats=missing_pot",
        ];
        for runtime in ["deno", "node", "bun", "quickjs"] {
            options.extend(["--js-runtimes", runtime]);
        }
        let output = self
            .fetch(&options, &format!("https://music.youtube.com/watch?v={id}"))
            .map_err(|error| StreamError::Here(format!("{error:#}")))?;
        parse_stream(&output.stdout).ok_or_else(|| {
            let reason = complaint(&output);
            let says = |texts: &[&str]| texts.iter().any(|text| reason.contains(text));
            if says(&UNAVAILABLE) && !says(&RATE_LIMITED) {
                StreamError::Unavailable(reason)
            } else {
                StreamError::Failed(reason)
            }
        })
    }
}

/// Whether a list is missing more than 5% of the tracks it should have.
pub fn is_partial(count: usize, total: Option<usize>) -> bool {
    total.is_some_and(|total| count * 100 < total * 95)
}

/// The last error `yt-dlp` printed, such as `ERROR: Video unavailable` about a video or
/// `yt-dlp: error: no such option: --new` about its arguments.
fn complaint(output: &Output) -> String {
    let text = String::from_utf8_lossy(&output.stderr);
    text.lines()
        .rev()
        .find_map(|line| {
            let line = line.trim();
            let about_arguments = || Some(line.split_once(": error: ")?.1);
            line.strip_prefix("ERROR: ").or_else(about_arguments)
        })
        .map_or_else(
            || format!("yt-dlp gave no result ({})", output.status),
            str::to_owned,
        )
}

/// Reads YouTube's cookies from a Netscape cookie file. `None` means nobody is logged in.
fn parse_cookies(text: &str) -> Option<Session> {
    let mut cookies = BTreeMap::new();
    for line in text.lines() {
        let line = line.strip_prefix("#HttpOnly_").unwrap_or(line);
        let fields: Vec<_> = line.split('\t').collect();
        let &[domain, _, _, _, _, name, value] = fields.as_slice() else {
            continue;
        };
        let youtube = domain == "youtube.com" || domain.ends_with(".youtube.com");
        if youtube && !name.starts_with("ST-") {
            cookies.insert(name, value);
        }
    }
    let sapisid = cookies
        .get("SAPISID")
        .or_else(|| cookies.get("__Secure-3PAPISID"))?;
    let pairs: Vec<_> = cookies
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    Some(Session {
        sapisid: (*sapisid).to_owned(),
        cookies: pairs.join("; "),
    })
}

fn string(value: &Value) -> Option<String> {
    value.as_str().map(str::to_owned)
}

/// Reads a video ID. They become file names, so nothing else may pass as one.
pub fn video_id(value: &Value) -> Option<String> {
    let is_plain = |letter: char| letter.is_ascii_alphanumeric() || "-_".contains(letter);
    string(value).filter(|id| !id.is_empty() && id.chars().all(is_plain))
}

fn parse_playlist(json: &[u8]) -> Option<Playlist> {
    let value: Value = serde_json::from_slice(json).ok()?;
    let entries = value["entries"].as_array()?;
    Some(Playlist {
        entries: entries.iter().filter_map(parse_entry).collect(),
        total: value["playlist_count"]
            .as_u64()
            .and_then(|total| usize::try_from(total).ok())
            .map(|total| total.min(PLAYLIST_LIMIT)),
    })
}

fn parse_entry(value: &Value) -> Option<Entry> {
    Some(Entry {
        id: video_id(&value["id"])?,
        title: string(&value["title"]),
        artist: string(&value["uploader"]),
        duration: value["duration"].as_u64(),
    })
}

fn parse_stream(json: &[u8]) -> Option<Stream> {
    let value: Value = serde_json::from_slice(json).ok()?;
    let headers = value["http_headers"].as_object();
    Some(Stream {
        url: string(&value["url"])?,
        format: string(&value["format_id"])?,
        headers: headers
            .into_iter()
            .flatten()
            .filter_map(|(name, value)| Some((name.clone(), string(value)?)))
            .collect(),
    })
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::logging::tests::logged;
    use crate::system::{Platform, Privacy};
    use fake_youtube::{COOKIES, YouTube, eventually, playlist};
    use std::sync::Arc;

    fn start(youtube: &YouTube) -> YtDlp {
        YtDlp::new(youtube.ytdlp(), "brave").unwrap()
    }

    fn files(ytdlp: &YtDlp) -> Vec<String> {
        let entries = std::fs::read_dir(ytdlp.folder.path()).unwrap();
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        let mut names: Vec<_> = names.collect();
        names.sort();
        names
    }

    fn age(ytdlp: &YtDlp, by: Duration) {
        let mut jar = lock(&ytdlp.jar);
        let jar = jar.as_mut().unwrap();
        jar.taken = jar.taken.checked_sub(by).unwrap();
    }

    fn entry(id: &str, title: &str, artist: &str, duration: u64) -> Entry {
        Entry {
            id: id.into(),
            title: Some(title.into()),
            artist: Some(artist.into()),
            duration: Some(duration),
        }
    }

    #[test]
    fn yt_dlp_finds_its_programs_on_our_path() {
        let folder = tempfile::tempdir().unwrap();
        let program = folder.path().join("yt-dlp");
        fake_youtube::write_program(&program, "echo \"$PATH\"");
        let ytdlp = YtDlp::new(program, "brave").unwrap();
        let path = |ytdlp: &YtDlp| {
            let output = ytdlp.run(Vec::new()).unwrap();
            String::from_utf8(output.stdout).unwrap()
        };
        let inherited = std::env::var("PATH").unwrap();
        assert_eq!(path(&ytdlp), format!("{inherited}\n"));
        assert_eq!(path(&ytdlp.with_path("/ours:/bin".into())), "/ours:/bin\n");
    }

    #[test]
    fn session_takes_youtube_cookies_only() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        let session = ytdlp.session().unwrap();
        assert_eq!(session.sapisid, "secret/sapisid");
        assert_eq!(session.cookies, "SAPISID=secret/sapisid; SID=secret-sid");
        assert_eq!(
            files(&ytdlp),
            ["yt_dlp_cookies", "ytmusicfs-browser.cookies"]
        );
        let call = &youtube.calls()[0];
        assert!(
            call.starts_with("--ignore-config --quiet --cookies-from-browser brave --cookies /")
        );
    }

    #[test]
    fn cookies_belong_to_youtube_and_need_a_login() {
        let line = |domain: &str, name: &str| format!("{domain}\tTRUE\t/\tTRUE\t0\t{name}\tv\n");
        let read = |text: &str| parse_cookies(text).map(|session| session.sapisid);
        assert_eq!(read(&line("youtube.com", "SAPISID")).as_deref(), Some("v"));
        assert_eq!(
            read(&line("music.youtube.com", "__Secure-3PAPISID")).as_deref(),
            Some("v")
        );
        assert_eq!(read(&line("notyoutube.com", "SAPISID")), None);
        assert_eq!(read(&line(".youtube.com", "SID")), None);
        assert_eq!(read("SAPISID\tv\n"), None);
        assert_eq!(read(""), None);
    }

    #[test]
    fn cookies_are_read_again_after_a_while() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        ytdlp.session().unwrap();
        youtube.set_cookies(Some(&COOKIES.replace("secret-sid", "new-sid")));
        age(&ytdlp, Duration::from_secs(19 * 60));
        assert!(ytdlp.session().unwrap().cookies.contains("secret-sid"));
        age(&ytdlp, Duration::from_secs(60));
        assert!(ytdlp.session().unwrap().cookies.contains("new-sid"));
        assert_eq!(youtube.calls().len(), 2);
    }

    #[test]
    fn old_cookies_stay_when_new_ones_cannot_be_read() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        ytdlp.session().unwrap();
        youtube.set_cookies(None);
        age(&ytdlp, COOKIE_MAX_AGE);
        assert!(ytdlp.session().unwrap().cookies.contains("secret-sid"));
        ytdlp.session().unwrap();
        assert_eq!(youtube.calls().len(), 2);
    }

    #[test]
    fn session_explains_what_is_wrong_with_the_browser() {
        let youtube = YouTube::new();
        youtube.set_cookies(None);
        let error = start(&youtube).session().unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            "Failed to read cookies from brave: You must provide at least one URL."
        );
        youtube.set_cookies(Some("# Netscape HTTP Cookie File\n"));
        let error = start(&youtube).session().unwrap_err();
        assert!(format!("{error:#}").starts_with("brave is not logged in to YouTube Music"));

        let missing = YtDlp::new("/missing/yt-dlp".into(), "brave").unwrap();
        let error = missing.session().unwrap_err();
        assert!(format!("{error:#}").starts_with("Failed to run /missing/yt-dlp"));
    }

    fn guard(home: &std::path::Path, browser: &str) -> Option<Guard> {
        let privacy = Privacy {
            has_app: |_| true,
            refuses: |folder| folder.join("refused").exists(),
            in_terminal: false,
        };
        Guard::new(Platform::Mac, home, privacy, browser)
    }

    #[test]
    fn session_explains_what_macos_refuses() {
        let youtube = YouTube::new();
        let home = tempfile::tempdir().unwrap();
        let ytdlp = start(&youtube).with_guard(guard(home.path(), "brave"));
        let error = |ytdlp: &YtDlp| format!("{:#}", ytdlp.session().unwrap_err());
        youtube.lock_cookies();
        let words = "macOS did not give YTMusicFS the key to the cookies of Brave. Try again, and \
                     enter the password of your Mac when macOS asks for it.";
        assert_eq!(error(&ytdlp), words);
        // Without a guard, this is not a Mac.
        assert!(error(&start(&youtube)).starts_with("brave is not logged in"));
        assert_eq!(youtube.calls().len(), 2);

        let folder = home.path();
        let folder = folder.join("Library/Application Support/BraveSoftware/Brave-Browser");
        std::fs::create_dir_all(folder.join("refused")).unwrap();
        assert!(error(&ytdlp).starts_with("macOS does not let YTMusicFS read the data of Brave."));
        // `yt-dlp` would only say that it finds nothing.
        assert_eq!(youtube.calls().len(), 2);

        // Someone allows it, and it goes on.
        std::fs::remove_dir(folder.join("refused")).unwrap();
        youtube.set_cookies(Some(COOKIES));
        ytdlp.session().unwrap();
    }

    #[test]
    fn someone_who_waits_knows_why_macos_asks_for_a_password() {
        let youtube = YouTube::new();
        let home = tempfile::tempdir().unwrap();
        let said = |ytdlp: &YtDlp| logged(|| drop(ytdlp.session().unwrap()));
        let ytdlp = start(&youtube).with_guard(guard(home.path(), "brave"));
        assert_eq!(
            said(&ytdlp),
            [
                "Reading cookies from brave. macOS can ask for your password, because it \
                 has the key to them in your keychain."
            ]
        );
        // It is the same every 20 minutes.
        age(&ytdlp, COOKIE_MAX_AGE);
        assert_eq!(said(&ytdlp), ["Reading cookies from brave"]);
        assert_eq!(said(&start(&youtube)), ["Reading cookies from brave"]);
        // It has no key.
        let firefox = start(&youtube).with_guard(guard(home.path(), "firefox"));
        assert_eq!(said(&firefox), ["Reading cookies from brave"]);
    }

    #[test]
    fn nobody_else_can_read_the_cookies() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        ytdlp.session().unwrap();
        let folder = std::fs::metadata(ytdlp.folder.path()).unwrap();
        assert_eq!(folder.permissions().mode() & 0o7777, 0o700);
    }

    #[test]
    fn a_rate_limit_does_not_mean_that_a_track_is_gone() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        let limits = [
            "Video unavailable. This content isn't available, try again later",
            "Video unavailable. Your account has been rate-limited by YouTube for up to an hour",
        ];
        for reason in limits {
            youtube.set_ytdlp("a", &[format!("ERROR: [youtube] a: {reason}")]);
            let expected = StreamError::Failed(format!("[youtube] a: {reason}"));
            assert_eq!(ytdlp.stream("a"), Err(expected));
        }
    }

    #[test]
    fn a_complaint_can_be_about_a_video_or_the_arguments() {
        let say = |text: &str| {
            let mut command = Command::new("/bin/sh");
            complaint(
                &command
                    .args(["-c", "echo \"$0\" >&2", text])
                    .output()
                    .unwrap(),
            )
        };
        assert_eq!(say("WARNING: x\nERROR: Gone: error: y\n"), "Gone: error: y");
        assert_eq!(
            say("Usage: yt-dlp [OPTIONS]\n\nyt-dlp: error: no such option: --new\n"),
            "no such option: --new"
        );
        assert_eq!(say("Hello"), "yt-dlp gave no result (exit status: 0)");
    }

    #[test]
    fn playlist_gives_the_tracks_that_have_an_id() {
        let youtube = YouTube::new();
        let tracks = [
            ("aaaaaaaaaa1", "One", "Artist", 61),
            ("a/../b", "Bad", "Artist", 1),
        ];
        youtube.set_playlist("PL1", &tracks);
        let ytdlp = start(&youtube);
        // Half the tracks looks like a partial answer, so it is asked again.
        let playlist = ytdlp.playlist("PL1").unwrap();
        assert_eq!(
            playlist.entries,
            [entry("aaaaaaaaaa1", "One", "Artist", 61)]
        );
        assert_eq!(playlist.total, Some(2));
        assert_eq!(youtube.calls_about("PL1"), PLAYLIST_ATTEMPTS);
        // Every call had its own copy of the cookies, and none is left.
        assert_eq!(
            files(&ytdlp),
            ["yt_dlp_cookies", "ytmusicfs-browser.cookies"]
        );
        let jar = std::fs::read_to_string(ytdlp.jar_file()).unwrap();
        assert_eq!(jar, COOKIES);
    }

    #[test]
    fn playlist_keeps_the_largest_partial_answer() {
        let one = ("aaaaaaaaaa1", "One", "Artist", 1);
        let two = ("aaaaaaaaaa2", "Two", "Artist", 2);
        let sizes = |answers: &[String]| {
            let youtube = YouTube::new();
            youtube.set_ytdlp("PL1", answers);
            let result = start(&youtube).playlist("PL1");
            (
                result.map(|playlist| playlist.entries.len()).ok(),
                youtube.calls_about("PL1"),
            )
        };
        let (none, small, large) = (
            playlist(&[], 9),
            playlist(&[one], 9),
            playlist(&[one, two], 9),
        );
        let whole = playlist(&[one, two], 2);
        let failure = "ERROR: no".to_owned();
        let largest = [none.clone(), large.clone(), small.clone()];
        assert_eq!(sizes(&largest), (Some(2), 4));
        assert_eq!(
            sizes(&[small.clone(), whole, failure.clone()]),
            (Some(2), 2)
        );
        assert_eq!(sizes(&[large, failure.clone()]), (Some(2), 2));
        assert_eq!(sizes(&[none.clone(), failure.clone()]), (None, 2));
        assert_eq!(sizes(&[failure]), (None, 1));
        assert_eq!(sizes(&[none]), (Some(0), 4));
        assert_eq!(sizes(&[playlist(&[], 0)]), (Some(0), 1));
    }

    #[test]
    fn the_first_of_equal_partial_answers_is_used() {
        let youtube = YouTube::new();
        let answers = ["aaaaaaaaaa1", "aaaaaaaaaa2"].map(|id| playlist(&[(id, "", "", 1)], 9));
        youtube.set_ytdlp("PL1", &answers);
        let found = start(&youtube).playlist("PL1").unwrap();
        assert_eq!(found.entries[0].id, "aaaaaaaaaa1");
    }

    #[test]
    fn a_partial_answer_without_tracks_still_tells_the_total() {
        let youtube = YouTube::new();
        youtube.set_ytdlp("PL1", &[playlist(&[], 9)]);
        assert_eq!(start(&youtube).playlist("PL1").unwrap().total, Some(9));
    }

    #[test]
    fn partial_means_more_than_five_percent_is_missing() {
        assert!(!is_partial(95, Some(100)));
        assert!(is_partial(94, Some(100)));
        assert!(!is_partial(0, None));
        assert!(!is_partial(0, Some(0)));
    }

    #[test]
    fn the_total_never_exceeds_what_we_ask_for() {
        let parsed = parse_playlist(br#"{"entries": [], "playlist_count": 20000}"#);
        assert_eq!(parsed.unwrap().total, Some(PLAYLIST_LIMIT));
        let parsed = parse_playlist(br#"{"entries": [{"id": "a"}]}"#).unwrap();
        assert_eq!(parsed.total, None);
        assert_eq!(parsed.entries[0].title, None);
        assert_eq!(parse_playlist(b"null"), None);
        assert_eq!(parse_playlist(b""), None);
    }

    #[test]
    fn video_ids_cannot_leave_their_folder() {
        for good in ["aaaaaaaaaa1", "a-b_C9"] {
            assert_eq!(video_id(&good.into()).as_deref(), Some(good));
        }
        for bad in ["", "..", "a/b", "a b", "é"] {
            assert_eq!(video_id(&bad.into()), None);
        }
        assert_eq!(video_id(&Value::Null), None);
    }

    #[test]
    fn stream_gives_the_url_format_and_text_headers() {
        let youtube = YouTube::new();
        youtube.set_track("aaaaaaaaaa1", BEST_FORMAT, b"");
        let stream = start(&youtube).stream("aaaaaaaaaa1").unwrap();
        assert_eq!(stream.url, format!("{}/audio/aaaaaaaaaa1", youtube.origin));
        assert_eq!(stream.format, "141");
        let headers = [("Range", "bytes=7-"), ("User-Agent", "Player")];
        let mut found = stream.headers;
        found.sort();
        assert_eq!(
            found,
            headers.map(|(name, value)| (name.to_owned(), value.to_owned()))
        );
        assert_eq!(youtube.calls_about("aaaaaaaaaa1"), 1);
        let calls = youtube.calls();
        let call = calls.last().unwrap();
        assert!(call.contains("--format 141/140/bestaudio[ext=m4a]"));
        assert!(call.contains("--js-runtimes deno --js-runtimes node"));
        assert!(
            call.ends_with("--dump-single-json -- https://music.youtube.com/watch?v=aaaaaaaaaa1")
        );
    }

    /// The song goes on without it.
    #[test]
    fn a_video_is_looked_for_once() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        youtube.set_ytdlp("aaaaaaaaaa1", &[youtube.stream("aaaaaaaaaa1", "397")]);
        assert_eq!(ytdlp.video("aaaaaaaaaa1").unwrap().format, "397");
        let calls = youtube.calls();
        assert!(
            calls
                .last()
                .unwrap()
                .contains("--format 397/396/395/394 --extractor-args")
        );
        // The account can still have the best sound.
        assert_eq!(lock(&ytdlp.quality).wasted_retries, 0);
        let missing = "ERROR: [youtube] b: Requested format is not available";
        youtube.set_ytdlp("b", &[missing.into(), youtube.stream("b", "397")]);
        assert!(matches!(ytdlp.video("b"), Err(StreamError::Failed(_))));
        assert_eq!(youtube.calls_about("b"), 1);
    }

    #[test]
    fn a_worse_format_is_asked_again_while_it_can_help() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        let ask = |id: &str, formats: &[&str]| {
            let answers: Vec<_> = formats
                .iter()
                .map(|format| youtube.stream(id, format))
                .collect();
            youtube.set_ytdlp(id, &answers);
            let before = youtube.calls_about(id);
            let format = ytdlp.stream(id).unwrap().format;
            (format, youtube.calls_about(id) - before)
        };
        for _ in 0..MAX_WASTED_RETRIES {
            assert_eq!(ask("a", &["140", "140"]), ("140".into(), 2));
        }
        // Three times in vain means that this account has no Premium.
        assert_eq!(ask("a", &["140", "141"]), ("140".into(), 1));
        assert_eq!(ask("b", &["141"]), ("141".into(), 1));
        // Now it is clear that it has.
        assert_eq!(ask("a", &["140", "141"]), ("141".into(), 2));
    }

    #[test]
    fn a_retry_that_finds_the_best_format_shows_that_the_account_has_it() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        youtube.set_ytdlp(
            "a",
            &[youtube.stream("a", "140"), youtube.stream("a", "141")],
        );
        assert_eq!(ytdlp.stream("a").unwrap().format, "141");
        assert!(lock(&ytdlp.quality).best_seen);
        assert_eq!(lock(&ytdlp.quality).wasted_retries, 0);
    }

    #[test]
    fn stream_tells_dead_tracks_from_other_failures() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        for text in UNAVAILABLE {
            let message = format!("[youtube] a: {text}");
            youtube.set_ytdlp("a", &[format!("ERROR: {message}")]);
            assert_eq!(ytdlp.stream("a"), Err(StreamError::Unavailable(message)));
            assert_eq!(youtube.calls_about("a"), 1);
            std::fs::write(youtube.programs().join("calls"), "").unwrap();
        }
        youtube.set_ytdlp("a", &["ERROR: Sign in to confirm".into()]);
        let failed = StreamError::Failed("Sign in to confirm".into());
        assert_eq!(ytdlp.stream("a"), Err(failed.clone()));
        assert_eq!(failed.to_string(), "Sign in to confirm");
        assert_eq!(StreamError::Unavailable("gone".into()).to_string(), "gone");
        youtube.set_ytdlp("a", &["{}".into()]);
        let failed = "yt-dlp gave no result (exit status: 0)".to_owned();
        assert_eq!(ytdlp.stream("a"), Err(StreamError::Failed(failed)));
    }

    #[test]
    fn a_missing_format_is_asked_three_times() {
        let youtube = YouTube::new();
        let ytdlp = start(&youtube);
        let missing = "ERROR: [youtube] a: Requested format is not available".to_owned();
        youtube.set_ytdlp(
            "a",
            &[missing.clone(), missing.clone(), youtube.stream("a", "141")],
        );
        assert_eq!(ytdlp.stream("a").unwrap().format, "141");
        youtube.set_ytdlp("b", &[missing]);
        assert!(matches!(ytdlp.stream("b"), Err(StreamError::Failed(_))));
        assert_eq!(youtube.calls_about("b"), STREAM_ATTEMPTS);
    }

    #[test]
    fn complaint_is_the_last_error() {
        let output = |stderr: &str| Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: stderr.into(),
        };
        assert_eq!(
            complaint(&output("ERROR: one\n  ERROR: two\nmore\n")),
            "two"
        );
        assert_eq!(
            complaint(&output("")),
            "yt-dlp gave no result (exit status: 0)"
        );
    }

    #[test]
    fn close_does_not_wait_for_nothing() {
        let ytdlp = start(&YouTube::new());
        let start = Instant::now();
        ytdlp.close();
        assert!(start.elapsed() < KILL_PAUSE * 100);
    }

    #[test]
    fn close_ends_running_programs_and_deletes_the_cookies() {
        let youtube = YouTube::new();
        youtube.set_ytdlp("a", &["HANG".into()]);
        let ytdlp = Arc::new(start(&youtube));
        let running = Arc::clone(&ytdlp);
        let thread = std::thread::spawn(move || running.stream("a"));
        eventually("the call", || {
            youtube.programs().join("answers/a/1.used").exists()
        });
        let start = Instant::now();
        ytdlp.close();
        assert!(matches!(
            thread.join().unwrap(),
            Err(StreamError::Failed(_))
        ));
        assert!(start.elapsed() < Duration::from_secs(20));
        assert!(!ytdlp.folder.path().exists());
        assert!(lock(&ytdlp.children).groups.is_empty());
        let error = ytdlp.playlist("PL1").unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            "Failed to copy the cookies: No such file or directory (os error 2)"
        );
        *lock(&ytdlp.jar) = None;
        let error = ytdlp.playlist("PL1").unwrap_err();
        assert_eq!(error.to_string(), "Shutting down");
        let error = ytdlp.stream("a").unwrap_err();
        assert!(matches!(error, StreamError::Here(text) if text == "Shutting down"));
    }
}
