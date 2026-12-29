//! A pretend YouTube Music for tests: an HTTP server and a `yt-dlp` script.
//!
//! The answers have the shape of real ones, without the parts that the program ignores.

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;

pub mod sound;

/// Cookies of a browser that is logged in.
pub const COOKIES: &str = "# Netscape HTTP Cookie File\n\n\
    .youtube.com\tTRUE\t/\tTRUE\t0\tSAPISID\tsecret/sapisid\n\
    #HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t0\tSID\tsecret-sid\n\
    .youtube.com\tTRUE\t/\tFALSE\t0\tST-abc\ttemporary\n\
    .example.com\tTRUE\t/\tFALSE\t0\tOTHER\tother-site\n";

/// A track of a playlist or album: ID, title, artist and seconds.
pub type Track<'a> = (&'a str, &'a str, &'a str, u64);

#[derive(Clone, Debug)]
pub struct Request {
    pub target: String,
    /// Names are in lower case.
    pub headers: HashMap<String, String>,
    pub body: Value,
}

#[derive(Clone, Debug)]
pub enum Answer {
    Json(Value),
    /// A status code and a body.
    Error(u16, String),
    /// Bytes, served in ranges like a stream.
    Audio(Vec<u8>),
    /// The same bytes from a server that ignores ranges.
    WholeAudio(Vec<u8>),
    /// The same, without saying how many bytes there are.
    UnsizedAudio(Vec<u8>),
    /// Promises everything and closes the connection after some bytes.
    CutAudio(Vec<u8>, usize),
    /// A range that stops after some bytes, though the track is longer.
    ShortAudio(Vec<u8>, usize),
    /// Closes the connection.
    Nothing,
}

#[derive(Default)]
struct State {
    /// Each answer is used once, and the last one again and again.
    answers: HashMap<String, Vec<Answer>>,
    requests: Vec<Request>,
    /// Requests for audio from here on wait.
    held_from: Option<usize>,
}

pub struct YouTube {
    folder: TempDir,
    pub origin: String,
    state: Arc<Mutex<State>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How long a test waits for something before it fails.
const PATIENCE: Duration = Duration::from_secs(20);

/// Writes a program that is this shell script.
///
/// Another process does it. A program that another test starts gets a copy of every file that is
/// open for writing here, and as long as it has one the kernel does not run that file: "Text
/// file busy".
pub fn write_program(path: &Path, script: &str) {
    let mut shell = Command::new("sh")
        .args([
            "-c",
            "rm -f \"$1\" && cat >\"$1\" && chmod 755 \"$1\"",
            "sh",
        ])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = shell.stdin.take().unwrap();
    write!(input, "#!/bin/sh\n{script}\n").unwrap();
    drop(input);
    assert!(shell.wait().unwrap().success());
}

/// Links a script, which is never open for writing. See [`write_program`].
fn link(folder: &Path, name: &str, script: &str) {
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join(script);
    // A copy of the project, such as the ones of cargo-mutants, can lose this.
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    symlink(script, folder.join(name)).unwrap();
}

impl Default for YouTube {
    fn default() -> Self {
        Self::new()
    }
}

impl YouTube {
    /// Starts with a browser that is logged in and an empty library.
    pub fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        link(folder.path(), "yt-dlp", "yt-dlp.sh");
        fs::write(folder.path().join("calls"), "").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(State::default()));
        let shared = Arc::clone(&state);
        std::thread::spawn(move || {
            for connection in listener.incoming().flatten() {
                let state = Arc::clone(&shared);
                std::thread::spawn(move || {
                    // Fails when the client went away.
                    let _served = serve(connection, &state);
                });
            }
        });
        let youtube = Self {
            folder,
            origin,
            state,
        };
        youtube.set_cookies(Some(COOKIES));
        youtube.set_library(&[], &[]);
        youtube
    }

    /// Adds a program that only notes how it was called.
    pub fn add_program(&self, name: &str) {
        link(self.folder.path(), name, "program.sh");
    }

    /// Makes an added program fail with this text.
    pub fn fail_program(&self, name: &str, text: &str) {
        fs::write(self.folder.path().join(format!("{name}.fails")), text).unwrap();
    }

    /// The folder of the `yt-dlp` script and other programs, for `PATH`.
    pub fn programs(&self) -> &Path {
        self.folder.path()
    }

    pub fn ytdlp(&self) -> PathBuf {
        self.folder.path().join("yt-dlp")
    }

    /// What `yt-dlp` was asked, one line per call. Added programs start theirs with a name.
    pub fn calls(&self) -> Vec<String> {
        let calls = fs::read_to_string(self.folder.path().join("calls")).unwrap();
        calls.lines().map(str::to_owned).collect()
    }

    /// How often `yt-dlp` was asked about a playlist or track.
    pub fn calls_about(&self, id: &str) -> usize {
        let ending = format!("={id}");
        let calls = self.calls().into_iter();
        calls.filter(|call| call.ends_with(&ending)).count()
    }

    /// The cookies `yt-dlp` finds in the browser. `None` stands for a browser it cannot read,
    /// and `HANG` for one that never answers.
    pub fn set_cookies(&self, cookies: Option<&str>) {
        let file = self.folder.path().join("cookies.txt");
        match cookies {
            Some(text) => fs::write(file, text).unwrap(),
            None => fs::remove_file(file).unwrap(),
        }
    }

    /// Makes macOS refuse the key to the cookies from now on. Only those that need none are left.
    pub fn lock_cookies(&self) {
        fs::write(self.folder.path().join("locked"), "").unwrap();
        self.set_cookies(Some("# Netscape HTTP Cookie File\n"));
    }

    /// Sets what `yt-dlp` says about a playlist or track, for one call after another.
    /// `HANG` never answers, and a text that starts with `ERROR:` is a failure. An answer after a
    /// line with `WAIT` comes after [`Self::go_on`].
    pub fn set_ytdlp(&self, id: &str, answers: &[String]) {
        let folder = self.folder.path().join("answers").join(id);
        let _missing = fs::remove_dir_all(&folder);
        fs::create_dir_all(&folder).unwrap();
        for (number, answer) in (1..).zip(answers) {
            fs::write(folder.join(format!("{number}")), format!("{answer}\n")).unwrap();
        }
    }

    pub fn go_on(&self) {
        fs::write(self.folder.path().join("go"), "").unwrap();
    }

    pub fn set_playlist(&self, id: &str, tracks: &[Track]) {
        self.set_ytdlp(id, &[playlist(tracks, tracks.len())]);
    }

    /// Makes a track playable, in the given format.
    pub fn set_track(&self, id: &str, format: &str, audio: &[u8]) {
        self.set_ytdlp(id, &[self.stream(id, format)]);
        self.set_answers(&format!("/audio/{id}"), vec![Answer::Audio(audio.to_vec())]);
    }

    /// What `yt-dlp` says about a playable track.
    pub fn stream(&self, id: &str, format: &str) -> String {
        json!({
            "id": id,
            "url": format!("{}/audio/{id}", self.origin),
            "format_id": format,
            "duration": 200,
            "http_headers": {"User-Agent": "Player", "Range": "bytes=7-", "X-Number": 1},
        })
        .to_string()
    }

    /// Sets the playlists and albums in the library, as ID and title.
    pub fn set_library(&self, playlists: &[(&str, &str)], albums: &[(&str, &str)]) {
        let playlists: Vec<_> = playlists
            .iter()
            .map(|(id, title)| (format!("VL{id}"), *title))
            .collect();
        let playlists: Vec<_> = playlists
            .iter()
            .map(|(id, title)| (id.as_str(), *title))
            .collect();
        let new = json!({"musicTwoRowItemRenderer": {"title": {"runs": [{"text": "New"}]}}});
        let playlists = library(&playlists, Some(new), None);
        self.set_answers("FEmusic_liked_playlists", vec![Answer::Json(playlists)]);
        let albums = library(albums, None, None);
        self.set_answers("FEmusic_liked_albums", vec![Answer::Json(albums)]);
    }

    /// Sets what the server answers. The key is a browse ID, `ctoken=TOKEN`, another endpoint
    /// such as `search`, or `/audio/ID`.
    pub fn set_answers(&self, key: &str, answers: Vec<Answer>) {
        lock(&self.state).answers.insert(key.to_owned(), answers);
    }

    /// Requests whose key is `key`.
    pub fn requests(&self, key: &str) -> Vec<Request> {
        let state = lock(&self.state);
        let requests = state.requests.iter();
        requests
            .filter(|request| request.key() == key)
            .cloned()
            .collect()
    }

    /// Makes requests for audio at `from` and later wait until this changes.
    pub fn hold_audio(&self, from: Option<usize>) {
        lock(&self.state).held_from = from;
    }
}

impl Request {
    fn key(&self) -> String {
        let target = self.target.strip_prefix("/youtubei/v1/");
        let target = target.unwrap_or(&self.target);
        if let Some(query) = target.strip_prefix("browse?") {
            return query.split('&').next().unwrap_or_default().to_owned();
        }
        match self.body["browseId"].as_str() {
            Some(id) if target == "browse" => id.to_owned(),
            _ => target.to_owned(),
        }
    }
}

fn serve(connection: TcpStream, state: &Mutex<State>) -> std::io::Result<()> {
    let mut reader = BufReader::new(connection.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let target = line.split(' ').nth(1).unwrap_or_default().to_owned();
    let mut headers = HashMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        let Some((name, value)) = line.trim_end().split_once(": ") else {
            break;
        };
        headers.insert(name.to_lowercase(), value.to_owned());
    }
    let length = headers.get("content-length");
    let length: usize = length.map_or(0, |length| length.parse().unwrap());
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    let request = Request {
        target,
        headers,
        body: serde_json::from_slice(&body).unwrap_or_default(),
    };
    let range = request.headers.get("range").map(|range| {
        let range = range.strip_prefix("bytes=").unwrap();
        let (start, end) = range.split_once('-').unwrap();
        (start.parse().unwrap(), end.parse::<usize>().unwrap() + 1)
    });
    let answer = {
        let mut state = lock(state);
        let answer = match state.answers.get_mut(&request.key()) {
            Some(answers) if answers.len() > 1 => answers.remove(0),
            Some(answers) => answers.first().cloned().unwrap_or(Answer::Nothing),
            None => Answer::Error(404, String::new()),
        };
        state.requests.push(request);
        answer
    };
    // A failed test does not release them.
    let start = Instant::now();
    let is_held = || match (range, lock(state).held_from) {
        (Some((first, _)), Some(from)) => first >= from,
        _ => false,
    };
    while is_held() && start.elapsed() < PATIENCE {
        std::thread::sleep(Duration::from_millis(5));
    }
    send(connection, answer, range)
}

fn send(
    mut connection: TcpStream,
    answer: Answer,
    range: Option<(usize, usize)>,
) -> std::io::Result<()> {
    let mut whole = |status: &str, extra: &str, length: usize, body: &[u8]| {
        write!(
            connection,
            "HTTP/1.1 {status}\r\nContent-Length: {length}\r\n{extra}Connection: close\r\n\r\n"
        )?;
        connection.write_all(body)
    };
    let mut part = |audio: &[u8], limit: usize, cut: usize| {
        let (start, end) = range.unwrap_or((0, audio.len()));
        let total = audio.len();
        if start >= total {
            let extra = format!("Content-Range: bytes */{total}\r\n");
            return whole("416 Range Not Satisfiable", &extra, 0, b"");
        }
        let end = end.min(total).min(start + limit);
        let last = end.saturating_sub(1);
        let extra = format!("Content-Range: bytes {start}-{last}/{total}\r\n");
        let body = &audio[start..end.min(start + cut)];
        whole("206 Partial Content", &extra, end - start, body)
    };
    match answer {
        Answer::Json(value) => {
            let body = value.to_string();
            whole("200 OK", "", body.len(), body.as_bytes())
        }
        Answer::Error(status, body) => {
            whole(&format!("{status} Error"), "", body.len(), body.as_bytes())
        }
        Answer::Audio(audio) => part(&audio, usize::MAX / 2, usize::MAX / 2),
        Answer::CutAudio(audio, cut) => part(&audio, usize::MAX / 2, cut),
        Answer::ShortAudio(audio, limit) => part(&audio, limit, usize::MAX / 2),
        Answer::WholeAudio(audio) => whole("200 OK", "", audio.len(), &audio),
        Answer::UnsizedAudio(audio) => {
            write!(connection, "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")?;
            connection.write_all(&audio)
        }
        Answer::Nothing => Ok(()),
    }
}

/// An M4A file with two boxes. Its bytes differ at every position and for every seed.
pub fn audio(size: usize, seed: u32) -> Vec<u8> {
    let mut data = b"\0\0\0\x1cftypM4A \0\0\0\0M4A mp42isom".to_vec();
    let rest = u32::try_from(size.saturating_sub(data.len())).unwrap();
    data.extend([rest.to_be_bytes(), *b"mdat"].concat());
    let mut number = seed;
    while data.len() < size {
        number = number.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        data.extend(number.to_be_bytes());
    }
    data.truncate(size);
    data
}

/// What `yt-dlp` says about a playlist with `total` tracks.
pub fn playlist(tracks: &[Track], total: usize) -> String {
    let entries: Vec<_> = tracks
        .iter()
        .map(|(id, title, artist, seconds)| {
            json!({"id": id, "title": title, "uploader": artist, "duration": seconds})
        })
        .collect();
    json!({"entries": entries, "playlist_count": total}).to_string()
}

fn logged_in(yes: bool) -> Value {
    json!({"serviceTrackingParams": [
        {"service": "GFEEDBACK", "params": [
            {"key": "is_viewed_live", "value": "0"},
            {"key": "logged_in", "value": if yes { "1" } else { "0" }},
        ]},
    ]})
}

fn grid(items: &[(&str, &str)], first: Option<Value>, next: Option<&str>) -> Value {
    let items = items.iter().map(|(id, title)| {
        let endpoint = json!({"browseEndpoint": {"browseId": id}});
        let title = json!({"runs": [{"text": title, "navigationEndpoint": endpoint}]});
        json!({"musicTwoRowItemRenderer": {"title": title}})
    });
    let mut grid = json!({"items": first.into_iter().chain(items).collect::<Vec<_>>()});
    if let Some(next) = next {
        grid["continuations"] = json!([{"nextContinuationData": {"continuation": next}}]);
    }
    grid
}

/// A page of the library. `next` is the token of the following page.
pub fn library(items: &[(&str, &str)], first: Option<Value>, next: Option<&str>) -> Value {
    let grid = json!([{"gridRenderer": grid(items, first, next)}]);
    let content = json!({"sectionListRenderer": {"contents": grid}});
    json!({
        "responseContext": logged_in(true),
        "contents": {"singleColumnBrowseResultsRenderer": {
            "tabs": [{"tabRenderer": {"content": content}}],
        }},
    })
}

/// The pages after the first one.
pub fn library_continuation(items: &[(&str, &str)], next: Option<&str>) -> Value {
    json!({
        "responseContext": logged_in(true),
        "continuationContents": {"gridContinuation": grid(items, None, next)},
    })
}

/// What YouTube Music sends instead of a library when nobody is logged in.
pub fn logged_out() -> Value {
    json!({"responseContext": logged_in(false), "contents": {"messageRenderer": {}}})
}

fn song(track: &Track, artists: &[&str], details: &[&str]) -> Value {
    let (id, title, _, seconds) = track;
    let time = format!("{}:{:02}", seconds / 60, seconds % 60);
    let mut second: Vec<_> = artists.iter().map(|name| json!({"text": name})).collect();
    for detail in details {
        second.push(json!({"text": " • "}));
        second.push(json!({"text": if *detail == "TIME" { time.as_str() } else { detail }}));
    }
    let column = |runs: Value| json!({"musicResponsiveListItemFlexColumnRenderer": {"text": {"runs": runs}}});
    let watch = json!({"watchEndpoint": {"videoId": id}});
    let play = json!({"musicPlayButtonRenderer": {"playNavigationEndpoint": watch}});
    json!({"musicResponsiveListItemRenderer": {
        "flexColumns": [column(json!([{"text": title}])), column(json!(second))],
        "fixedColumns": [{"musicResponsiveListItemFixedColumnRenderer": {
            "text": {"runs": [{"text": time}]},
        }}],
        "overlay": {"musicItemThumbnailOverlayRenderer": {"content": play}},
    }})
}

/// An album page. An empty artist means that the track shows none of its own.
pub fn album(artists: &[&str], tracks: &[Track]) -> Value {
    let rows: Vec<_> = tracks
        .iter()
        .map(|track| {
            let artist = [track.2];
            let own: &[&str] = if track.2.is_empty() { &[] } else { &artist };
            song(track, own, &[])
        })
        .collect();
    let artists: Vec<_> = artists.iter().map(|name| json!({"text": name})).collect();
    let header = json!({"musicResponsiveHeaderRenderer": {
        "title": {"runs": [{"text": "An album"}]},
        "straplineTextOne": {"runs": artists},
        "secondSubtitle": {"runs": [
            {"text": format!("{} songs", tracks.len())}, {"text": " • "}, {"text": "40 minutes"},
        ]},
    }});
    let shelf = json!([{"musicShelfRenderer": {"contents": rows}}]);
    json!({"contents": {"twoColumnBrowseResultsRenderer": {
        "tabs": [{"tabRenderer": {"content": {"sectionListRenderer": {"contents": [header]}}}}],
        "secondaryContents": {"sectionListRenderer": {"contents": shelf}},
    }}})
}

/// The names in "One & Two", and what is between them.
fn artists(names: &str) -> Vec<&str> {
    let mut artists = Vec::new();
    for name in names.split_inclusive(" & ") {
        match name.strip_suffix(" & ") {
            Some(name) => artists.extend([name, " & "]),
            None => artists.push(name),
        }
    }
    artists
}

/// Search results. The artist of a track can be several names with " & " between them.
pub fn search(tracks: &[Track]) -> Value {
    let rows: Vec<_> = tracks
        .iter()
        .map(|track| song(track, &artists(track.2), &["An album", "TIME", "3M plays"]))
        .collect();
    json!({"contents": {"musicShelfRenderer": {"contents": rows}}})
}

/// What the player of the website gets about one video.
pub fn queued(track: Track) -> Value {
    json!({"queueDatas": [{"content": in_queue(track)}]})
}

/// What the player of the website plays. Every second song comes together with its video.
pub fn queue(tracks: &[Track]) -> Value {
    let both = |track: &Track| {
        let video = in_queue(("video", "Video", "Someone", 9));
        json!({"playlistPanelVideoWrapperRenderer": {
            "counterpart": [{"counterpartRenderer": video}],
            "primaryRenderer": in_queue(*track),
        }})
    };
    let mut items: Vec<_> = tracks.iter().map(|track| in_queue(*track)).collect();
    for (item, track) in items.iter_mut().zip(tracks).skip(1).step_by(2) {
        *item = both(track);
    }
    items.push(json!({"automixPreviewVideoRenderer": {}}));
    let panel = json!({"playlistPanelRenderer": {"contents": items}});
    json!({"contents": {"musicQueueRenderer": {"content": panel}}})
}

/// What the player of the website plays for a song that has a video, or the other way around. The
/// parts say which milliseconds of both belong together. YouTube leaves out a zero.
pub fn pair(ids: [&str; 2], kinds: [&str; 2], parts: &[(u64, u64)]) -> Value {
    let [song, video] = [0, 1].map(|side| {
        let mut item = in_queue((ids[side], "Title", "Artist", 61));
        let kind = json!({"musicVideoType": format!("MUSIC_VIDEO_TYPE_{}", kinds[side])});
        item["playlistPanelVideoRenderer"]["navigationEndpoint"] = json!({
            "watchEndpoint": {"watchEndpointMusicSupportedConfigs": {
                "watchEndpointMusicConfig": kind,
            }},
        });
        item
    });
    let parts = parts.iter().map(|(first, second)| {
        let mut part = json!({"durationMilliseconds": "1000"});
        for (name, start) in [("primary", first), ("counterpart", second)] {
            if *start > 0 {
                part[format!("{name}VideoStartTimeMilliseconds")] = json!(start.to_string());
            }
        }
        part
    });
    let parts: Vec<_> = parts.collect();
    let mut queue = queue(&[("other", "Other", "Someone", 9)]);
    let items = "/contents/musicQueueRenderer/content/playlistPanelRenderer/contents";
    let items = queue.pointer_mut(items).unwrap().as_array_mut().unwrap();
    items.push(json!({"playlistPanelVideoWrapperRenderer": {
        "counterpart": [{"counterpartRenderer": video, "segmentMap": {"segment": parts}}],
        "primaryRenderer": song,
    }}));
    queue
}

fn in_queue((id, title, names, seconds): Track) -> Value {
    let mut byline: Vec<_> = artists(names)
        .iter()
        .map(|name| json!({"text": name}))
        .collect();
    byline.extend([json!({"text": " • "}), json!({"text": "1.8B views"})]);
    let time = format!("{}:{:02}", seconds / 60, seconds % 60);
    json!({"playlistPanelVideoRenderer": {
        "title": {"runs": [{"text": title}]},
        "longBylineText": {"runs": byline},
        "lengthText": {"runs": [{"text": time}]},
        "videoId": id,
    }})
}

/// Nobody can write in this folder, whoever runs the test.
#[cfg(target_os = "linux")]
pub const READ_ONLY: &str = "/proc/self";
#[cfg(target_os = "macos")]
pub const READ_ONLY: &str = "/System";

/// Waits until something is true, and fails the test when it takes too long.
pub fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < PATIENCE, "waited for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}
