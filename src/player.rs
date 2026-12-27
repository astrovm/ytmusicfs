//! What the player of the window needs from YouTube Music.
//!
//! The window sends one JSON request per line, such as `{"id": 1, "do": "search", "text": "x"}`.
//! Each gets one line back, in any order: `{"id": 1, "ok": [...]}` or `{"id": 1, "error": "..."}`.
//! After the answer to `read` come as many bytes of the song as it says.

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail};
use log::{debug, warn};
use nix::errno::Errno;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::api::{Song, join_artists};
use crate::fs::{Core, OpenFile};
use crate::library::{Folder, Kind, NAMELESS};
use crate::util::{lock, unix_now};
use crate::ytdlp::{Entry, video_id};

/// The most that one request can read.
const MAX_READ: usize = 1024 * 1024;
/// After this many seconds, the songs of a folder are fetched again.
const DAY: f64 = 86_400.;

#[derive(Deserialize)]
struct Request {
    id: u64,
    #[serde(flatten)]
    task: Task,
}

#[derive(Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
enum Task {
    /// Lists the folders of the library. With `new`, they come from YouTube Music and not from
    /// an earlier time.
    Folders {
        new: bool,
    },
    /// Lists the songs of a folder.
    Songs {
        folder: String,
    },
    Search {
        text: String,
    },
    /// Lists what is behind a link to YouTube.
    Link {
        link: String,
    },
    /// Opens a song. The ID of this request is the number of the open song.
    Open {
        song: String,
        /// Where the library has it, if it does.
        #[serde(default)]
        path: String,
        seconds: Option<u64>,
    },
    Read {
        file: u64,
        offset: u64,
        size: usize,
    },
    Close {
        file: u64,
    },
    /// Downloads a song that will be played soon.
    Prepare {
        song: String,
        #[serde(default)]
        path: String,
    },
}

/// What a link leads to.
#[derive(Debug, PartialEq)]
enum Link {
    Song(String),
    Playlist(String),
    Album(String),
}

struct Player<'a> {
    core: &'a Arc<Core>,
    output: Mutex<&'a mut (dyn Write + Send)>,
    files: Mutex<HashMap<u64, Arc<OpenFile>>>,
    /// When the window last asked for what is new. Songs from before that are fetched again.
    asked: Mutex<f64>,
}

/// Answers requests until there are no more, then stops the core.
pub fn serve(core: &Arc<Core>, input: &mut dyn BufRead, output: &mut (dyn Write + Send)) {
    let player = &Player {
        core,
        output: Mutex::new(output),
        files: Mutex::default(),
        asked: Mutex::default(),
    };
    // Songs can play before the window asks for the folders that they are in.
    core.library.load_saved();
    std::thread::scope(|scope| {
        for line in input.lines().map_while(Result::ok) {
            match serde_json::from_str::<Request>(&line) {
                Ok(request) => {
                    // Some wait for the network, and the others must not wait for them.
                    scope.spawn(move || player.answer(request));
                }
                Err(error) => warn!("The window sent something strange: {error}"),
            }
        }
        // Ends requests that nobody waits for anymore.
        core.stop();
    });
}

impl Player<'_> {
    fn answer(&self, request: Request) {
        let id = request.id;
        let (answer, bytes) = match self.perform(id, request.task) {
            Ok((value, bytes)) => (json!({"id": id, "ok": value}), bytes),
            Err(error) => {
                debug!("Request {id} failed: {error:#}");
                let error = format!("{error:#}");
                (json!({"id": id, "error": error}), Vec::new())
            }
        };
        let mut message = format!("{answer}\n").into_bytes();
        message.extend(bytes);
        let mut output = lock(&self.output);
        // Fails when the window is gone. Then there are no more requests either.
        let _sent = output.write_all(&message).and_then(|()| output.flush());
    }

    fn perform(&self, id: u64, task: Task) -> Result<(Value, Vec<u8>)> {
        if !matches!(task, Task::Read { .. } | Task::Close { .. }) {
            self.core.notice_clear();
        }
        let value = match task {
            Task::Folders { new } => self.folders(new)?,
            Task::Songs { folder } => self.songs(&folder)?,
            Task::Search { text } => {
                let songs = self.core.api.search(&text)?;
                songs.iter().map(found_song).collect()
            }
            Task::Link { link } => self.follow(&link)?,
            Task::Open {
                song,
                path,
                seconds,
            } => {
                let song = video_id(&json!(song)).context("This is not a song")?;
                self.check_again(&song, &path);
                let file = Arc::new(self.core.open_song(&song, &path, seconds));
                let size = self.core.open_attributes(&file).size;
                lock(&self.files).insert(id, file);
                json!({"size": size})
            }
            Task::Read { file, offset, size } => return self.read(file, offset, size),
            Task::Close { file } => {
                if let Some(file) = lock(&self.files).remove(&file) {
                    self.core.close(&file);
                }
                Value::Null
            }
            Task::Prepare { song, path } => json!(self.core.download(&song, &path)),
        };
        Ok((value, Vec::new()))
    }

    fn folders(&self, new: bool) -> Result<Value> {
        let library = &self.core.library;
        let now = unix_now();
        // A mount deletes what is saved some seconds after someone asks for it.
        let new = new || self.core.will_be_cleared();
        // First, because only the lists of folders that were known before are kept.
        let is_known = library.load_saved();
        if new || !is_known {
            library.refresh_folders()?;
        }
        if new {
            *lock(&self.asked) = now;
        }
        Ok(library.folders().iter().map(listed_folder).collect())
    }

    fn songs(&self, folder: &str) -> Result<Value> {
        let library = &self.core.library;
        // A mount can have found another folder with this name.
        library.load_saved();
        if library.folder(folder).is_none() {
            // The window can know the folders from an earlier run of this command.
            self.folders(false)?;
        }
        let found = library.folder(folder);
        let found = found.context("This folder is not in your library anymore")?;
        // A mount looks for new ones itself, but there may be none.
        let since = lock(&self.asked).max(unix_now() - DAY);
        let (listing, is_new) = library.listing_since(&found, since)?;
        if is_new {
            self.core.check_dead(folder);
        }
        let songs = listing
            .tracks
            .iter()
            .filter(|track| library.unavailable(&track.id).is_none());
        let songs = songs.map(|track| {
            let name = track.filename.trim_end_matches(".m4a");
            json!({
                "id": track.id,
                "title": track.title.as_deref().unwrap_or(name),
                "artist": track.artist,
                "seconds": track.duration_seconds,
                "path": format!("{folder}/{}", track.filename),
            })
        });
        Ok(songs.collect())
    }

    /// YouTube can say for a while that a song is gone.
    fn check_again(&self, id: &str, path: &str) {
        if self.core.library.unavailable(id).is_some() {
            self.core.repairer.check(id, Some(path));
        }
    }

    fn follow(&self, link: &str) -> Result<Value> {
        let playlist = match parse_link(link).context("This is not a link to YouTube")? {
            Link::Song(id) => {
                let song = self.core.api.song(&id)?;
                let song = song.context("YouTube Music does not have this song")?;
                return Ok(json!([found_song(&song)]));
            }
            Link::Playlist(id) => self.core.ytdlp.playlist(&id)?,
            Link::Album(id) => self.core.api.album(&id)?,
        };
        let songs: Vec<_> = playlist.entries.iter().filter_map(listed_song).collect();
        if songs.is_empty() {
            bail!("There are no songs behind this link");
        }
        Ok(songs.into())
    }

    fn read(&self, file: u64, offset: u64, size: usize) -> Result<(Value, Vec<u8>)> {
        let file = lock(&self.files).get(&file).cloned();
        let file = file.context("This song is not open")?;
        let bytes = self.core.read(&file, offset, size.min(MAX_READ));
        let bytes = bytes.map_err(|error| match error {
            Errno::ENOENT => anyhow::anyhow!("This song is not available anymore"),
            _ => {
                let problem = self.core.problem(&file);
                anyhow::anyhow!("{}", problem.unwrap_or("YouTube did not send this song"))
            }
        })?;
        // The first read finds out how large the song really is.
        let total = self.core.open_attributes(&file).size;
        Ok((json!({"bytes": bytes.len(), "size": total}), bytes))
    }
}

fn found_song(song: &Song) -> Value {
    json!({
        "id": song.id,
        "title": song.title,
        "artist": join_artists(&song.artists),
        "seconds": song.duration,
    })
}

/// A song of a playlist, unless YouTube only says that it is gone.
fn listed_song(entry: &Entry) -> Option<Value> {
    let title = entry.title.as_deref()?;
    (!NAMELESS.contains(&title)).then(|| {
        json!({
            "id": entry.id,
            "title": title,
            "artist": entry.artist,
            "seconds": entry.duration,
        })
    })
}

fn listed_folder(folder: &Folder) -> Value {
    let (kind, name) = match folder.kind {
        Kind::LikedSongs => ("liked", "Liked songs"),
        Kind::Playlist => ("playlist", folder.name.as_str()),
        Kind::Album => ("album", folder.name.as_str()),
    };
    json!({"path": folder.path, "name": name, "kind": kind})
}

/// Understands the addresses of YouTube and YouTube Music. A link to a song in a playlist is a
/// link to the song.
fn parse_link(link: &str) -> Option<Link> {
    let link = link.trim();
    let address = link.strip_prefix("https://");
    let address = address.or_else(|| link.strip_prefix("http://"));
    let address = address.unwrap_or(link).split('#').next()?;
    let (page, query) = address.split_once('?').unwrap_or((address, ""));
    let (host, page) = page.split_once('/')?;
    let site = host.rsplit_once('.').map(|(name, _)| name)?;
    let site = site.rsplit_once('.').map_or(site, |(_, name)| name);
    let page = page.trim_end_matches('/');
    let id = |text: &str| video_id(&json!(text));
    let parameter = |name: &str| {
        let mut pairs = query.split('&').filter_map(|pair| pair.split_once('='));
        pairs
            .find(|(key, _)| *key == name)
            .and_then(|(_, value)| id(value))
    };
    match (site, page.split_once('/').unwrap_or((page, ""))) {
        ("youtu", (song, "")) => id(song).map(Link::Song),
        ("youtube", ("shorts" | "live" | "embed", song)) => id(song).map(Link::Song),
        ("youtube", ("browse", page)) => match page.strip_prefix("VL") {
            Some(playlist) => id(playlist).map(Link::Playlist),
            None => id(page)
                .filter(|id| id.starts_with("MPRE"))
                .map(Link::Album),
        },
        ("youtube", ("watch" | "playlist", "")) => {
            let song = parameter("v").map(Link::Song);
            song.or_else(|| parameter("list").map(Link::Playlist))
        }
        _ => None,
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::fs::Trigger;
    use crate::fs::tests::{Setup, quick, setup};
    use fake_youtube::{Answer, audio, eventually};
    use std::io::{BufReader, PipeWriter, Read, pipe};
    use std::thread::JoinHandle;

    /// The window's side of a player that runs.
    struct Window {
        setup: Setup,
        requests: Option<PipeWriter>,
        answers: BufReader<std::io::PipeReader>,
        server: Option<JoinHandle<()>>,
        last: u64,
    }

    fn window() -> Window {
        window_of(setup(quick()))
    }

    fn window_of(setup: Setup) -> Window {
        let (input, requests) = pipe().unwrap();
        let (answers, mut output) = pipe().unwrap();
        let core = Arc::clone(&setup.core);
        let server = std::thread::spawn(move || {
            serve(&core, &mut BufReader::new(input), &mut output);
        });
        Window {
            setup,
            requests: Some(requests),
            answers: BufReader::new(answers),
            server: Some(server),
            last: 0,
        }
    }

    impl Window {
        fn send(&mut self, mut request: Value) -> u64 {
            self.last += 1;
            request["id"] = json!(self.last);
            let line = format!("{request}\n");
            let requests = self.requests.as_mut().unwrap();
            requests.write_all(line.as_bytes()).unwrap();
            self.last
        }

        fn answer(&mut self) -> Value {
            let mut line = String::new();
            self.answers.read_line(&mut line).unwrap();
            serde_json::from_str(&line).unwrap()
        }

        fn ask(&mut self, request: Value) -> Value {
            let id = self.send(request);
            let answer = self.answer();
            assert_eq!(answer["id"], id);
            answer
        }

        fn error(&mut self, request: Value) -> String {
            self.ask(request)["error"].as_str().unwrap().to_owned()
        }

        fn read(&mut self, file: u64, offset: u64, size: usize) -> (Value, Vec<u8>) {
            let answer =
                self.ask(json!({"do": "read", "file": file, "offset": offset, "size": size}));
            let mut bytes =
                vec![0; usize::try_from(answer["ok"]["bytes"].as_u64().unwrap()).unwrap()];
            self.answers.read_exact(&mut bytes).unwrap();
            (answer["ok"].clone(), bytes)
        }

        /// Closes the window.
        fn close(&mut self) {
            self.requests = None;
            self.server.take().unwrap().join().unwrap();
        }

        /// Closes the window, and opens it again some time later.
        fn reopen_after(mut self, seconds: f64) -> Self {
            self.close();
            self.setup.restart_after(seconds);
            window_of(self.setup)
        }

        /// The titles of the songs in the playlist of the library.
        fn mix(&mut self) -> Vec<String> {
            let answer = self.ask(json!({"do": "songs", "folder": "/playlists/Mix"}));
            let songs = answer["ok"].as_array().unwrap().iter();
            songs
                .map(|song| song["title"].as_str().unwrap().into())
                .collect()
        }
    }

    #[test]
    fn the_window_sees_the_library() {
        let mut window = window();
        let folders = window.ask(json!({"do": "folders", "new": false}))["ok"].clone();
        let expected = json!([
            {"path": "/liked_songs", "name": "Liked songs", "kind": "liked"},
            {"path": "/playlists/Mix", "name": "Mix", "kind": "playlist"},
            {"path": "/albums/First", "name": "First", "kind": "album"},
        ]);
        assert_eq!(folders, expected);
        let fetched = |window: &Window| window.setup.youtube.requests("FEmusic_liked_albums").len();
        assert_eq!(fetched(&window), 1);

        window.setup.youtube.set_library(&[], &[]);
        let folders = window.ask(json!({"do": "folders", "new": false}))["ok"].clone();
        assert_eq!(folders, expected);
        let folders = window.ask(json!({"do": "folders", "new": true}))["ok"].clone();
        assert_eq!(folders.as_array().unwrap().len(), 1);
        // Twice, because the library lost so much.
        assert_eq!(fetched(&window), 3);
        window.close();
    }

    #[test]
    fn a_library_that_was_never_fetched_is_fetched_first() {
        let setup = setup(quick());
        setup.clear();
        let mut window = window_of(setup);
        let folders = window.ask(json!({"do": "folders", "new": false}));
        assert_eq!(folders["ok"].as_array().unwrap().len(), 3);
        window.close();
    }

    #[test]
    fn a_folder_lists_what_can_be_played() {
        let mut window = window();
        let mix = json!({"do": "songs", "folder": "/playlists/Mix"});
        let song = |id: &str, title: &str, seconds: u64| {
            let path = format!("/playlists/Mix/Artist - {title}.m4a");
            json!({"id": id, "title": title, "artist": "Artist", "seconds": seconds, "path": path})
        };
        let all = json!([song("a1", "One", 61), song("a2", "Two", 100)]);
        assert_eq!(window.ask(mix.clone())["ok"], all);
        window
            .setup
            .core
            .library
            .mark_unavailable("a1", "/x", "gone");
        assert_eq!(window.ask(mix)["ok"], json!([song("a2", "Two", 100)]));
        let error = window.error(json!({"do": "songs", "folder": "/playlists/Other"}));
        assert_eq!(error, "This folder is not in your library anymore");
        window.close();
    }

    #[test]
    fn a_new_command_knows_the_folders_that_the_window_shows() {
        let mut window = window().reopen_after(0.);
        assert_eq!(window.mix(), ["One", "Two"]);
        window.close();
    }

    #[test]
    fn a_new_command_knows_the_folders_of_songs_that_play_first() {
        let mut window = window().reopen_after(0.);
        let path = "/playlists/Mix/Artist - One.m4a";
        window.ask(json!({"do": "prepare", "song": "a1", "path": path}));
        assert!(window.setup.core.library.folder("/playlists/Mix").is_some());
        window.close();
    }

    #[test]
    fn who_looks_for_changes_gets_new_songs_too() {
        let mut window = window();
        assert_eq!(window.mix(), ["One", "Two"]);
        let fetched = |window: &Window| window.setup.youtube.calls_about("PL1");
        let songs = [("a2", "Two", "Artist", 100), ("a3", "Three", "Artist", 61)];
        window.setup.youtube.set_playlist("PL1", &songs);
        assert_eq!(window.mix(), ["One", "Two"]);
        assert_eq!(fetched(&window), 1);
        window.ask(json!({"do": "folders", "new": true}));
        assert_eq!(window.mix(), ["Two", "Three"]);
        assert_eq!(window.mix(), ["Two", "Three"]);
        assert_eq!(fetched(&window), 2);
        window.close();
    }

    #[test]
    fn songs_of_yesterday_are_fetched_again() {
        let mut first = window();
        assert_eq!(first.mix(), ["One", "Two"]);
        let songs = [("a2", "Two", "Artist", 100), ("a3", "Three", "Artist", 61)];
        first.setup.youtube.set_playlist("PL1", &songs);
        let library = &first.setup.core.library;
        library.mark_unavailable("a3", "/playlists/Mix/Artist - Three.m4a", "gone");
        first.setup.youtube.set_track("a3", "141", b"");
        let mut second = first.reopen_after(DAY * 0.9);
        assert_eq!(second.mix(), ["One", "Two"]);
        second
            .setup
            .youtube
            .set_ytdlp("PL1", &["ERROR: Offline".into()]);
        let mut third = second.reopen_after(DAY * 1.1);
        // Better than nothing.
        assert_eq!(third.mix(), ["One", "Two"]);
        third.setup.youtube.set_playlist("PL1", &songs);
        // It does not ask for them again right away, unless the user does.
        assert_eq!(third.mix(), ["One", "Two"]);
        third.ask(json!({"do": "folders", "new": true}));
        assert_eq!(third.mix(), ["Two"]);
        // Meanwhile, it looks whether the dead one plays again.
        eventually("the dead song", || third.mix() == ["Two", "Three"]);
        assert_eq!(third.setup.youtube.calls_about("a3"), 1);
        third.close();
    }

    #[test]
    fn a_replacement_does_not_make_an_old_list_new() {
        let cases = [(false, false), (false, true), (true, false), (true, true)];
        for (is_of_earlier_version, is_in_memory) in cases {
            let mut first = window();
            assert_eq!(first.mix(), ["One", "Two"]);
            let songs = [("a2", "Two", "Artist", 100), ("a3", "Three", "Artist", 61)];
            first.setup.youtube.set_playlist("PL1", &songs);
            if is_of_earlier_version {
                let path = first.setup.folder.path().join("cache.db");
                let database = rusqlite::Connection::open(path).unwrap();
                let change = "UPDATE cache_entries SET entry = json_remove(entry, '$.source')
                    WHERE key GLOB '*_processed'";
                assert_eq!(database.execute(change, []).unwrap(), 1);
            }
            let mut second = first.reopen_after(DAY * 20.);
            let song = Song {
                id: "b1".into(),
                title: "One".into(),
                artists: vec!["Artist".into()],
                duration: Some(61),
            };
            let library = &second.setup.core.library;
            library.load_saved();
            library.replace_track("a1", &song);
            if is_in_memory {
                assert_eq!(library.peek("/playlists/Mix").unwrap().tracks.len(), 2);
            } else {
                // As if another process did that.
                library.reload();
            }
            assert_eq!(second.mix(), ["Two", "Three"]);
            second.close();
        }
    }

    #[test]
    fn many_requests_for_the_same_songs_fetch_them_once() {
        let mut first = window();
        first.mix();
        let mut second = first.reopen_after(DAY * 2.);
        second.ask(json!({"do": "folders", "new": false}));
        let fetched = |window: &Window| window.setup.youtube.calls_about("PL1");
        let before = fetched(&second);
        let mix = json!({"do": "songs", "folder": "/playlists/Mix"});
        let ask_often = |window: &mut Window| {
            let ids: Vec<_> = (0..4).map(|_| window.send(mix.clone())).collect();
            for _ in ids {
                assert_eq!(window.answer()["ok"].as_array().unwrap().len(), 2);
            }
        };
        ask_often(&mut second);
        assert_eq!(fetched(&second), before + 1);
        // Nor do they all wait for a failure.
        let mut third = second.reopen_after(DAY * 2.);
        third.ask(json!({"do": "folders", "new": false}));
        let offline = ["ERROR: Offline".into()];
        third.setup.youtube.set_ytdlp("PL1", &offline);
        ask_often(&mut third);
        assert_eq!(fetched(&third), before + 2);
        third.close();
    }

    #[test]
    fn dead_songs_do_not_keep_the_others_waiting() {
        let mut first = window();
        let ids: Vec<_> = (0..8).map(|number| format!("dead{number}")).collect();
        let mut songs = vec![("a1", "One", "Artist", 61)];
        songs.extend(ids.iter().map(|id| (id.as_str(), "Dead", "Artist", 61)));
        first.setup.youtube.set_playlist("PL1", &songs);
        first.mix();
        for id in &ids {
            first.setup.youtube.set_ytdlp(id, &["HANG".into()]);
            let library = &first.setup.core.library;
            library.mark_unavailable(id, "/playlists/Mix/Dead.m4a", "gone");
        }
        let mut second = first.reopen_after(DAY * 2.);
        assert_eq!(second.mix(), ["One"]);
        let checked = |window: &Window| {
            let calls = |id: &String| window.setup.youtube.calls_about(id);
            ids.iter().map(calls).sum::<usize>()
        };
        eventually("the first dead song", || checked(&second) > 0);
        // Someone looks for changes while it does that.
        second.ask(json!({"do": "folders", "new": true}));
        assert_eq!(second.mix(), ["One"]);
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert_eq!(checked(&second), 1);
        let start = std::time::Instant::now();
        let file = second.ask(json!({"do": "open", "song": "a1"}))["id"].clone();
        second.read(file.as_u64().unwrap(), 0, 10);
        assert!(start.elapsed().as_secs() < 10);
        second.close();
    }

    #[test]
    fn changes_that_the_mount_has_not_seen_count_already() {
        for trigger in [Trigger::Refresh, Trigger::Clear] {
            let mut window = window();
            assert_eq!(window.mix(), ["One", "Two"]);
            let songs = [("a2", "Two", "Artist", 100), ("a3", "Three", "Artist", 61)];
            window.setup.youtube.set_playlist("PL1", &songs);
            window.ask(json!({"do": "folders", "new": false}));
            assert_eq!(window.mix(), ["One", "Two"]);
            window.setup.trigger(trigger);
            window.ask(json!({"do": "folders", "new": false}));
            assert_eq!(window.mix(), ["Two", "Three"]);
            window.close();
        }
    }

    #[test]
    fn a_window_notices_what_the_mount_deleted() {
        for trigger in [Trigger::Refresh, Trigger::Clear] {
            let mut window = window();
            let library = &window.setup.core.library;
            library.mark_unavailable("a3", "/x", "gone");
            assert_eq!(window.mix(), ["One", "Two"]);
            let songs = [("a2", "Two", "Artist", 100), ("a3", "Three", "Artist", 61)];
            window.setup.youtube.set_playlist("PL1", &songs);
            assert_eq!(window.mix(), ["One", "Two"]);
            window.setup.youtube.set_track("a2", "141", &audio(5000, 1));
            let prepare = json!({"do": "prepare", "song": "a2"});
            assert_eq!(window.ask(prepare.clone())["ok"], true);
            window.setup.trigger(trigger);
            window.setup.act_as_mount();
            assert_eq!(
                window.setup.has_file("a2"),
                matches!(trigger, Trigger::Refresh)
            );
            assert_eq!(window.ask(prepare)["ok"], true);
            assert!(window.setup.has_file("a2"));
            assert_eq!(window.mix(), ["Two", "Three"]);
            assert_eq!(window.mix(), ["Two", "Three"]);
            assert_eq!(window.setup.youtube.calls_about("PL1"), 2);
            window.close();
        }
    }

    #[test]
    fn a_window_that_starts_with_a_refresh_keeps_the_saved_songs() {
        let mut first = window();
        assert_eq!(first.mix(), ["One", "Two"]);
        let mut second = first.reopen_after(DAY * 2.);
        second.ask(json!({"do": "folders", "new": true}));
        let youtube = &second.setup.youtube;
        youtube.set_ytdlp("PL1", &["ERROR: Offline".into()]);
        assert_eq!(second.mix(), ["One", "Two"]);
        second.close();
    }

    #[test]
    fn a_window_shows_the_folder_that_a_mount_has_found() {
        let mut window = window();
        assert_eq!(window.mix(), ["One", "Two"]);
        let youtube = &window.setup.youtube;
        youtube.set_library(&[("PL9", "Mix")], &[]);
        youtube.set_playlist("PL9", &[("a3", "Three", "Artist", 61)]);
        let mount = window.setup.mount();
        mount.library.refresh_folders().unwrap();
        mount.stop();
        assert_eq!(window.mix(), ["Three"]);
        window.close();
    }

    #[test]
    fn a_window_never_shows_folders_that_a_mount_deletes() {
        let mut window = window();
        window.ask(json!({"do": "folders", "new": false}));
        let folder = window.setup.folder.path().to_owned();
        // The mount needs some time to delete them.
        std::fs::create_dir_all(folder.join("audio")).unwrap();
        for number in 0..3000 {
            std::fs::write(folder.join(format!("audio/{number}.m4a")), "x").unwrap();
        }
        let youtube = &window.setup.youtube;
        youtube.set_library(&[("PL9", "New")], &[]);
        window.setup.trigger(Trigger::Clear);
        let trigger = folder.join(Trigger::Clear.file_name());
        let mount = window.setup.mount();
        std::thread::scope(|scope| {
            let cleared = scope.spawn(|| mount.act());
            eventually("the start", || !trigger.exists());
            let folders = window.ask(json!({"do": "folders", "new": false}));
            assert!(folders["ok"].to_string().contains("New"), "{folders}");
            cleared.join().unwrap();
        });
        window.close();
    }

    #[test]
    fn every_request_notices_what_a_mount_deleted() {
        let mut window = window();
        window.mix();
        let results = fake_youtube::search(&[("s1", "Found", "One & Two", 75)]);
        let youtube = &window.setup.youtube;
        youtube.set_answers("search", vec![Answer::Json(results)]);
        for request in [
            json!({"do": "folders", "new": false}),
            json!({"do": "songs", "folder": "/playlists/Mix"}),
            json!({"do": "search", "text": "words"}),
            json!({"do": "link", "link": "https://youtu.be/aaaaaaaaaaa"}),
            json!({"do": "open", "song": "a1"}),
            json!({"do": "prepare", "song": "a1"}),
        ] {
            for is_old in [false, true] {
                let core = &window.setup.core;
                core.library.mark_unavailable("a3", "/x", "gone");
                assert!(core.library.unavailable("a3").is_some());
                assert!(core.download("a2", ""));
                if is_old {
                    window.setup.act_as_old_mount();
                } else {
                    window.setup.trigger(Trigger::Clear);
                    window.setup.act_as_mount();
                }
                window.ask(request.clone());
                let core = &window.setup.core;
                assert!(core.library.unavailable("a3").is_none(), "{request}");
                assert!(!window.setup.is_downloaded("a2"), "{request}");
            }
        }
        window.close();
    }

    #[test]
    fn a_song_that_was_dead_gets_another_chance() {
        let mut window = window();
        let library = &window.setup.core.library;
        library.mark_unavailable("a1", "/x", "gone");
        let file = window.ask(json!({"do": "open", "song": "a1"}))["id"].clone();
        let (answer, _) = window.read(file.as_u64().unwrap(), 0, 10);
        assert_eq!(answer, json!({"bytes": 10, "size": 5000}));
        window.close();
    }

    #[test]
    fn a_search_finds_songs() {
        let mut window = window();
        let results = fake_youtube::search(&[("s1", "Found", "One & Two", 75)]);
        let youtube = &window.setup.youtube;
        youtube.set_answers("search", vec![Answer::Json(results)]);
        let found = window.ask(json!({"do": "search", "text": "words"}));
        let song = json!({"id": "s1", "title": "Found", "artist": "One, Two", "seconds": 75});
        assert_eq!(found["ok"], json!([song]));
        assert_eq!(
            window.setup.youtube.requests("search")[0].body["query"],
            "words"
        );
        window.close();
    }

    #[test]
    fn a_link_leads_to_songs() {
        let mut window = window();
        let youtube = &window.setup.youtube;
        let queued = fake_youtube::queued(("v1", "Found", "One & Two", 75));
        youtube.set_answers(
            "music/get_queue",
            vec![Answer::Json(queued), Answer::Json(json!({}))],
        );
        youtube.set_playlist(
            "PLx",
            &[("p1", "One", "A", 61), ("p2", "[Deleted video]", "", 0)],
        );
        youtube.set_playlist("PLgone", &[("p2", "[Private video]", "", 0)]);
        let song = |id: &str, title: &str, artist: &str, seconds: u64| json!({"id": id, "title": title, "artist": artist, "seconds": seconds});
        let mut follow = |link: &str| window.ask(json!({"do": "link", "link": link}));
        let answer = follow("https://youtu.be/v1");
        assert_eq!(answer["ok"], json!([song("v1", "Found", "One, Two", 75)]));
        let answer = follow("https://youtu.be/v1");
        assert_eq!(answer["error"], "YouTube Music does not have this song");
        let answer = follow("https://www.youtube.com/playlist?list=PLx");
        assert_eq!(answer["ok"], json!([song("p1", "One", "A", 61)]));
        let answer = follow("https://www.youtube.com/playlist?list=PLgone");
        assert_eq!(answer["error"], "There are no songs behind this link");
        let answer = follow("https://music.youtube.com/browse/MPREb_1");
        assert_eq!(answer["ok"], json!([song("b1", "Uno", "Artist", 61)]));
        let answer = follow("https://example.com/watch?v=v1");
        assert_eq!(answer["error"], "This is not a link to YouTube");
        window.close();
    }

    #[test]
    fn a_song_is_read_in_pieces() {
        let mut window = window();
        let data = audio(3_000_000, 7);
        window.setup.youtube.set_track("s1", "141", &data);
        let open = json!({"do": "open", "song": "s1", "seconds": 200});
        let estimate = window.ask(open);
        assert_eq!(estimate["ok"]["size"], 200 * 34 * 1024);
        let file = estimate["id"].as_u64().unwrap();
        let (answer, bytes) = window.read(file, 100, 1000);
        assert_eq!(answer, json!({"bytes": 1000, "size": data.len()}));
        assert!(bytes == data[100..1100]);
        // Not more than this at once.
        let (_, bytes) = window.read(file, 0, 2_000_000);
        assert!(bytes == data[..1024 * 1024]);
        let (answer, _) = window.read(file, data.len() as u64, 10);
        assert_eq!(answer, json!({"bytes": 0, "size": data.len()}));

        assert_eq!(window.setup.core.closed_songs(), 0);
        assert_eq!(
            window.ask(json!({"do": "close", "file": file}))["ok"],
            Value::Null
        );
        assert_eq!(window.setup.core.closed_songs(), 1);
        let read = json!({"do": "read", "file": file, "offset": 0, "size": 1});
        assert_eq!(window.error(read), "This song is not open");
        window.ask(json!({"do": "close", "file": file}));
        window.close();
    }

    #[test]
    fn a_song_that_does_not_play_says_why() {
        let mut window = window();
        window
            .setup
            .youtube
            .set_ytdlp("bad", &["ERROR: Something else".into()]);
        for (song, expected) in [
            ("gone", "This song is not available anymore"),
            ("bad", "YouTube did not send this song"),
        ] {
            let file = window.ask(json!({"do": "open", "song": song}))["id"].clone();
            let read = json!({"do": "read", "file": file, "offset": 0, "size": 1});
            assert_eq!(window.error(read), expected);
        }
        let error = window.error(json!({"do": "open", "song": "../file"}));
        assert_eq!(error, "This is not a song");
        window.close();
    }

    #[test]
    fn what_is_wrong_here_is_not_the_fault_of_youtube() {
        let first = window();
        first.setup.youtube.set_cookies(None);
        let mut window = first.reopen_after(0.);
        let file = window.ask(json!({"do": "open", "song": "a1"}))["id"].clone();
        let read = json!({"do": "read", "file": file, "offset": 0, "size": 1});
        for _ in 0..2 {
            let expected = "Failed to read cookies from brave: You must provide at least one URL.";
            assert_eq!(window.error(read.clone()), expected);
        }
        window.close();
    }

    #[test]
    fn the_next_song_is_on_disk_before_it_plays() {
        let mut window = window();
        let mut prepare = |song: &str| window.ask(json!({"do": "prepare", "song": song}));
        assert_eq!(prepare("a1")["ok"], true);
        assert_eq!(prepare("gone")["ok"], false);
        assert!(window.setup.is_downloaded("a1"));
        window.close();
    }

    #[test]
    fn a_slow_request_does_not_stop_the_others() {
        let mut window = window();
        window.setup.youtube.set_ytdlp("slow", &["HANG".into()]);
        let requests = window.requests.as_mut().unwrap();
        requests.write_all(b"nonsense\n").unwrap();
        let file = window.ask(json!({"do": "open", "song": "slow"}))["id"].clone();
        window.send(json!({"do": "read", "file": file, "offset": 0, "size": 1}));
        let youtube = &window.setup.youtube;
        eventually("yt-dlp", || youtube.calls_about("slow") == 1);
        let folders = window.ask(json!({"do": "folders", "new": false}));
        assert!(folders["ok"].is_array());
        // Closing the window ends the slow one.
        window.close();
    }

    #[test]
    fn links_look_different() {
        let song = |id: &str| Some(Link::Song(id.into()));
        let playlist = |id: &str| Some(Link::Playlist(id.into()));
        for (link, expected) in [
            ("https://music.youtube.com/watch?v=a-_1&si=x", song("a-_1")),
            ("http://www.youtube.com/watch?list=PL1&v=a1#t=5", song("a1")),
            (" m.youtube.com/watch?v=a1\n", song("a1")),
            ("youtube.com/shorts/a1/", song("a1")),
            ("https://www.youtube.com/live/a1?si=x", song("a1")),
            ("https://www.youtube.com/embed/a1", song("a1")),
            ("https://youtu.be/a1?t=5", song("a1")),
            (
                "https://music.youtube.com/playlist?list=PL1",
                playlist("PL1"),
            ),
            ("https://music.youtube.com/watch?list=RD1", playlist("RD1")),
            ("https://music.youtube.com/browse/VLPL1", playlist("PL1")),
            (
                "https://music.youtube.com/browse/MPREb_1",
                Some(Link::Album("MPREb_1".into())),
            ),
            ("https://music.youtube.com/browse/UC1", None),
            ("https://music.youtube.com/watch?v=", None),
            ("https://music.youtube.com/watch?v=a%20b", None),
            ("https://music.youtube.com/watch/x?v=a1", None),
            ("https://music.youtube.com/channel/UC1", None),
            ("https://youtu.be/", None),
            ("https://youtu.be/a1/b", None),
            ("https://notyoutube.com/watch?v=a1", None),
            ("localhost/watch?v=a1", None),
            ("never gonna give you up", None),
            ("", None),
        ] {
            assert_eq!(parse_link(link), expected, "{link}");
        }
    }
}
