//! What the player of the window needs from YouTube Music.
//!
//! The window sends one JSON request per line, such as `{"id": 1, "do": "search", "text": "x"}`.
//! Each gets one line back, in any order: `{"id": 1, "ok": [...]}` or `{"id": 1, "error": "..."}`.
//! After the answer to `read` come as many bytes of the song as it says.

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, anyhow, bail, ensure};
use log::{debug, warn};
use nix::errno::Errno;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::api::{LibraryItem, Song, join_artists};
use crate::fs::{Core, OpenFile};
use crate::library::{Folder, Kind, Listing, NAMELESS};
use crate::util::{lock, unix_now};
use crate::video::Video;
use crate::ytdlp::{Entry, video_id};

/// The most that one request can read.
const MAX_READ: usize = 1024 * 1024;
/// After this many seconds, the songs of a folder are fetched again.
const DAY: f64 = 86_400.;
/// Where the mixes seem to be. No mount shows this folder.
const MIXES: &str = "/mixes/";

#[derive(Deserialize)]
struct Request {
    id: u64,
    #[serde(flatten)]
    task: Task,
}

#[derive(Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
enum Task {
    /// Says which browser this is for.
    Browser,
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
    /// Lists a song and similar ones.
    Mix {
        song: String,
    },
    /// Lists the mixes that YouTube Music makes for this account, as folders.
    Mixes,
    /// Lists the IDs of the liked songs.
    Likes,
    /// Likes a song, or not anymore.
    Like {
        song: String,
        title: String,
        artist: Option<String>,
        seconds: Option<u64>,
        liked: bool,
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
    /// Opens the video of a song, if it has one. The ID of this request is its number too.
    Video {
        song: String,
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

/// A request that this command does not know.
#[derive(Deserialize)]
struct Unknown {
    id: u64,
}

const UNKNOWN: &str = "The ytmusicfs command is too old for this window. Update it";

/// What a link leads to.
#[derive(Debug, PartialEq)]
enum Link {
    Song(String),
    Playlist(String),
    Album(String),
}

/// What the window reads.
#[derive(Clone)]
enum Open {
    Song(Arc<OpenFile>),
    Video(Arc<Video>),
}

struct Player<'a> {
    core: &'a Arc<Core>,
    is_current: &'a (dyn Fn() -> bool + Sync),
    output: Mutex<&'a mut (dyn Write + Send)>,
    files: Mutex<HashMap<u64, Open>>,
    /// When the window last asked for what is new. Songs from before that are fetched again.
    asked: Mutex<f64>,
}

/// The answer once someone has chosen another browser, which can have another account. A new
/// command has the new one. Songs that are open can still be read here.
pub const CHANGED: &str = "The browser has changed";

/// Answers requests until there are no more, then stops the core. `is_current` tells whether the
/// browser of this core is still the one that someone wants.
pub fn serve(
    core: &Arc<Core>,
    is_current: &(dyn Fn() -> bool + Sync),
    input: &mut dyn BufRead,
    output: &mut (dyn Write + Send),
) {
    if let Err(error) = core.check_browser() {
        warn!("{error:#}");
    }
    let player = &Player {
        core,
        is_current,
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
                Err(error) => {
                    warn!("The window sent something strange: {error}");
                    // It waits for an answer, also when it is newer than this command.
                    if let Ok(Unknown { id }) = serde_json::from_str(&line) {
                        player.tell(id, Err(anyhow!(UNKNOWN)));
                    }
                }
            }
        }
        // Ends requests that nobody waits for anymore.
        core.stop();
    });
}

impl Player<'_> {
    fn answer(&self, request: Request) {
        self.tell(request.id, self.perform(request.id, request.task));
    }

    fn tell(&self, id: u64, answer: Result<(Value, Vec<u8>)>) {
        let (answer, bytes) = match answer {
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
            ensure!((self.is_current)(), CHANGED);
            let is_about_library = matches!(
                task,
                Task::Folders { .. } | Task::Songs { .. } | Task::Likes | Task::Like { .. }
            );
            if is_about_library && !self.core.has_library() {
                // It can have a login since the last time.
                self.core.check_browser()?;
            }
            self.core.notice_clear();
        }
        let value = match task {
            Task::Browser => json!(self.core.browser()),
            Task::Folders { new } => self.folders(new)?,
            Task::Songs { folder } => self.songs(&folder)?,
            Task::Search { text } => {
                let songs = self.core.api.search(&text)?;
                songs.iter().map(found_song).collect()
            }
            Task::Mix { song } => {
                let songs = self.core.api.mix(&valid(&song)?)?;
                self.playable(&songs)
            }
            Task::Mixes => {
                let mixes = self.core.api.mixes()?;
                mixes.iter().map(listed_mix).collect()
            }
            Task::Likes => {
                let listing = self.newest(&Folder::liked_songs())?;
                listing.tracks.iter().map(|track| json!(track.id)).collect()
            }
            Task::Like {
                song,
                title,
                artist,
                seconds,
                liked,
            } => {
                let failed = format!("Failed to update the like of {title}");
                let song = Entry {
                    id: valid(&song)?,
                    title: Some(title),
                    artist,
                    duration: seconds,
                };
                self.like(&song, liked).context(failed)?;
                Value::Null
            }
            Task::Link { link } => self.follow(&link)?,
            Task::Open {
                song,
                path,
                seconds,
            } => {
                let song = valid(&song)?;
                self.check_again(&song, &path);
                let file = Arc::new(self.core.open_song(&song, &path, seconds));
                let size = self.core.open_attributes(&file).size;
                lock(&self.files).insert(id, Open::Song(file));
                json!({"size": size})
            }
            Task::Video { song } => match self.core.api.video(&valid(&song)?)? {
                Some(video) => {
                    let file = self.core.open_video(video.id)?;
                    lock(&self.files).insert(id, Open::Video(Arc::new(file)));
                    json!({"parts": video.parts})
                }
                None => Value::Null,
            },
            Task::Read { file, offset, size } => return self.read(file, offset, size),
            Task::Close { file } => {
                if let Some(Open::Song(file)) = lock(&self.files).remove(&file) {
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
        } else if library.has_old_folders()
            && let Err(error) = library.refresh_folders()
        {
            // Old ones are better than none.
            warn!("Failed to refresh the library: {error:#}");
        }
        if new {
            *lock(&self.asked) = now;
        }
        Ok(library.folders().iter().map(listed_folder).collect())
    }

    fn songs(&self, folder: &str) -> Result<Value> {
        if let Some(mix) = folder.strip_prefix(MIXES) {
            let songs = self.core.api.songs_of_mix(mix)?;
            return Ok(self.playable(&songs));
        }
        let library = &self.core.library;
        // A mount can have found another folder with this name.
        library.load_saved();
        if library.folder(folder).is_none() {
            // The window can know the folders from an earlier run of this command.
            self.folders(false)?;
        }
        let found = library.folder(folder);
        let found = found.context("This folder is not in your library anymore")?;
        let listing = self.newest(&found)?;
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

    /// The songs without those that are known to be gone.
    fn playable(&self, songs: &[Song]) -> Value {
        let library = &self.core.library;
        let songs = songs.iter();
        let songs = songs.filter(|song| library.unavailable(&song.id).is_none());
        songs.map(found_song).collect()
    }

    /// The tracks of a folder. Dead ones are looked at again when the list is new.
    fn newest(&self, folder: &Folder) -> Result<Arc<Listing>> {
        // A mount looks for new ones itself, but there may be none.
        let since = lock(&self.asked).max(unix_now() - DAY);
        let (listing, is_new) = self.core.library.listing_since(folder, since)?;
        if is_new {
            self.core.check_dead(&folder.path);
        }
        Ok(listing)
    }

    fn like(&self, song: &Entry, liked: bool) -> Result<()> {
        // A mount can have changed the list meanwhile.
        let library = &self.core.library;
        library.reload();
        let changed = if liked {
            self.core.api.like(&song.id).map(|()| {
                library.add_liked_song(song);
            })
        } else {
            library.likes_behind(&song.id).iter().try_for_each(|id| {
                self.core.api.remove_like(id)?;
                library.remove_liked_song(id);
                Ok(())
            })
        };
        // Without this, a mount shows the change when it looks for new songs.
        let _told = self.core.tell_mount();
        changed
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
        let size = size.min(MAX_READ);
        let file = lock(&self.files).get(&file).cloned();
        let file = match file.context("This song is not open")? {
            Open::Song(file) => file,
            Open::Video(video) => {
                let (bytes, total) = video.read(offset, size)?;
                return Ok((json!({"bytes": bytes.len(), "size": total}), bytes));
            }
        };
        let bytes = self.core.read(&file, offset, size);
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

/// Whoever writes to the command can send anything.
fn valid(song: &str) -> Result<String> {
    video_id(&json!(song)).context("This is not a song")
}

fn listed_mix(mix: &LibraryItem) -> Value {
    json!({"path": format!("{MIXES}{}", mix.id), "name": mix.title, "kind": "mix"})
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
    use crate::store::tests::forget_browser;
    use fake_youtube::{Answer, audio, eventually};
    use std::io::{BufReader, PipeWriter, Read, pipe};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread::JoinHandle;

    /// The window's side of a player that runs.
    struct Window {
        setup: Setup,
        requests: Option<PipeWriter>,
        answers: BufReader<std::io::PipeReader>,
        server: Option<JoinHandle<()>>,
        /// Whether someone has chosen another browser.
        is_old: Arc<AtomicBool>,
        last: u64,
    }

    fn window() -> Window {
        window_of(setup(quick()))
    }

    fn window_of(setup: Setup) -> Window {
        let (input, requests) = pipe().unwrap();
        let (answers, mut output) = pipe().unwrap();
        let core = Arc::clone(&setup.core);
        let is_old = Arc::new(AtomicBool::default());
        let is_current = Arc::clone(&is_old);
        let is_current = move || !is_current.load(Ordering::Relaxed);
        let server = std::thread::spawn(move || {
            serve(&core, &is_current, &mut BufReader::new(input), &mut output);
        });
        Window {
            setup,
            requests: Some(requests),
            answers: BufReader::new(answers),
            server: Some(server),
            is_old,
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

    /// Earlier versions did not save from which browser it is.
    #[test]
    fn the_library_of_an_earlier_version_is_fetched_again() {
        let mut window = window();
        window.close();
        forget_browser(&window.setup.folder);
        window.setup.restart_with("brave");
        let playlists = "FEmusic_liked_playlists";
        window
            .setup
            .youtube
            .set_answers(playlists, vec![Answer::Nothing]);
        let mut window = window_of(window.setup);
        let folders = |window: &mut Window| {
            let answer = window.ask(json!({"do": "folders", "new": false}));
            let folders = answer["ok"].as_array().unwrap().iter();
            let names = folders.map(|folder| folder["name"].as_str().unwrap().to_owned());
            names.collect::<Vec<_>>()
        };
        // Without a network, they are better than none.
        assert_eq!(folders(&mut window), ["Liked songs", "Mix", "First"]);
        window.setup.youtube.set_library(&[("PL9", "Other")], &[]);
        assert_eq!(folders(&mut window), ["Liked songs", "Other"]);
        let asked = window.setup.youtube.requests(playlists).len();
        assert_eq!(folders(&mut window), ["Liked songs", "Other"]);
        assert_eq!(window.setup.youtube.requests(playlists).len(), asked);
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

    /// Another browser can have another account.
    #[test]
    fn a_command_only_works_for_its_browser() {
        let mut window = window();
        let browser = json!({"do": "browser"});
        assert_eq!(window.ask(browser.clone())["ok"], "brave");
        let file = window.send(json!({"do": "open", "song": "a1"}));
        assert!(window.answer()["ok"]["size"].is_u64());
        window.is_old.store(true, Ordering::Relaxed);
        for request in [
            browser,
            json!({"do": "likes"}),
            json!({"do": "like", "song": "a1", "title": "One", "liked": true}),
            json!({"do": "folders", "new": false}),
            json!({"do": "open", "song": "a1"}),
        ] {
            assert_eq!(window.error(request), CHANGED);
        }
        // The song that plays goes on.
        assert_eq!(window.read(file, 0, 10).1.len(), 10);
        assert!(window.ask(json!({"do": "close", "file": file}))["ok"].is_null());
        assert!(window.setup.youtube.requests("like/like").is_empty());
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
    fn a_mix_has_songs_that_fit() {
        let mut window = window();
        let youtube = &window.setup.youtube;
        let mut mix = fake_youtube::queue(&[
            ("a1", "One", "A & B", 61),
            ("s2", "Similar", "C", 75),
            ("s3", "Not here", "D", 75),
            ("dead1", "Gone", "E", 75),
        ]);
        let library = &window.setup.core.library;
        library.mark_unavailable("dead1", "/liked_songs/E - Gone.m4a", "gone");
        let items = "/contents/musicQueueRenderer/content/playlistPanelRenderer/contents";
        let last = &mut mix.pointer_mut(items).unwrap()[2]["playlistPanelVideoRenderer"];
        last["unplayableText"] = json!({"runs": [{"text": "Not available"}]});
        let answers = vec![
            Answer::Json(mix.clone()),
            Answer::Json(mix),
            Answer::Json(json!({})),
        ];
        youtube.set_answers("next", answers);
        let mixes = [("VLLM", "Liked"), ("VLRDmy", "My Mix"), ("RDx", "Other")];
        let mixes = fake_youtube::library(&mixes, None, None);
        youtube.set_answers("FEmusic_mixed_for_you", vec![Answer::Json(mixes)]);
        let songs = json!([
            {"id": "a1", "title": "One", "artist": "A, B", "seconds": 61},
            {"id": "s2", "title": "Similar", "artist": "C", "seconds": 75},
        ]);
        let answer = window.ask(json!({"do": "mix", "song": "a1"}));
        assert_eq!(answer["ok"], songs);
        let answer = window.ask(json!({"do": "mixes"}));
        let mix = json!({"path": "/mixes/RDmy", "name": "My Mix", "kind": "mix"});
        assert_eq!(answer["ok"], json!([mix]));
        let mut open = || window.ask(json!({"do": "songs", "folder": "/mixes/RDmy"}));
        assert_eq!(open()["ok"], songs);
        let error = open()["error"].clone();
        let none = "Failed to get the mix: YouTube Music has none for this";
        assert_eq!(error, none);
        let asked = window.setup.youtube.requests("next");
        let asked: Vec<_> = asked.iter().map(|request| &request.body).collect();
        let expected = json!({"videoId": "a1", "playlistId": "RDAMVMa1"});
        for (key, value) in expected.as_object().unwrap() {
            assert_eq!(asked[0][key], *value);
        }
        let queue = |body: &Value| (body["playlistId"].clone(), body["videoId"].clone());
        assert_eq!(queue(asked[1]), (json!("RDmy"), Value::Null));

        let error = window.error(json!({"do": "mix", "song": "a1"}));
        assert_eq!(error, none);
        let error = window.error(json!({"do": "mix", "song": "../file"}));
        assert_eq!(error, "This is not a song");
        let youtube = &window.setup.youtube;
        youtube.set_answers("FEmusic_mixed_for_you", vec![Answer::Json(json!({}))]);
        let error = window.error(json!({"do": "mixes"}));
        assert!(error.starts_with("Failed to fetch your mixes: "), "{error}");
        window.close();
    }

    #[test]
    fn the_window_reads_the_video_of_a_song() {
        let mut window = window();
        let youtube = &window.setup.youtube;
        let pair = fake_youtube::pair(["a1", "v1"], ["ATV", "OMV"], &[(0, 2000), (9000, 0)]);
        youtube.set_answers("next", vec![Answer::Json(pair)]);
        let pictures: Vec<u8> = (0..=u8::MAX).cycle().take(3000).collect();
        youtube.set_track("v1", "397", &pictures);
        let ask = json!({"do": "video", "song": "a1"});
        let video = window.ask(ask.clone());
        assert_eq!(video["ok"], json!({"parts": [[0, 2000], [9000, 0]]}));
        let video = video["id"].as_u64().unwrap();
        for (offset, size, expected) in [
            (0, 1000, 0..1000),
            (2500, 1000, 2500..3000),
            (2999, MAX_READ, 2999..3000),
            (3000, 10, 3000..3000),
        ] {
            let count = expected.len();
            let part = (
                json!({"bytes": count, "size": 3000}),
                pictures[expected].into(),
            );
            assert_eq!(window.read(video, offset, size), part);
        }
        let nothing = json!({"bytes": 0, "size": null});
        for (offset, size) in [(5, 0), (u64::MAX, 10)] {
            assert_eq!(window.read(video, offset, size), (nothing.clone(), vec![]));
        }
        // Its audio is something else, and no song has to be on the disk.
        let core = &window.setup.core;
        let size = |id: &str| core.open_attributes(&core.open_song(id, "", None)).size;
        assert_eq!(size("v1"), size("never heard"));
        assert!(!window.setup.is_downloaded("v1"));

        // The address works only for some hours.
        let youtube = &window.setup.youtube;
        let refused = Answer::Error(403, String::new());
        let answers = vec![refused.clone(), Answer::Audio(pictures.clone())];
        youtube.set_answers("/audio/v1", answers);
        assert_eq!(window.read(video, 0, 10).1, pictures[..10]);
        assert_eq!(window.setup.youtube.calls_about("v1"), 2);
        let youtube = &window.setup.youtube;
        youtube.set_answers("/audio/v1", vec![refused]);
        let read = json!({"do": "read", "file": video, "offset": 0, "size": 10});
        let error = "YouTube did not send this video: the stream URL expired";
        assert_eq!(window.error(read.clone()), error);
        assert_eq!(window.setup.youtube.calls_about("v1"), 3);
        // Another address does not help against everything.
        let broken = vec![Answer::Error(500, String::new())];
        window.setup.youtube.set_answers("/audio/v1", broken);
        let error = window.error(read.clone());
        assert!(
            error.starts_with("YouTube did not send this video: "),
            "{error}"
        );
        assert_eq!(window.setup.youtube.calls_about("v1"), 3);
        let answers = vec![Answer::Error(403, String::new())];
        window.setup.youtube.set_answers("/audio/v1", answers);
        window.setup.youtube.set_ytdlp("v1", &[]);
        let error = window.error(read.clone());
        assert!(
            error.starts_with("YouTube has no pictures for this: "),
            "{error}"
        );

        // The song has another number, so it goes on.
        let song = window.ask(json!({"do": "open", "song": "a1"}));
        let song = song["id"].as_u64().unwrap();
        assert_eq!(
            window.ask(json!({"do": "close", "file": video}))["ok"],
            Value::Null
        );
        assert_eq!(window.error(read), "This song is not open");
        assert_eq!(window.read(song, 0, 10).1.len(), 10);

        let error = window.error(ask);
        assert!(
            error.starts_with("YouTube has no pictures for this: "),
            "{error}"
        );
        let none = window.ask(json!({"do": "video", "song": "a2"}));
        assert_eq!(none["ok"], Value::Null);
        let error = window.error(json!({"do": "video", "song": "../a"}));
        assert_eq!(error, "This is not a song");
        window.close();
    }

    #[test]
    fn a_song_is_liked_and_not_anymore() {
        let mut window = window();
        let youtube = &window.setup.youtube;
        youtube.set_playlist(
            "LM",
            &[("a1", "One", "Artist", 61), ("a2", "Two", "Artist", 100)],
        );
        for key in ["like/like", "like/removelike"] {
            youtube.set_answers(key, vec![Answer::Json(json!({}))]);
        }
        let likes = |window: &mut Window| window.ask(json!({"do": "likes"}))["ok"].clone();
        let like = |song: &str, liked: bool| {
            json!({
                "do": "like", "song": song, "title": "New", "artist": "Someone", "seconds": 5,
                "liked": liked,
            })
        };
        assert_eq!(likes(&mut window), json!(["a1", "a2"]));
        assert_eq!(window.ask(like("n1", true))["ok"], Value::Null);
        // Not twice.
        window.ask(like("n1", true));
        assert_eq!(likes(&mut window), json!(["n1", "a1", "a2"]));
        let songs = window.ask(json!({"do": "songs", "folder": "/liked_songs"}));
        let song = json!({
            "id": "n1", "title": "New", "artist": "Someone", "seconds": 5,
            "path": "/liked_songs/Someone - New.m4a",
        });
        assert_eq!(songs["ok"][0], song);

        // The account likes the dead song, and not the one that plays instead.
        let song = Song {
            id: "b2".into(),
            title: "Two again".into(),
            artists: vec!["Artist".into()],
            duration: None,
        };
        window.setup.core.library.replace_track("a2", &song);
        assert_eq!(likes(&mut window), json!(["n1", "a1", "b2"]));
        window.ask(like("b2", false));
        window.ask(like("n1", false));
        assert_eq!(likes(&mut window), json!(["a1"]));
        assert_eq!(window.setup.core.library.dead_likes(), []);
        let asked = |window: &Window, key| {
            let requests = window.setup.youtube.requests(key).into_iter();
            let songs = requests.map(|request| request.body["target"]["videoId"].clone());
            songs.collect::<Vec<_>>()
        };
        assert_eq!(asked(&window, "like/like"), ["n1", "n1"]);
        assert_eq!(asked(&window, "like/removelike"), ["b2", "a2", "n1"]);

        // Nothing changes here when it does not change there.
        let refused = || vec![Answer::Error(403, "no".into())];
        for key in ["like/like", "like/removelike"] {
            window.setup.youtube.set_answers(key, refused());
        }
        for (song, liked) in [("n2", true), ("a1", false)] {
            let error = window.error(like(song, liked));
            let expected = "Failed to update the like of New: HTTP 403 Forbidden: no";
            assert!(error.starts_with(expected), "{error}");
        }
        assert_eq!(likes(&mut window), json!(["a1"]));
        assert_eq!(window.error(like("../x", true)), "This is not a song");
        window.close();
    }

    /// A folder that is mounted has the liked songs too.
    #[test]
    fn a_mount_and_the_player_change_the_same_likes() {
        let mut window = window();
        let mount = window.setup.mount();
        mount.library.load_saved();
        let likes = |window: &mut Window| window.ask(json!({"do": "likes"}))["ok"].clone();
        assert_eq!(likes(&mut window), json!(["a1"]));
        let songs = [("a3", "Three", "Artist", 61), ("a1", "One", "Artist", 61)];
        let youtube = &window.setup.youtube;
        youtube.set_playlist("LM", &songs);
        youtube.set_answers("like/like", vec![Answer::Json(json!({}))]);
        let liked = Folder::liked_songs();
        mount.library.refresh(&liked).unwrap();
        let trigger = window.setup.folder.path().join(Trigger::Repair.file_name());
        assert!(!trigger.exists());
        let like = json!({"do": "like", "song": "n1", "title": "New", "liked": true});
        assert_eq!(window.ask(like)["ok"], Value::Null);
        assert_eq!(likes(&mut window), json!(["n1", "a3", "a1"]));
        assert!(trigger.exists());
        mount.read_again();
        let saved = mount.library.peek(&liked.path).unwrap();
        let ids: Vec<_> = saved.tracks.iter().map(|track| &track.id).collect();
        assert_eq!(ids, ["n1", "a3", "a1"]);
        mount.stop();
        window.close();
    }

    /// The library that is saved is that of the browser from before.
    #[test]
    fn another_browser_has_other_songs() {
        let mut window = window();
        let likes = |window: &mut Window| window.ask(json!({"do": "likes"}));
        let folders = |window: &mut Window| {
            let answer = window.ask(json!({"do": "folders", "new": false}));
            answer["ok"].as_array().unwrap().len()
        };
        assert_eq!(likes(&mut window)["ok"], json!(["a1"]));
        assert_eq!((window.mix().len(), folders(&mut window)), (2, 3));
        window.ask(json!({"do": "prepare", "song": "a1"}));
        assert!(window.setup.is_downloaded("a1"));
        window.setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        window.setup.youtube.set_playlist("LM", &[]);
        let songs = [("a3", "Three", "Artist", 61)];
        window.setup.youtube.set_playlist("PL1", &songs);
        // The same browser knows it all already.
        window.close();
        window.setup.restart_with("brave");
        let mut window = window_of(window.setup);
        assert_eq!(likes(&mut window)["ok"], json!(["a1"]));
        assert_eq!((window.mix().len(), folders(&mut window)), (2, 3));
        window.close();
        // The answer can be an error, or that there are none.
        let answers = ["ERROR: No network".into(), fake_youtube::playlist(&[], 0)];
        window.setup.youtube.set_ytdlp("LM", &answers);
        window.setup.restart_with("firefox");
        let mut window = window_of(window.setup);
        assert_eq!(likes(&mut window)["error"], "No network");
        window.close();
        window.setup.restart_with("firefox");
        let mut window = window_of(window.setup);
        assert_eq!(likes(&mut window)["ok"], json!([]));
        assert_eq!((folders(&mut window), window.mix().len()), (2, 1));
        // The sound is the same for everyone.
        assert!(window.setup.is_downloaded("a1"));
        window.close();
    }

    /// Someone can choose one by mistake.
    #[test]
    fn a_browser_without_a_login_replaces_no_library() {
        let mut window = window();
        let likes = |window: &mut Window| window.ask(json!({"do": "likes"}));
        assert_eq!(likes(&mut window)["ok"], json!(["a1"]));
        let songs = [("a3", "Three", "Artist", 61)];
        window.setup.youtube.set_playlist("LM", &songs);
        window.ask(json!({"do": "prepare", "song": "a1"}));
        window.close();
        window.setup.youtube.set_cookies(None);
        window.setup.restart_with("firefox");
        let mut window = window_of(window.setup);
        assert!(window.setup.core.check_browser().is_err());
        let error = likes(&mut window)["error"].to_string();
        assert!(
            error.contains("Failed to read cookies from firefox"),
            "{error}"
        );
        // The songs on the disk play without one.
        assert_eq!(
            window.ask(json!({"do": "prepare", "song": "a1"}))["ok"],
            true
        );
        window.close();
        window.setup.restart_with("brave");
        // Whose library it is does not need the network.
        assert!(!window.setup.core.check_browser().unwrap());
        let mut window = window_of(window.setup);
        assert_eq!(likes(&mut window)["ok"], json!(["a1"]));
        window.close();
        // Someone can also sign in there.
        let mut setup = window.setup;
        let cookies = Some(fake_youtube::COOKIES);
        setup.youtube.set_cookies(cookies);
        let like = json!({"do": "like", "song": "a1", "title": "One", "liked": true});
        for (browser, request) in [
            ("firefox", json!({"do": "likes"})),
            ("chrome", json!({"do": "folders", "new": false})),
            ("firefox", json!({"do": "songs", "folder": "Liked songs"})),
            ("chrome", like),
        ] {
            setup.youtube.set_cookies(None);
            setup.restart_with(browser);
            let mut window = window_of(setup);
            assert!(window.ask(request.clone())["error"].is_string());
            window.setup.youtube.set_cookies(cookies);
            window.ask(request.clone());
            assert!(window.setup.core.has_library(), "{request}");
            window.close();
            setup = window.setup;
        }
    }

    /// The next browser knows nothing about the songs that the last one has downloaded.
    #[test]
    fn a_song_without_its_end_is_noticed_with_another_browser() {
        let mut window = window();
        for song in ["a1", "a2"] {
            window.ask(json!({"do": "prepare", "song": song}));
        }
        window.close();
        let path = window.setup.folder.path().join("audio/a1.m4a");
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_len(3000).unwrap();
        window.setup.restart_with("firefox");
        let mut window = window_of(window.setup);
        window.ask(json!({"do": "likes"}));
        assert!(!window.setup.is_downloaded("a1") && window.setup.is_downloaded("a2"));
        window.close();
    }

    /// The window asks for the likes long before someone opens the liked songs.
    #[test]
    fn dead_liked_songs_are_looked_at_again() {
        let mut window = window();
        let songs = [("dead1", "Dead", "Artist", 61), ("a1", "One", "Artist", 61)];
        window.setup.youtube.set_playlist("LM", &songs);
        window.setup.youtube.set_ytdlp("dead1", &["HANG".into()]);
        let library = &window.setup.core.library;
        library.mark_unavailable("dead1", "/liked_songs/Artist - Dead.m4a", "gone");
        window.ask(json!({"do": "folders", "new": true}));
        window.ask(json!({"do": "likes"}));
        let youtube = &window.setup.youtube;
        eventually("the dead song", || youtube.calls_about("dead1") > 0);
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
        assert_eq!(window.error(json!({"do": "dance"})), UNKNOWN);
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
