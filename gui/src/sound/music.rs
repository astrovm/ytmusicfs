//! Asks `ytmusicfs player` for the library, searches and the bytes of songs.

use std::collections::{HashMap, HashSet};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::process::{ChildStdin, ChildStdout};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use symphonia::core::io::MediaSource;

use super::lock;
use crate::backend::Backend;
use crate::video::{Projector, Video};

/// How much of a song is asked for at once.
const PIECE: u64 = 128 * 1024;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Song {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub artist: Option<String>,
    #[serde(default)]
    pub seconds: Option<u64>,
    /// Where the library has it, if it does.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
}

impl Song {
    /// "Artist - Title", the way Winamp shows it.
    #[must_use]
    pub fn name(&self) -> String {
        match &self.artist {
            Some(artist) => format!("{artist} - {}", self.title),
            None => self.title.clone(),
        }
    }

    /// Its page in YouTube Music.
    #[must_use]
    pub fn link(&self) -> String {
        format!("https://music.youtube.com/watch?v={}", self.id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Liked,
    Playlist,
    Album,
    Mix,
}

/// A playlist or album in the library, the liked songs, or a mix that YouTube Music makes.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Folder {
    pub path: String,
    pub name: String,
    pub kind: Kind,
}

/// What the command answered, with the bytes of a song after it.
type Reply = Result<(Value, Vec<u8>), String>;

/// The command. It ends when nobody has this anymore.
struct Service {
    input: Mutex<ChildStdin>,
    waiting: Arc<Mutex<Waiting>>,
}

/// Who waits for which answer.
#[derive(Default)]
struct Waiting {
    replies: HashMap<u64, Sender<Reply>>,
    /// Why the command ended.
    ended: Option<String>,
}

struct Inner {
    backend: Backend,
    running: Mutex<Running>,
    /// The number of the next request.
    next: AtomicU64,
    /// How many accounts there can have been before this one.
    account: AtomicU64,
}

/// The command that runs.
#[derive(Default)]
struct Running {
    service: Option<Arc<Service>>,
    /// The browser of the last one. Another one can have another account.
    browser: Option<String>,
}

/// Starts the command when it is needed, and again after it ended.
#[derive(Clone)]
pub struct Music(Arc<Inner>);

impl Music {
    #[must_use]
    pub fn new(backend: Backend) -> Self {
        Self(Arc::new(Inner {
            backend,
            running: Mutex::default(),
            next: AtomicU64::new(1),
            account: AtomicU64::default(),
        }))
    }

    /// Ends the command as soon as no song is open, and starts one with the settings of now, which
    /// can have another account. Without an earlier one, the next request does that.
    pub fn restart(&self) {
        let was_used = {
            let mut running = lock(&self.0.running);
            running.service = None;
            running.browser.is_some()
        };
        if was_used {
            // When it does not start, the next request says why.
            let _started = self.service();
        }
    }

    /// The number of the account that the command has. What was known about another one says
    /// nothing about this one.
    #[must_use]
    pub fn account(&self) -> u64 {
        self.0.account.load(Ordering::Relaxed)
    }

    /// The command that runs, or a new one, and the number of its account.
    fn service(&self) -> Result<(Arc<Service>, u64), String> {
        let mut running = lock(&self.0.running);
        let service = running
            .service
            .as_ref()
            .filter(|service| lock(&service.waiting).ended.is_none());
        if let Some(service) = service {
            return Ok((Arc::clone(service), self.account()));
        }
        let new = Arc::new(start(&self.0.backend)?);
        let (browser, _) = new.ask(self.number(), json!({"do": "browser"}))?;
        let browser = Some(read(browser)?);
        if running.browser.is_some() && running.browser != browser {
            self.0.account.fetch_add(1, Ordering::Relaxed);
        }
        *running = Running {
            service: Some(Arc::clone(&new)),
            browser,
        };
        Ok((new, self.account()))
    }

    fn number(&self) -> u64 {
        self.0.next.fetch_add(1, Ordering::Relaxed)
    }

    /// Asks this command. Someone can choose another browser without this window, and then only
    /// the next command knows it.
    fn ask_once(&self, service: Arc<Service>, request: Value) -> Result<(Opened, Value), String> {
        let number = self.number();
        let reply = service.ask(number, request);
        if reply.as_ref().is_err_and(|error| error == CHANGED) {
            self.changed(&service);
        }
        reply.map(|(value, _)| ((service, number), value))
    }

    /// This command is for the browser from before. Another request can have noticed that already.
    fn changed(&self, old: &Arc<Service>) {
        let is_same = |now: &Arc<Service>| Arc::ptr_eq(now, old);
        let still_runs = lock(&self.0.running).service.as_ref().is_some_and(is_same);
        if still_runs {
            self.restart();
        }
    }

    /// Asks again when there was another browser, for what does not depend on the account.
    fn ask(&self, request: Value) -> Result<(Opened, Value), String> {
        let ask = |request| self.ask_once(self.service()?.0, request);
        ask(request.clone()).or_else(|error| {
            if error == CHANGED {
                ask(request)
            } else {
                Err(error)
            }
        })
    }

    fn get<T: DeserializeOwned>(&self, request: Value) -> Result<T, String> {
        read(self.ask(request)?.1)
    }

    /// The folders of the library, or `new` ones from YouTube Music.
    pub fn folders(&self, new: bool) -> Result<Vec<Folder>, String> {
        self.get(json!({"do": "folders", "new": new}))
    }

    pub fn songs(&self, folder: &str) -> Result<Vec<Song>, String> {
        self.get(json!({"do": "songs", "folder": folder}))
    }

    /// The mixes that YouTube Music makes for this account.
    pub fn mixes(&self) -> Result<Vec<Folder>, String> {
        self.get(json!({"do": "mixes"}))
    }

    /// Songs that are similar to this one, which is the first of them.
    pub fn mix(&self, song: &str) -> Result<Vec<Song>, String> {
        self.get(json!({"do": "mix", "song": song}))
    }

    /// The IDs of the songs that the account likes.
    pub fn likes(&self) -> Result<HashSet<String>, String> {
        self.get(json!({"do": "likes"}))
    }

    /// Likes a song, or not anymore. This fails when the account with this number is not there
    /// anymore: nobody has chosen the new one for it.
    pub fn like(&self, song: &Song, liked: bool, account: u64) -> Result<(), String> {
        let (service, now) = self.service()?;
        if now != account {
            return Err(CHANGED.into());
        }
        let request = json!({
            "do": "like", "song": song.id, "title": song.title, "artist": song.artist,
            "seconds": song.seconds, "liked": liked,
        });
        read(self.ask_once(service, request)?.1)
    }

    /// Finds songs, or what is behind a link.
    pub fn find(&self, words: &str) -> Result<Vec<Song>, String> {
        if is_link(words) {
            self.get(json!({"do": "link", "link": words}))
        } else {
            self.get(json!({"do": "search", "text": words}))
        }
    }

    /// Downloads a song that will be played soon. Nobody has to wait, also when the command has to
    /// start for it. The thread ends when it has the request.
    pub fn prepare(&self, song: &Song) -> JoinHandle<()> {
        let music = self.clone();
        let request = json!({"do": "prepare", "song": song.id, "path": song.path});
        std::thread::spawn(move || {
            if let Ok((service, _)) = music.service() {
                let _reply = service.send(music.number(), request);
            }
        })
    }

    /// Opens a song and waits for its first bytes.
    pub fn open(&self, song: &Song) -> Result<SongFile, String> {
        let open = json!({
            "do": "open", "song": song.id, "path": song.path, "seconds": song.seconds,
        });
        let (opened, _) = self.ask(open)?;
        let mut file = SongFile {
            file: OpenFile::new(self, opened),
            size: 0,
            position: 0,
            start: 0,
            piece: Vec::new(),
        };
        file.fetch()?;
        Ok(file)
    }

    /// Opens the video of a song, if it has one. Finding it takes some seconds.
    pub fn video(&self, song: &str) -> Result<Option<Video>, String> {
        let (opened, mut answer) = self.ask(json!({"do": "video", "song": song}))?;
        if answer.is_null() {
            return Ok(None);
        }
        let file = OpenFile::new(self, opened);
        let source = move |start, size| file.read_whole(start, size);
        let projector = Projector::new(Arc::new(source))?;
        let parts = read(answer["parts"].take())?;
        Ok(Some(Video::new(projector, parts)))
    }
}

impl Service {
    /// Sends a request. The answer comes out of the other end later.
    fn send(&self, id: u64, mut request: Value) -> mpsc::Receiver<Reply> {
        request["id"] = json!(id);
        let (sender, receiver) = mpsc::channel();
        let mut waiting = lock(&self.waiting);
        match &waiting.ended {
            Some(reason) => {
                let _heard = sender.send(Err(reason.clone()));
            }
            None => {
                waiting.replies.insert(id, sender);
            }
        }
        drop(waiting);
        // Fails when the command has just ended. Then its end answers.
        let _sent = lock(&self.input).write_all(format!("{request}\n").as_bytes());
        receiver
    }

    fn ask(&self, id: u64, request: Value) -> Reply {
        let reply = self.send(id, request);
        reply.recv().unwrap_or_else(|_| Err(CLOSED.into()))
    }
}

const CLOSED: &str = "The player was closed";

/// What a command answers when someone has chosen another browser since its start.
pub const CHANGED: &str = "The browser has changed";

/// Which command has answered, and the number of the request. Songs are open in that command only.
type Opened = (Arc<Service>, u64);

fn read<T: DeserializeOwned>(answer: Value) -> Result<T, String> {
    serde_json::from_value(answer).map_err(|error| format!("Unexpected answer: {error}"))
}

/// Whether these words are an address and not something to search for.
#[must_use]
pub fn is_link(words: &str) -> bool {
    let words = words.trim();
    !words.contains(char::is_whitespace) && words.contains('.') && words.contains('/')
}

fn start(backend: &Backend) -> Result<Service, String> {
    let (mut child, input, output) = backend.player()?;
    let errors = child.stderr.take();
    let waiting = Arc::new(Mutex::new(Waiting::default()));
    let answers = Arc::clone(&waiting);
    std::thread::spawn(move || {
        // The log can be long, and must not fill the pipe.
        let errors = std::thread::spawn(move || {
            let mut text = Vec::new();
            for line in errors
                .into_iter()
                .flat_map(|errors| BufReader::new(errors).lines())
            {
                text = line
                    .into_iter()
                    .chain(text.into_iter().take(LOG_LINES))
                    .collect();
            }
            text.into_iter().rev().collect::<Vec<_>>().join("\n")
        });
        listen(BufReader::new(output), &answers);
        let text = errors.join().unwrap_or_default();
        let reason = crate::backend::end(&mut child, &text);
        let mut waiting = lock(&answers);
        for (_, reply) in waiting.replies.drain() {
            let _heard = reply.send(Err(reason.clone()));
        }
        waiting.ended = Some(reason);
    });
    let input = Mutex::new(input);
    Ok(Service { input, waiting })
}

/// How many of the last lines of the log can explain why the command ended.
const LOG_LINES: usize = 20;

/// Hands out answers until the command ends.
fn listen(mut output: BufReader<ChildStdout>, waiting: &Mutex<Waiting>) {
    let mut line = String::new();
    while output.read_line(&mut line).is_ok_and(|size| size > 0) {
        let answer: Value = serde_json::from_str(&line).unwrap_or_default();
        line.clear();
        let size = answer["ok"]["bytes"].as_u64().unwrap_or(0);
        let mut bytes = Vec::new();
        let read = output.by_ref().take(size).read_to_end(&mut bytes);
        let reply = match answer["error"].as_str() {
            Some(error) => Err(error.to_owned()),
            None => Ok((answer["ok"].clone(), bytes)),
        };
        let id = answer["id"].as_u64().unwrap_or(0);
        let sender = lock(waiting).replies.remove(&id);
        // Fails when nobody waits anymore, or when the command ended in the middle.
        let _heard = sender.zip(read.ok()).map(|(sender, _)| sender.send(reply));
    }
}

/// Something that the command has open for as long as this is there.
struct OpenFile {
    music: Music,
    service: Arc<Service>,
    /// What the command calls it.
    number: u64,
}

impl OpenFile {
    fn new(music: &Music, (service, number): Opened) -> Self {
        Self {
            music: music.clone(),
            service,
            number,
        }
    }

    /// Reads bytes from a place, or less of them. The answer can have the size of all of it.
    fn read(&self, start: u64, size: u64) -> Reply {
        let request = json!({"do": "read", "file": self.number, "offset": start, "size": size});
        self.service.ask(self.music.number(), request)
    }

    /// Reads so many bytes, or all until the end.
    fn read_whole(&self, start: u64, size: u64) -> Result<Vec<u8>, String> {
        let mut whole = Vec::new();
        loop {
            let done = whole.len() as u64;
            let (_, bytes) = self.read(start + done, size - done)?;
            whole.extend_from_slice(&bytes);
            if bytes.is_empty() || whole.len() as u64 >= size {
                return Ok(whole);
            }
        }
    }
}

impl Drop for OpenFile {
    fn drop(&mut self) {
        let request = json!({"do": "close", "file": self.number});
        let _reply = self.service.send(self.music.number(), request);
    }
}

/// An open song, which is downloaded while it is read.
pub struct SongFile {
    file: OpenFile,
    size: u64,
    position: u64,
    /// The last piece that was read, and where it starts.
    start: u64,
    piece: Vec<u8>,
}

impl SongFile {
    /// Reads the piece at the current position.
    fn fetch(&mut self) -> Result<(), String> {
        let (answer, bytes) = self.file.read(self.position, PIECE)?;
        self.size = answer["size"].as_u64().unwrap_or(self.size);
        (self.start, self.piece) = (self.position, bytes);
        Ok(())
    }

    /// What is left of the last piece at the current position.
    fn rest(&self) -> &[u8] {
        let skip = self.position.checked_sub(self.start);
        let skip = skip.and_then(|skip| usize::try_from(skip).ok());
        skip.and_then(|skip| self.piece.get(skip..)).unwrap_or(&[])
    }
}

impl Read for SongFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.rest().is_empty() && self.position < self.size {
            self.fetch().map_err(io::Error::other)?;
        }
        let size = self.rest().read(buffer)?;
        self.position += size as u64;
        Ok(size)
    }
}

impl Seek for SongFile {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let position = match to {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::End(distance) => self.size.checked_add_signed(distance),
            SeekFrom::Current(distance) => self.position.checked_add_signed(distance),
        };
        self.position = position.ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.position)
    }
}

impl MediaSource for SongFile {
    fn is_seekable(&self) -> bool {
        true
    }

    fn byte_len(&self) -> Option<u64> {
        Some(self.size)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::backend::tests::Fake;
    use crate::video::tests::{STEPS, number};
    use fake_youtube::eventually;

    fn music() -> (Fake, Music) {
        let fake = Fake::default();
        fake.set_player();
        let music = Music::new(fake.backend());
        (fake, music)
    }

    fn song() -> Song {
        Song {
            id: "song-id".into(),
            title: "One".into(),
            seconds: Some(3),
            ..Song::default()
        }
    }

    #[test]
    fn songs_have_names_and_links() {
        let mut song = song();
        assert_eq!(song.name(), "One");
        song.artist = Some("Ana".into());
        assert_eq!(song.name(), "Ana - One");
        assert_eq!(song.link(), "https://music.youtube.com/watch?v=song-id");
    }

    #[test]
    fn links_are_not_words() {
        for link in ["https://youtu.be/x", " music.youtube.com/playlist?list=1 "] {
            assert!(is_link(link), "{link}");
        }
        for words in ["one two", "AC/DC", "a.b", "see youtu.be/x", ""] {
            assert!(!is_link(words), "{words}");
        }
    }

    #[test]
    fn the_command_finds_music() {
        let (fake, music) = music();
        let found = json!([{"id": "a", "title": "One", "artist": null, "seconds": null}]);
        std::fs::write(fake.path("search.json"), found.to_string()).unwrap();
        std::fs::write(fake.path("link.json"), found.to_string()).unwrap();
        std::fs::write(fake.path("songs.json"), "[]").unwrap();
        let folders = json!([
            {"path": "Liked songs", "name": "Liked songs", "kind": "liked"},
            {"path": "Albums/A", "name": "A", "kind": "album"},
        ]);
        std::fs::write(fake.path("folders.json"), folders.to_string()).unwrap();
        let songs = music.find("one two").unwrap();
        assert_eq!((songs.len(), songs[0].name()), (1, "One".into()));
        assert_eq!(music.find("https://youtu.be/a").unwrap(), songs);
        assert_eq!(music.songs("Albums/A").unwrap(), []);
        let folders = music.folders(true).unwrap();
        assert_eq!(folders[1].kind, Kind::Album);
        let song = Song {
            path: "Albums/A/One.m4a".into(),
            ..song()
        };
        music.prepare(&song).join().unwrap();
        // The answers come in order, so everything was heard after this one.
        music.folders(false).unwrap();
        assert_eq!(
            fake.requests(),
            [
                json!({"do": "search", "text": "one two"}),
                json!({"do": "link", "link": "https://youtu.be/a"}),
                json!({"do": "songs", "folder": "Albums/A"}),
                json!({"do": "folders", "new": true}),
                json!({"do": "prepare", "song": "song-id", "path": "Albums/A/One.m4a"}),
                json!({"do": "folders", "new": false}),
            ]
        );
        assert_eq!(fake.calls(), ["player"]);
    }

    #[test]
    fn the_command_knows_similar_songs_and_likes() {
        let (fake, music) = music();
        let mixes = json!([{"path": "/mixes/RD1", "name": "My Mix", "kind": "mix"}]);
        for (name, answer) in [
            ("mixes", mixes),
            ("mix", json!([{"id": "song-id", "title": "One"}])),
            ("likes", json!(["a", "b"])),
        ] {
            std::fs::write(fake.path(&format!("{name}.json")), answer.to_string()).unwrap();
        }
        assert_eq!(music.mixes().unwrap()[0].kind, Kind::Mix);
        assert_eq!(music.mix("song-id").unwrap()[0].name(), "One");
        assert_eq!(music.likes().unwrap(), ["a", "b"].map(String::from).into());
        music.like(&song(), true, 0).unwrap();
        std::fs::write(fake.path("like.error"), "No network").unwrap();
        assert_eq!(music.like(&song(), false, 0), Err("No network".into()));
        let like = |liked: bool| {
            json!({
                "do": "like", "song": "song-id", "title": "One", "artist": null, "seconds": 3,
                "liked": liked,
            })
        };
        assert_eq!(
            fake.all_requests(),
            [
                json!({"do": "mixes"}),
                json!({"do": "mix", "song": "song-id"}),
                json!({"do": "likes"}),
                like(true),
                like(false),
            ]
        );
    }

    /// Someone chooses another browser without this window.
    #[test]
    fn another_browser_needs_another_command() {
        assert_eq!(CHANGED, ytmusicfs::player::CHANGED);
        let (fake, music) = music();
        std::fs::write(fake.path("folders.json"), "[]").unwrap();
        let choose = |browser| std::fs::write(fake.path("browser"), browser).unwrap();
        let count = |what| {
            let requests = fake.requests().into_iter();
            requests.filter(|request| request["do"] == what).count()
        };
        music.folders(false).unwrap();
        assert_eq!((music.account(), fake.calls().len()), (0, 1));
        choose("firefox");
        music.folders(false).unwrap();
        assert_eq!((music.account(), fake.calls().len()), (1, 1));
        choose("brave");
        assert_eq!(music.open(&song()).unwrap().size, music_size());
        assert_eq!((music.account(), fake.calls().len()), (2, 1));
        // Nobody wanted to like something with that account.
        choose("firefox");
        assert_eq!(music.like(&song(), true, 2).unwrap_err(), CHANGED);
        assert_eq!((music.account(), count("like")), (3, 1));
        // The new command would do it, but for the other account.
        assert_eq!(music.like(&song(), true, 2).unwrap_err(), CHANGED);
        assert_eq!(count("like"), 0);
        music.like(&song(), true, 3).unwrap();
        // One that never knows the browser is no reason to ask forever, and it is the same account.
        std::fs::write(fake.path("folders.error"), CHANGED).unwrap();
        assert_eq!(music.folders(false).unwrap_err(), CHANGED);
        assert_eq!((music.account(), count("folders")), (3, 2));
        // All others say it only once.
        std::fs::write(fake.path("folders.error"), "No network").unwrap();
        assert_eq!(music.folders(false).unwrap_err(), "No network");
        assert_eq!((music.account(), count("folders")), (3, 1));
    }

    /// Several requests can notice it, and one of them is the first.
    #[test]
    fn a_new_command_stays() {
        let (fake, music) = music();
        std::fs::write(fake.path("folders.json"), "[]").unwrap();
        music.folders(false).unwrap();
        let service = || music.service().unwrap().0;
        let old = service();
        music.restart();
        let new = service();
        assert!(!Arc::ptr_eq(&old, &new));
        music.changed(&old);
        assert!(Arc::ptr_eq(&new, &service()));
        music.changed(&new);
        assert!(!Arc::ptr_eq(&new, &service()));
        // It is for the same browser each time.
        assert_eq!((music.account(), fake.calls().len()), (0, 3));
    }

    /// Someone can open the settings before anything plays.
    #[test]
    fn a_command_starts_again_only_if_there_was_one() {
        let (fake, music) = music();
        music.restart();
        assert!(fake.calls().is_empty());
        assert!(music.folders(false).is_err());
        assert_eq!(fake.calls().len(), 1);
        // At once, so that everyone knows whose account it is.
        std::fs::write(fake.path("browser"), "firefox").unwrap();
        music.restart();
        assert_eq!((music.account(), fake.calls().len()), (1, 1));
    }

    fn music_size() -> u64 {
        include_bytes!("../../tests/tone.m4a").len() as u64
    }

    #[test]
    fn errors_arrive() {
        let (fake, music) = music();
        std::fs::write(fake.path("songs.error"), "This folder is gone").unwrap();
        assert_eq!(music.songs("x"), Err("This folder is gone".into()));
        std::fs::write(fake.path("folders.json"), "5").unwrap();
        let error = music.folders(false).unwrap_err();
        assert!(error.starts_with("Unexpected answer: "), "{error}");
        // The command ends without an answer, and the next request starts another one.
        for _ in 0..2 {
            let error = music.find("x").unwrap_err();
            assert!(error.contains("The browser is missing"), "{error}");
        }
        assert_eq!(fake.calls(), ["player", "player"]);
    }

    #[test]
    fn a_song_is_read_while_it_arrives() {
        let (fake, music) = music();
        let whole: Vec<_> = (0..300_000_u32).map(|number| (number / 7) as u8).collect();
        std::fs::write(fake.path("song"), &whole).unwrap();
        let mut file = music.open(&song()).unwrap();
        assert!(file.is_seekable());
        assert_eq!(file.byte_len(), Some(300_000));
        let mut start = [0; 1000];
        file.read_exact(&mut start).unwrap();
        assert_eq!(start, whole[..1000]);
        assert_eq!(file.seek(SeekFrom::Current(-500)).unwrap(), 500);
        let mut rest = Vec::new();
        file.read_to_end(&mut rest).unwrap();
        assert!(rest == whole[500..]);
        assert_eq!(file.seek(SeekFrom::End(-10)).unwrap(), 299_990);
        let mut end = Vec::new();
        file.read_to_end(&mut end).unwrap();
        assert_eq!(end, whole[299_990..]);
        assert_eq!(file.seek(SeekFrom::Start(5)).unwrap(), 5);
        assert!(file.seek(SeekFrom::Current(-6)).is_err());
        file.seek(SeekFrom::Start(400_000)).unwrap();
        assert_eq!(file.read(&mut start).unwrap(), 0);

        let requests = fake.requests();
        let opened = json!({"do": "open", "song": "song-id", "path": "", "seconds": 3});
        assert_eq!(requests[0], opened);
        let offsets = requests[1..].iter().map(|request| {
            assert_eq!(request["size"], json!(PIECE));
            request["offset"].as_u64().unwrap()
        });
        // Only what is not there yet is asked for.
        assert_eq!(offsets.collect::<Vec<_>>(), [0, 131_072, 262_144]);

        // The song goes on with the old command after the settings have changed.
        music.restart();
        std::fs::write(fake.path("folders.json"), "[]").unwrap();
        music.folders(false).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.read_exact(&mut start).unwrap();
        assert_eq!(start, whole[..1000]);
        assert_eq!(fake.calls(), ["player", "player"]);
        std::fs::write(fake.path("read.error"), "No network").unwrap();
        file.seek(SeekFrom::Start(200_000)).unwrap();
        let error = file.read(&mut start).unwrap_err();
        assert_eq!(error.to_string(), "No network");
        drop(file);
        fake_youtube::eventually("the end of the song", || {
            fake.requests()
                .iter()
                .any(|request| request["do"] == "close")
        });
    }

    #[test]
    fn a_video_is_read_in_pieces() {
        let (fake, music) = music();
        std::fs::write(fake.path("video.json"), r#"{"parts":[[0,2000]]}"#).unwrap();
        std::fs::write(fake.path("video"), STEPS).unwrap();
        let mut video = music.video("song-id").unwrap().unwrap();
        let mut picture = None;
        eventually("a picture", || {
            picture = video.show(0.5, std::time::Instant::now).unwrap();
            picture.is_some()
        });
        let picture = picture.unwrap();
        assert_eq!(number(&picture.pixels), 30);
        let close = |request: &Value| request["do"] == "close";
        let requests = fake.requests();
        assert_eq!(requests[0], json!({"do": "video", "song": "song-id"}));
        assert_eq!(
            (&requests[1]["do"], &requests[1]["offset"]),
            (&json!("read"), &json!(0))
        );
        assert!(!requests.iter().any(close));
        drop(video);
        eventually("the end of the video", || fake.requests().iter().any(close));

        // The command sends less at once than someone wants.
        let (opened, _) = music
            .ask(json!({"do": "video", "song": "song-id"}))
            .unwrap();
        std::fs::write(fake.path("most"), "1000").unwrap();
        let file = OpenFile::new(&music, opened);
        assert_eq!(file.read_whole(100, 2100).unwrap(), STEPS[100..2200]);
        assert_eq!(file.read_whole(2000, 5000).unwrap(), STEPS[2000..]);
        assert!(file.read_whole(5000, 5000).unwrap().is_empty());
        let places = fake.requests().into_iter();
        let places = places.filter(|request| request["do"] == "read");
        let places = places.map(|request| (request["offset"].clone(), request["size"].clone()));
        let places: Vec<_> = places.collect();
        let first = [(100, 2100), (1100, 1100), (2100, 100)];
        assert_eq!(
            places[..3],
            first.map(|(at, size)| (json!(at), json!(size)))
        );

        std::fs::write(fake.path("video.json"), "{}").unwrap();
        assert!(
            music
                .video("song-id")
                .err()
                .unwrap()
                .starts_with("Unexpected answer: ")
        );
        std::fs::write(fake.path("video.json"), "null").unwrap();
        eventually("the end of this one", || fake.requests().iter().any(close));
        assert!(music.video("song-id").unwrap().is_none());
        std::fs::write(fake.path("video.error"), "No network").unwrap();
        assert_eq!(music.video("song-id").err(), Some("No network".into()));
        // There was nothing to read or to close.
        let requests = fake.requests().into_iter();
        let does: Vec<_> = requests.map(|request| request["do"].clone()).collect();
        assert_eq!(does, ["video", "video"]);
    }

    #[test]
    fn a_song_knows_why_its_command_ended() {
        let (fake, music) = music();
        std::fs::write(fake.path("song"), vec![1; 2 * PIECE as usize]).unwrap();
        let mut file = music.open(&song()).unwrap();
        // The command ends without an answer.
        let error = music.find("x").unwrap_err();
        assert!(error.contains("The browser is missing"), "{error}");
        file.seek(SeekFrom::End(-1)).unwrap();
        for _ in 0..2 {
            let after = file.read(&mut [0]).unwrap_err();
            assert_eq!(after.to_string(), error);
        }
    }

    #[test]
    fn a_song_that_does_not_open_says_why() {
        let (fake, music) = music();
        std::fs::write(fake.path("open.error"), "This is not a song").unwrap();
        let error = |music: &Music| music.open(&song()).err();
        assert_eq!(error(&music), Some("This is not a song".into()));
        std::fs::remove_file(fake.path("open.error")).unwrap();
        std::fs::write(fake.path("read.error"), "It is gone").unwrap();
        assert_eq!(error(&music), Some("It is gone".into()));
        std::fs::remove_file(fake.path("ytmusicfs")).unwrap();
        music.restart();
        let error = error(&music).unwrap();
        assert!(error.contains("ytmusicfs"), "{error}");
        // Nobody waits for this one.
        music.prepare(&song()).join().unwrap();
    }

    #[test]
    fn a_long_log_does_not_stop_the_command() {
        let (fake, music) = music();
        let script = "i=0; while [ $i -lt 3000 ]; do echo \"line $i of the log\" >&2; \
                      i=$((i + 1)); done; read line; echo \"The last words\" >&2; exit 1";
        fake.answer("player", script);
        let error = music.folders(false).unwrap_err();
        assert!(error.contains("The last words"), "{error}");
        assert!(!error.contains("line 2900 "), "{error}");
    }
}
