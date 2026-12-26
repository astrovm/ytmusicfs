//! Asks `ytmusicfs player` for the library, searches and the bytes of songs.

use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::process::{ChildStdin, ChildStdout};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use symphonia::core::io::MediaSource;

use super::lock;
use crate::backend::Backend;

/// How much of a song is asked for at once.
const PIECE: usize = 128 * 1024;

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
}

/// A playlist or album in the library, or the liked songs.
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
    service: Mutex<Option<Arc<Service>>>,
    /// The number of the next request.
    next: AtomicU64,
}

/// Starts the command when it is needed, and again after it ended.
#[derive(Clone)]
pub struct Music(Arc<Inner>);

impl Music {
    #[must_use]
    pub fn new(backend: Backend) -> Self {
        Self(Arc::new(Inner {
            backend,
            service: Mutex::default(),
            next: AtomicU64::new(1),
        }))
    }

    /// Ends the command as soon as no song is open. The next request starts another one, with the
    /// settings of that moment.
    pub fn close(&self) {
        *lock(&self.0.service) = None;
    }

    /// The command that runs, or a new one.
    fn service(&self) -> Result<Arc<Service>, String> {
        let mut service = lock(&self.0.service);
        let running = service
            .as_ref()
            .filter(|service| lock(&service.waiting).ended.is_none());
        if let Some(running) = running {
            return Ok(Arc::clone(running));
        }
        let new = Arc::new(start(&self.0.backend)?);
        *service = Some(Arc::clone(&new));
        Ok(new)
    }

    fn number(&self) -> u64 {
        self.0.next.fetch_add(1, Ordering::Relaxed)
    }

    fn ask(&self, request: Value) -> Result<(Value, Vec<u8>), String> {
        self.service()?.ask(self.number(), request)
    }

    fn get<T: DeserializeOwned>(&self, request: Value) -> Result<T, String> {
        let (value, _) = self.ask(request)?;
        serde_json::from_value(value).map_err(|error| format!("Unexpected answer: {error}"))
    }

    /// The folders of the library, or `new` ones from YouTube Music.
    pub fn folders(&self, new: bool) -> Result<Vec<Folder>, String> {
        self.get(json!({"do": "folders", "new": new}))
    }

    pub fn songs(&self, folder: &str) -> Result<Vec<Song>, String> {
        self.get(json!({"do": "songs", "folder": folder}))
    }

    /// Finds songs, or what is behind a link.
    pub fn find(&self, words: &str) -> Result<Vec<Song>, String> {
        if is_link(words) {
            self.get(json!({"do": "link", "link": words}))
        } else {
            self.get(json!({"do": "search", "text": words}))
        }
    }

    /// Downloads a song that will be played soon. Nobody waits for the end.
    pub fn prepare(&self, song: &Song) {
        if let Ok(service) = self.service() {
            let request = json!({"do": "prepare", "song": song.id, "path": song.path});
            let _reply = service.send(self.number(), request);
        }
    }

    /// Opens a song and waits for its first bytes.
    pub fn open(&self, song: &Song) -> Result<SongFile, String> {
        let open = json!({
            "do": "open", "song": song.id, "path": song.path, "seconds": song.seconds,
        });
        let (service, number) = (self.service()?, self.number());
        service.ask(number, open)?;
        let mut file = SongFile {
            music: self.clone(),
            service,
            number,
            size: 0,
            position: 0,
            start: 0,
            piece: Vec::new(),
        };
        file.fetch()?;
        Ok(file)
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

/// An open song, which is downloaded while it is read.
pub struct SongFile {
    music: Music,
    service: Arc<Service>,
    /// What the command calls it.
    number: u64,
    size: u64,
    position: u64,
    /// The last piece that was read, and where it starts.
    start: u64,
    piece: Vec<u8>,
}

impl SongFile {
    /// Reads the piece at the current position.
    fn fetch(&mut self) -> Result<(), String> {
        let request = json!({
            "do": "read", "file": self.number, "offset": self.position, "size": PIECE,
        });
        let (answer, bytes) = self.service.ask(self.music.number(), request)?;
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

impl Drop for SongFile {
    fn drop(&mut self) {
        let request = json!({"do": "close", "file": self.number});
        let _reply = self.service.send(self.music.number(), request);
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::backend::tests::Fake;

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
        music.prepare(&song);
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
        music.close();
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
    fn a_song_knows_why_its_command_ended() {
        let (fake, music) = music();
        std::fs::write(fake.path("song"), vec![1; 2 * PIECE]).unwrap();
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
        music.close();
        let error = error(&music).unwrap();
        assert!(error.contains("ytmusicfs"), "{error}");
        // Nobody waits for this one.
        music.prepare(&song());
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
