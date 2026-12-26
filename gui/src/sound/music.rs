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
    last: AtomicU64,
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
            last: AtomicU64::new(0),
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
        self.0.last.fetch_add(1, Ordering::Relaxed) + 1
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
        if let (Some(sender), Ok(_)) = (sender, read) {
            // Fails when nobody waits anymore.
            let _heard = sender.send(reply);
        }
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
