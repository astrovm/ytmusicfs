//! What the mounted folder looks like, and the work that goes on behind it.

use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use log::{debug, info, warn};
use nix::errno::Errno;
use serde::Serialize;
use serde_json::{Value, json};

use crate::api::Api;
use crate::audio::{AudioCache, note_cut_off};
use crate::browsers::Guard;
use crate::config::write_atomically;
use crate::library::{
    ALBUMS, Folder, Kind, LIKED_SONGS, Library, Listing, PLAYLISTS, Track, parent_and_name,
};
use crate::reader::{Handle, Reader};
use crate::repair::Repairer;
use crate::stats::{Operation, Stats};
use crate::store::Store;
use crate::streams::Streams;
use crate::tasks::{Pool, Tasks};
use crate::tools::Tools;
use crate::util::{is_within, lock, unix_now};
use crate::video::Video;
use crate::ytdlp::YtDlp;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const METADATA: &str = "/.ytmusicfs";
const STATUS: &str = "/.ytmusicfs/status.json";

/// Until YouTube tells us the size of a track, assume the largest it can have: 256 kbps and
/// some overhead. A smaller size would make players stop early.
const BYTES_PER_SECOND: u64 = 34 * 1024;
const MIN_ESTIMATE: u64 = 1024 * 1024;

const PRECACHE_PER_FOLDER: usize = 8;
const PRECACHE_QUEUE: usize = 64;

/// How long things wait. Tests use shorter times.
#[derive(Clone, Debug)]
pub struct Timing {
    pub retry_delay: Duration,
    /// Before an empty or failed folder is fetched again.
    pub folder_pause: Duration,
    pub stream_patience: Duration,
    pub repair_patience: Duration,
    /// Between looking for requests from other `ytmusicfs` commands.
    pub trigger_poll: Duration,
    /// From mounting to the refresh of large lists.
    pub refresh_delay: Duration,
    /// Large refreshes only run when nobody used the mount for this long.
    pub refresh_idle: Duration,
    pub refresh_backoff: Duration,
    pub precache_idle: Duration,
    pub precache_poll: Duration,
    pub shutdown: Duration,
    /// How long the kernel may remember names and attributes, and names that do not exist.
    pub kernel_memory: Duration,
    pub kernel_missing_memory: Duration,
    /// Between looking whether our copy of `yt-dlp` is old, and when it is.
    pub tools_poll: Duration,
    pub tools_age: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            retry_delay: Duration::from_secs(1),
            folder_pause: Duration::from_secs(60),
            stream_patience: Duration::from_secs(30),
            repair_patience: Duration::from_secs(10),
            trigger_poll: Duration::from_secs(5),
            refresh_delay: Duration::from_secs(15),
            refresh_idle: Duration::from_secs(8),
            refresh_backoff: Duration::from_secs(5),
            precache_idle: Duration::from_secs(2),
            precache_poll: Duration::from_millis(250),
            shutdown: Duration::from_secs(10),
            kernel_memory: Duration::from_secs(5),
            kernel_missing_memory: Duration::from_secs(1),
            tools_poll: Duration::from_secs(60 * 60),
            tools_age: Duration::from_secs(24 * 60 * 60),
        }
    }
}

/// Where the library comes from and where it is kept.
#[derive(Clone, Debug)]
pub struct Settings {
    pub cache_dir: PathBuf,
    pub browser: String,
    pub guard: Option<Guard>,
    pub origin: String,
    pub ytdlp: PathBuf,
    pub tools: Tools,
    pub timing: Timing,
}

/// What another `ytmusicfs` command asks of the mount, through a file in the cache folder.
#[derive(Clone, Copy, Debug)]
pub enum Trigger {
    /// Forget everything, audio included.
    Clear,
    /// Forget everything but audio.
    Refresh,
    /// Read the database again, because the command changed it.
    Repair,
}

impl Trigger {
    pub fn file_name(self) -> &'static str {
        match self {
            Self::Clear => ".clear_trigger",
            Self::Refresh => ".refresh_trigger",
            Self::Repair => ".repair_trigger",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Attributes {
    pub is_folder: bool,
    pub size: u64,
    pub time: SystemTime,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub name: String,
    pub is_folder: bool,
}

pub enum OpenFile {
    /// `status.json` as it was when it was opened.
    Status(Vec<u8>),
    Track(Box<Handle>),
}

#[derive(Clone, Default, Serialize)]
struct Prefetch {
    queued: usize,
    completed: usize,
    skipped: usize,
    failed: usize,
    current: Option<String>,
}

#[derive(Clone, Serialize)]
struct Refresh {
    /// Which refresh this is about.
    #[serde(skip)]
    number: u64,
    running: bool,
    phase: &'static str,
    last_started: Option<u64>,
    last_finished: Option<u64>,
    last_result: Option<String>,
    backoffs: u64,
    playlist_prefetch: Prefetch,
}

/// Tracks that something is done with in the background, one after the other.
#[derive(Default)]
struct Waiting {
    /// Paths and video IDs.
    queue: VecDeque<(String, String)>,
    running: bool,
    /// The IDs of dead tracks that had their turn or wait for it.
    seen: HashSet<String>,
}

impl Waiting {
    /// The next track. Without one, the work is over.
    fn next(&mut self) -> Option<(String, String)> {
        let next = self.queue.pop_front();
        self.running = next.is_some();
        if !self.running {
            self.seen.clear();
        }
        next
    }
}

pub struct Core {
    settings: Settings,
    started: SystemTime,
    pub ytdlp: Arc<YtDlp>,
    pub api: Arc<Api>,
    store: Arc<Store>,
    pub library: Arc<Library>,
    audio: Arc<AudioCache>,
    pub repairer: Arc<Repairer>,
    reader: Reader,
    tasks: Arc<Tasks>,
    pub stats: Arc<Stats>,
    refresh: Mutex<Refresh>,
    precache: Mutex<Waiting>,
    /// Dead tracks that may play again.
    dead: Mutex<Waiting>,
    /// What the store said about when everything was deleted.
    cleared: Mutex<f64>,
}

impl Core {
    pub fn new(settings: Settings) -> Result<Arc<Self>> {
        let timing = settings.timing.clone();
        let folder = settings.cache_dir.clone();
        let database = folder.join("cache.db");
        let store = Store::open(&database)
            .with_context(|| format!("Failed to open {}", database.display()))?;
        store.use_browser(&settings.browser);
        let store = Arc::new(store);
        let cleared = Mutex::new(store.cleared());
        let tasks = Arc::new(Tasks::default());
        let stats = Arc::new(Stats::default());
        let ytdlp = YtDlp::new(settings.ytdlp.clone(), &settings.browser)?;
        let ytdlp = ytdlp.with_path(settings.tools.path());
        let ytdlp = Arc::new(ytdlp.with_guard(settings.guard.clone()));
        let api = Api::new(&settings.origin, Arc::clone(&ytdlp), timing.retry_delay);
        let api = Arc::new(api);
        let library = Arc::new(Library::new(
            Arc::clone(&store),
            Arc::clone(&api),
            Arc::clone(&ytdlp),
            timing.folder_pause,
        ));
        let audio = Arc::new(AudioCache::new(
            folder,
            Arc::clone(&store),
            Arc::clone(&tasks),
            Arc::clone(&stats),
            timing.retry_delay,
        ));
        let streams = Arc::new(Streams::new(
            Arc::clone(&ytdlp),
            Arc::clone(&tasks),
            Arc::clone(&stats),
            timing.stream_patience,
        ));
        let repairer = Repairer::new(Arc::clone(&api), Arc::clone(&library), Arc::clone(&streams));
        let repairer = Arc::new(repairer);
        let reader = Reader::new(
            Arc::clone(&audio),
            streams,
            Arc::clone(&library),
            Arc::clone(&repairer),
            Arc::clone(&tasks),
            Arc::clone(&stats),
            timing.repair_patience,
        );
        Ok(Arc::new(Self {
            settings,
            started: SystemTime::now(),
            ytdlp,
            api,
            store,
            library,
            audio,
            repairer,
            reader,
            tasks,
            stats,
            refresh: Mutex::new(Refresh {
                number: 0,
                running: false,
                phase: "idle",
                last_started: None,
                last_finished: None,
                last_result: None,
                backoffs: 0,
                playlist_prefetch: Prefetch::default(),
            }),
            precache: Mutex::default(),
            dead: Mutex::default(),
            cleared,
        }))
    }

    /// Checks the login and makes sure that there are folders to show. Returns whether they
    /// were saved earlier, and so need a refresh.
    pub fn load(&self) -> Result<bool> {
        self.ytdlp.session()?;
        self.apply_triggers();
        if self.library.load_saved() {
            info!("Loaded {} saved folders", self.library.folders().len());
            return Ok(true);
        }
        if self.store.is_mine() {
            // From now on, everyone knows whose it is.
            self.store.take();
        }
        info!("Fetching your library for the first time");
        self.library.refresh_folders()?;
        Ok(false)
    }

    /// Starts the background work of a mount.
    pub fn start(self: &Arc<Self>, refresh_folders: bool) {
        // Not earlier: one that fails must not delete the library of the browser from before.
        let is_unsaved = self.check_browser();
        let is_unsaved = is_unsaved.inspect_err(|error| warn!("{error:#}"));
        let is_unsaved = is_unsaved.unwrap_or_default();
        self.spawn_refresh(refresh_folders || is_unsaved);
        let core = Arc::clone(self);
        self.tasks.spawn(Pool::Service, move || {
            while core.tasks.sleep(core.timing().trigger_poll) {
                if core.apply_triggers() {
                    core.spawn_refresh(true);
                }
            }
        });
        self.update_tools();
    }

    /// Keeps `yt-dlp` new in the background, unless someone else installed it and updates it.
    pub fn update_tools(self: &Arc<Self>) {
        if self.settings.tools.has(&self.settings.ytdlp) {
            let core = Arc::clone(self);
            self.tasks
                .spawn(Pool::Service, move || core.keep_tools_new());
        }
    }

    /// Loads the library, again with a new `yt-dlp` when our copy is old: it can be too old to
    /// log in, and only a mount updates it.
    pub fn load_or_update(&self) -> Result<bool> {
        let tools = &self.settings.tools;
        self.load().or_else(|error| {
            let is_ours = tools.has(&self.settings.ytdlp);
            if !is_ours || !tools.is_outdated(self.timing().tools_age) {
                return Err(error);
            }
            warn!("{error:#}. Trying again with a new yt-dlp");
            let wanted = || !self.tasks.stopping();
            if let Err(error) = tools.update(&wanted, &mut |line| info!("{line}")) {
                warn!("{error:#}");
            }
            self.load()
        })
    }

    /// YouTube changes often, and an old `yt-dlp` stops working.
    fn keep_tools_new(&self) {
        let tools = &self.settings.tools;
        loop {
            if tools.is_outdated(self.timing().tools_age) {
                let wanted = || !self.tasks.stopping();
                if let Err(error) = tools.update(&wanted, &mut |line| info!("{line}")) {
                    warn!("{error:#}");
                }
            }
            if !self.tasks.sleep(self.timing().tools_poll) {
                return;
            }
        }
    }

    /// Ends the background work and deletes the browser's cookies.
    pub fn stop(&self) {
        info!("Shutting down");
        self.ytdlp.close();
        if !self.tasks.stop(self.timing().shutdown) {
            warn!("Some background work did not end in time");
        }
    }

    pub fn timing(&self) -> &Timing {
        &self.settings.timing
    }

    // The folder tree. A `peek` function answers from memory or disk; it returns `None` when
    // the answer needs the network, and the function without the prefix then waits for it.

    fn peek_tracks(&self, folder: &Folder) -> Option<Result<Arc<Listing>, Errno>> {
        if let Some(listing) = self.library.peek_recent(&folder.path) {
            return Some(listing.map_err(|_| Errno::EIO));
        }
        // Liked songs can be thousands. They show up after the background refresh, so that
        // opening the folder never blocks a file manager.
        (folder.kind == Kind::LikedSongs).then(|| Ok(Arc::default()))
    }

    /// Fetches the tracks that `path` needs, if they are missing.
    fn ensure_tracks(&self, path: &str) {
        let folder = self.library.folder(path);
        if let Some(folder) = folder.or_else(|| self.library.folder(parent_and_name(path).0)) {
            // The caller looks again and sees the failure too.
            let _listing = self.library.listing(&folder);
        }
    }

    fn wait_for<T>(
        &self,
        path: &str,
        peek: impl Fn() -> Option<Result<T, Errno>>,
    ) -> Result<T, Errno> {
        peek()
            .or_else(|| {
                self.ensure_tracks(path);
                peek()
            })
            .unwrap_or(Err(Errno::EIO))
    }

    fn peek_track(&self, path: &str) -> Option<Result<(Arc<Listing>, Track), Errno>> {
        let (parent, name) = parent_and_name(path);
        let Some(folder) = self
            .library
            .folder(parent)
            .filter(|_| name.ends_with(".m4a"))
        else {
            return Some(Err(Errno::ENOENT));
        };
        let listing = match self.peek_tracks(&folder)? {
            Ok(listing) => listing,
            Err(error) => return Some(Err(error)),
        };
        let track = listing.track(name).filter(|track| self.is_playable(track));
        let track = track.cloned().ok_or(Errno::ENOENT);
        Some(track.map(|track| (listing, track)))
    }

    fn is_playable(&self, track: &Track) -> bool {
        self.library.unavailable(&track.id).is_none()
    }

    fn track_size(&self, track: &Track) -> u64 {
        let known = self.audio.size(&track.id, None);
        known.unwrap_or_else(|| estimated_size(track.duration_seconds))
    }

    pub fn peek_attributes(&self, path: &str) -> Option<Result<Attributes, Errno>> {
        let folder = |time| Attributes {
            is_folder: true,
            size: 4096,
            time,
        };
        if path == STATUS {
            return Some(Ok(Attributes {
                is_folder: false,
                size: self.status().len() as u64,
                time: SystemTime::now(),
            }));
        }
        if ["/", METADATA, PLAYLISTS, ALBUMS].contains(&path) {
            return Some(Ok(folder(self.started)));
        }
        if self.library.folder(path).is_some() {
            let listing = self.library.peek(path);
            return Some(Ok(folder(
                listing.map_or(self.started, |listing| listing.time()),
            )));
        }
        let track = self.peek_track(path)?;
        Some(track.map(|(listing, track)| Attributes {
            is_folder: false,
            size: self.track_size(&track),
            time: listing.time(),
        }))
    }

    pub fn attributes(&self, path: &str) -> Result<Attributes, Errno> {
        self.wait_for(path, || self.peek_attributes(path))
    }

    pub fn peek_entries(self: &Arc<Self>, path: &str) -> Option<Result<Vec<Entry>, Errno>> {
        let folder = |name: &str| Entry {
            name: name.to_owned(),
            is_folder: true,
        };
        let file = |name: &str| Entry {
            name: name.to_owned(),
            is_folder: false,
        };
        let kind = match path {
            "/" => {
                let names = ["playlists", "liked_songs", "albums", ".ytmusicfs"];
                return Some(Ok(names.map(folder).to_vec()));
            }
            METADATA => return Some(Ok(vec![file("status.json")])),
            PLAYLISTS => Kind::Playlist,
            ALBUMS => Kind::Album,
            _ => {
                let Some(folder) = self.library.folder(path) else {
                    return Some(Err(Errno::ENOENT));
                };
                let listing = self.peek_tracks(&folder)?;
                return Some(listing.map(|listing| {
                    self.schedule_precache(path, &listing);
                    let tracks = listing.tracks.iter();
                    let tracks = tracks.filter(|track| self.is_playable(track));
                    tracks.map(|track| file(&track.filename)).collect()
                }));
            }
        };
        let folders = self.library.folders().into_iter();
        let folders = folders.filter(|folder| folder.kind == kind);
        Some(Ok(folders.map(|found| folder(&found.name)).collect()))
    }

    pub fn entries(self: &Arc<Self>, path: &str) -> Result<Vec<Entry>, Errno> {
        self.wait_for(path, || self.peek_entries(path))
    }

    /// Opens a file. The number is its size, if that cannot change anymore.
    pub fn peek_open(&self, path: &str) -> Option<Result<(OpenFile, Option<u64>), Errno>> {
        if path == STATUS {
            return Some(Ok((OpenFile::Status(self.status()), None)));
        }
        let track = self.peek_track(path)?;
        Some(track.map(|(listing, track)| {
            let complete = self.audio.is_complete(&track.id);
            let size = self.track_size(&track);
            let handle = Handle::new(path, &track.id, size, listing.time());
            (OpenFile::Track(Box::new(handle)), complete.then_some(size))
        }))
    }

    pub fn open(&self, path: &str) -> Result<(OpenFile, Option<u64>), Errno> {
        self.wait_for(path, || self.peek_open(path))
    }

    /// Whether the size of an open file is more than a guess.
    pub fn knows_size(&self, file: &OpenFile) -> bool {
        match file {
            OpenFile::Status(_) => true,
            OpenFile::Track(handle) => self.reader.knows_size(handle),
        }
    }

    /// Notes that a Mac gets the size of an open file now.
    pub fn tell_size(&self, file: &OpenFile) {
        if let OpenFile::Track(handle) = file {
            self.reader.tell_size(handle);
        }
    }

    /// Waits for the size of an open file.
    pub fn learn_size(&self, file: &OpenFile) {
        if let OpenFile::Track(handle) = file {
            self.reader.learn_size(handle);
        }
    }

    /// Why an open file cannot be read, when something on this computer has to change first.
    pub fn problem<'a>(&self, file: &'a OpenFile) -> Option<&'a str> {
        match file {
            OpenFile::Status(_) => None,
            OpenFile::Track(handle) => handle.problem(),
        }
    }

    /// Opens a song that does not have to be in the library. `path` is where the library has it,
    /// so that another video can replace a dead one.
    pub fn open_song(&self, id: &str, path: &str, seconds: Option<u64>) -> OpenFile {
        let size = self.audio.size(id, None);
        let size = size.unwrap_or_else(|| estimated_size(seconds));
        let handle = Handle::new(path, id, size, SystemTime::now());
        OpenFile::Track(Box::new(handle))
    }

    /// Opens a video, which is not a file for anyone else.
    pub fn open_video(&self, id: String) -> Result<Video> {
        Video::open(id, Arc::clone(&self.ytdlp), Arc::clone(&self.audio))
    }

    /// Downloads a song that will be played soon. Returns whether it is on disk.
    pub fn download(&self, id: &str, path: &str) -> bool {
        self.reader.precache(id, path)
    }

    /// Looks whether the dead tracks of a folder play again, without waiting for the answers.
    /// Only one at a time, because songs that play need `yt-dlp` too.
    pub fn check_dead(self: &Arc<Self>, folder: &str) {
        let tracks = self.library.unavailable_in(folder);
        let mut dead = lock(&self.dead);
        for (id, path) in tracks {
            // It can be in several folders, and someone can look at them often.
            if dead.seen.insert(id.clone()) {
                dead.queue.push_back((path, id));
            }
        }
        if !dead.queue.is_empty() && !dead.running {
            dead.running = true;
            let core = Arc::clone(self);
            self.tasks.spawn(Pool::Repair, move || core.run_dead());
        }
    }

    fn run_dead(&self) {
        loop {
            let next = lock(&self.dead).next();
            let Some((path, id)) = next.filter(|_| !self.tasks.stopping()) else {
                return;
            };
            // Someone can have played it since.
            if self.library.unavailable(&id).is_some() {
                self.repairer.check(&id, Some(&path));
            }
        }
    }

    /// An open file goes on, even when its path is gone.
    pub fn open_attributes(&self, file: &OpenFile) -> Attributes {
        let (size, time) = match file {
            OpenFile::Status(data) => (data.len() as u64, SystemTime::now()),
            OpenFile::Track(handle) => (self.reader.size(handle), handle.time),
        };
        Attributes {
            is_folder: false,
            size,
            time,
        }
    }

    /// Always the first attempt, so this is where a read is counted.
    pub fn peek_read(
        &self,
        file: &OpenFile,
        offset: u64,
        size: usize,
    ) -> Option<Result<Vec<u8>, Errno>> {
        match file {
            OpenFile::Status(data) => {
                let start = usize::try_from(offset)
                    .unwrap_or(usize::MAX)
                    .min(data.len());
                let end = start.saturating_add(size).min(data.len());
                Some(Ok(data[start..end].to_vec()))
            }
            OpenFile::Track(handle) => {
                let started = Instant::now();
                self.stats.used(Operation::Read);
                let result = self.reader.try_read(handle, offset, size)?;
                self.stats.spent(Operation::Read, started.elapsed());
                Some(result)
            }
        }
    }

    pub fn read(&self, file: &OpenFile, offset: u64, size: usize) -> Result<Vec<u8>, Errno> {
        if let OpenFile::Track(handle) = file {
            let started = Instant::now();
            let result = self.reader.read(handle, offset, size);
            self.stats.spent(Operation::Read, started.elapsed());
            return result;
        }
        self.peek_read(file, offset, size)
            .unwrap_or(Err(Errno::EIO))
    }

    /// Closes a file without waiting. Returns whether it could.
    pub fn try_close(&self, file: &OpenFile) -> bool {
        match file {
            OpenFile::Status(_) => true,
            OpenFile::Track(handle) => self.reader.try_close(handle),
        }
    }

    pub fn close(&self, file: &OpenFile) {
        if let OpenFile::Track(handle) = file {
            self.reader.close(handle);
        }
    }

    fn status(&self) -> Vec<u8> {
        let (stats, timings) = self.stats.report();
        let precache = {
            let precache = lock(&self.precache);
            json!({"queue_depth": precache.queue.len(), "active": precache.running})
        };
        let status: Value = json!({
            "version": VERSION,
            "browser": self.settings.browser,
            "cache_dir": self.settings.cache_dir,
            "generated_at": unix_seconds(),
            "stats": stats,
            "timings": timings,
            "precache": precache,
            "refresh": lock(&self.refresh).clone(),
            "recent_handles": self.reader.recent_handles(),
        });
        format!("{status}\n").into_bytes()
    }

    /// Whether the mount was asked to forget the library and has not done it yet.
    pub fn will_be_cleared(&self) -> bool {
        let folder = &self.settings.cache_dir;
        let is_asked = |trigger: Trigger| folder.join(trigger.file_name()).exists();
        is_asked(Trigger::Clear) || is_asked(Trigger::Refresh)
    }

    /// Lets a mount read the database again, because this process changed it.
    pub fn tell_mount(&self) -> std::io::Result<()> {
        let trigger = self.settings.cache_dir.join(Trigger::Repair.file_name());
        write_atomically(&trigger, b"")
    }

    /// Whether this process can use what is saved. See [`Self::check_browser`].
    pub fn has_library(&self) -> bool {
        self.store.is_mine()
    }

    /// Forgets the library if it comes from another browser than the last time. Returns whether
    /// it did. A browser without a login does not get that far.
    pub fn check_browser(&self) -> Result<bool> {
        if !self.has_library() {
            self.ytdlp.session()?;
            // Later, nobody knows how large the songs on the disk should be.
            let folder = &self.settings.cache_dir;
            let store = Store::open(&folder.join("cache.db"))?;
            note_cut_off(folder, &Arc::new(store));
        }
        let has_changed = self.store.take();
        if has_changed {
            let browser = &self.settings.browser;
            info!("Forgot the library of another browser. This one is from {browser}");
            self.notice_clear();
        }
        Ok(has_changed)
    }

    /// The browser with the account.
    pub fn browser(&self) -> &str {
        &self.settings.browser
    }

    /// Forgets the library when a mount has deleted what was saved.
    pub fn notice_clear(&self) {
        let cleared = self.store.cleared();
        // Whoever asks at the same time waits.
        let mut known = lock(&self.cleared);
        if cleared != *known {
            self.audio.reload();
            self.library.reload();
            *known = cleared;
        }
    }

    /// Does what other commands asked for. Returns whether the library must be fetched again.
    fn apply_triggers(&self) -> bool {
        let asked = |trigger: Trigger| {
            std::fs::remove_file(self.settings.cache_dir.join(trigger.file_name())).is_ok()
        };
        if !self.will_be_cleared() {
            if !asked(Trigger::Repair) {
                return false;
            }
            info!("Applying repairs");
            let has_likes = || self.library.peek(LIKED_SONGS).is_some();
            let had_likes = has_likes();
            self.library.reload();
            // Another browser can have had the library meanwhile, and this like can be the first
            // one. Only a refresh fetches them, and their folder would stay empty.
            return !has_likes() && (had_likes || self.library.has_new_like());
        }
        // Whoever does not see the files anymore must not find anything.
        self.store.clear();
        // Before the rest, which keeps a request that arrives while we work on this one.
        let (clear, _) = (asked(Trigger::Clear), asked(Trigger::Refresh));
        if clear {
            self.audio.clear();
            // Again, because others can have looked at the audio until now.
            self.store.mark_cleared();
        }
        self.audio.reload();
        self.library.clear();
        info!(
            "Cleared the cache{}",
            if clear { "" } else { ", except audio" }
        );
        true
    }

    /// Starts a refresh, which ends an earlier one.
    fn spawn_refresh(self: &Arc<Self>, refresh_folders: bool) {
        let number = {
            let mut refresh = lock(&self.refresh);
            refresh.number += 1;
            refresh.number
        };
        let core = Arc::clone(self);
        self.tasks.spawn(Pool::Service, move || {
            if refresh_folders && let Err(error) = core.library.refresh_folders() {
                warn!("Failed to refresh the library: {error:#}");
            }
            if !core.refresh_when_idle(number) {
                core.set_refresh(number, |refresh| {
                    refresh.running = false;
                    refresh.phase = "idle";
                    refresh.last_result = Some("cancelled during shutdown".into());
                    refresh.playlist_prefetch.current = None;
                });
            }
        });
    }

    /// Changes the status of a refresh. Returns false when a later one has replaced it.
    fn set_refresh(&self, number: u64, change: impl FnOnce(&mut Refresh)) -> bool {
        let mut refresh = lock(&self.refresh);
        let current = refresh.number == number;
        if current {
            change(&mut refresh);
        }
        current
    }

    /// Fetches the large lists once the mount is quiet. Without saved liked songs, their folder
    /// is empty and looks broken, so those do not wait. Returns false when it has to end early.
    fn refresh_when_idle(&self, number: u64) -> bool {
        self.set_refresh(number, |refresh| {
            refresh.phase = "scheduled";
            refresh.last_result = Some("waiting for idle filesystem".into());
        });
        let (delay, idle) = if self.library.peek(LIKED_SONGS).is_some() {
            (self.timing().refresh_delay, self.timing().refresh_idle)
        } else {
            (Duration::ZERO, Duration::ZERO)
        };
        let start = Instant::now() + delay;
        if !self.wait_for_quiet(number, start, idle) {
            return false;
        }
        self.set_refresh(number, |refresh| {
            refresh.running = true;
            refresh.phase = "liked_songs";
            refresh.last_started = Some(unix_seconds());
            refresh.last_result = None;
        });
        let mut result = "ok".to_owned();
        if let Err(error) = self.library.refresh(&Folder::liked_songs()) {
            result = format!("failed: {error:#}");
        }
        if !self.repair(number, start) || !self.prefetch(number, start) {
            return false;
        }
        self.set_refresh(number, |refresh| {
            refresh.running = false;
            refresh.phase = "idle";
            refresh.last_finished = Some(unix_seconds());
            refresh.last_result = Some(result);
        })
    }

    /// Waits until `start`, and then until nobody uses the mount. Returns false when the
    /// refresh should end.
    fn wait_until_idle(&self, number: u64, start: Instant) -> bool {
        self.wait_for_quiet(number, start, self.timing().refresh_idle)
    }

    fn wait_for_quiet(&self, number: u64, start: Instant, idle: Duration) -> bool {
        loop {
            let started = Instant::now() >= start;
            let ready = started && self.stats.idle() >= idle;
            let current = self.set_refresh(number, |refresh| {
                if started && !ready {
                    refresh.backoffs += 1;
                    refresh.last_result = Some("backing off for filesystem activity".into());
                }
            });
            if !current || self.tasks.stopping() {
                return false;
            }
            if ready {
                return true;
            }
            self.tasks.sleep(self.timing().refresh_backoff);
        }
    }

    /// Looks for replacements of the dead tracks in every folder, and whether tracks that were
    /// replaced a long time ago play again.
    fn repair(&self, number: u64, start: Instant) -> bool {
        let folders = self.library.folders().into_iter();
        let dead = folders.flat_map(|folder| self.library.unavailable_in(&folder.path));
        let dead = dead.map(|(id, path)| (id, Some(path)));
        let replaced = self.library.old_replacements().into_iter();
        // Many folders can have a track that YouTube says nothing about.
        let mut unknown = HashSet::new();
        for (id, path) in dead.chain(replaced.map(|id| (id, None))) {
            if unknown.contains(&id) {
                continue;
            }
            if !self.wait_until_idle(number, start) {
                return false;
            }
            if !self.repairer.check(&id, path.as_deref()) {
                unknown.insert(id);
            }
        }
        true
    }

    /// Fetches the playlists and albums that were never opened.
    fn prefetch(&self, number: u64, start: Instant) -> bool {
        let mut folders = self.library.folders();
        folders.retain(|folder| folder.kind != Kind::LikedSongs);
        self.set_refresh(number, |refresh| {
            refresh.phase = "playlist_prefetch";
            refresh.playlist_prefetch = Prefetch {
                queued: folders.len(),
                ..Prefetch::default()
            };
        });
        for folder in folders {
            if !self.wait_until_idle(number, start) {
                return false;
            }
            if self.library.peek(&folder.path).is_some() {
                self.set_refresh(number, |refresh| refresh.playlist_prefetch.skipped += 1);
                continue;
            }
            self.set_refresh(number, |refresh| {
                refresh.playlist_prefetch.current = Some(folder.name.clone());
            });
            let fetched = self.library.listing(&folder).is_ok();
            self.set_refresh(number, |refresh| {
                let prefetch = &mut refresh.playlist_prefetch;
                prefetch.current = None;
                if fetched {
                    prefetch.completed += 1;
                } else {
                    prefetch.failed += 1;
                }
            });
        }
        true
    }

    /// Queues the first tracks of a folder someone looked at.
    fn schedule_precache(self: &Arc<Self>, path: &str, listing: &Listing) {
        let tracks = listing.tracks.iter();
        let tracks = tracks.filter(|track| self.is_playable(track));
        let mut precache = lock(&self.precache);
        for track in tracks.take(PRECACHE_PER_FOLDER) {
            let item = (format!("{path}/{}", track.filename), track.id.clone());
            if precache.queue.len() < PRECACHE_QUEUE
                && !self.audio.is_complete(&track.id)
                && !precache.queue.contains(&item)
            {
                precache.queue.push_back(item);
                self.stats.count("precache_queued");
            }
        }
        if !precache.queue.is_empty() && !precache.running {
            precache.running = true;
            let core = Arc::clone(self);
            self.tasks.spawn(Pool::Service, move || core.run_precache());
        }
    }

    fn run_precache(&self) {
        let timing = self.timing();
        loop {
            while is_within(self.stats.idle(), timing.precache_idle) {
                if !self.tasks.sleep(timing.precache_poll) {
                    return;
                }
            }
            let next = lock(&self.precache).next();
            let Some((path, id)) = next.filter(|_| !self.tasks.stopping()) else {
                return;
            };
            debug!("Caching {path} before it is played");
            self.stats.count("precache_started");
            self.stats.count(if self.reader.precache(&id, &path) {
                "precache_completed"
            } else {
                "precache_failed"
            });
        }
    }
}

fn estimated_size(seconds: Option<u64>) -> u64 {
    let seconds = seconds.unwrap_or(0);
    seconds.saturating_mul(BYTES_PER_SECOND).max(MIN_ESTIMATE)
}

/// The current time in whole seconds, for `status.json`.
fn unix_seconds() -> u64 {
    Duration::try_from_secs_f64(unix_now()).map_or(0, |time| time.as_secs())
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use crate::library::LIKED_SONGS;
    use crate::logging::tests::logged;
    use crate::store::tests::{DAY, age, forget_browser};
    use crate::tools;
    use fake_youtube::{Answer, YouTube, audio, eventually, search};
    use std::sync::mpsc::channel;
    use tempfile::TempDir;

    const LONG: Duration = Duration::from_secs(20);
    const NEVER: Duration = Duration::from_secs(1000);

    /// Background work starts at once, and nothing waits long.
    const GONE: &str = "ERROR: Video unavailable";

    pub fn quick() -> Timing {
        Timing {
            retry_delay: Duration::ZERO,
            folder_pause: NEVER,
            stream_patience: LONG,
            repair_patience: LONG,
            trigger_poll: Duration::from_millis(5),
            refresh_delay: Duration::ZERO,
            refresh_idle: Duration::ZERO,
            refresh_backoff: Duration::from_millis(5),
            precache_idle: Duration::ZERO,
            precache_poll: Duration::from_millis(5),
            shutdown: LONG,
            kernel_memory: Duration::ZERO,
            kernel_missing_memory: LONG,
            tools_poll: Duration::from_millis(5),
            tools_age: NEVER,
        }
    }

    pub struct Setup {
        pub youtube: YouTube,
        pub folder: TempDir,
        pub core: Arc<Core>,
    }

    impl Drop for Setup {
        /// Otherwise a download could put its folder back after it is deleted.
        fn drop(&mut self) {
            self.core.stop();
        }
    }

    fn open(youtube: &YouTube, folder: &TempDir, timing: Timing) -> Arc<Core> {
        open_with("brave", youtube, folder, timing)
    }

    fn open_with(browser: &str, youtube: &YouTube, folder: &TempDir, timing: Timing) -> Arc<Core> {
        Core::new(Settings {
            cache_dir: folder.path().to_owned(),
            browser: browser.into(),
            guard: None,
            origin: youtube.origin.clone(),
            ytdlp: youtube.ytdlp(),
            tools: Tools::new(folder.path(), &youtube.origin),
            timing,
        })
        .unwrap()
    }

    /// Starts with one playlist, one album and two liked songs.
    pub fn setup(timing: Timing) -> Setup {
        let youtube = YouTube::new();
        youtube.set_library(&[("PL1", "Mix")], &[("MPREb_1", "First")]);
        youtube.set_playlist(
            "PL1",
            &[("a1", "One", "Artist", 61), ("a2", "Two", "Artist", 100)],
        );
        let album = fake_youtube::album(&["Artist"], &[("b1", "Uno", "", 61)]);
        youtube.set_answers("MPREb_1", vec![Answer::Json(album)]);
        youtube.set_playlist("LM", &[("a1", "One", "Artist", 61)]);
        // Opening a folder downloads its tracks, and hides those that cannot be played.
        for id in ["a1", "a2", "b1"] {
            youtube.set_track(id, "141", &audio(5000, 1));
        }
        let folder = tempfile::tempdir().unwrap();
        let core = open(&youtube, &folder, timing);
        assert!(!core.load().unwrap());
        Setup {
            youtube,
            folder,
            core,
        }
    }

    impl Setup {
        pub fn trigger(&self, trigger: Trigger) {
            std::fs::write(self.folder.path().join(trigger.file_name()), "").unwrap();
        }

        /// Whether the song is on disk, whatever this process knows.
        pub fn has_file(&self, id: &str) -> bool {
            self.folder.path().join(format!("audio/{id}.m4a")).exists()
        }

        pub fn is_downloaded(&self, id: &str) -> bool {
            self.core.audio.is_complete(id)
        }

        /// Forgets everything that is saved.
        pub fn clear(&self) {
            self.trigger(Trigger::Clear);
            assert!(self.core.apply_triggers());
        }

        /// Does what the mount does with the same cache folder, in another process.
        pub fn act_as_mount(&self) {
            self.mount().act();
        }

        pub fn mount(&self) -> Arc<Core> {
            open(&self.youtube, &self.folder, quick())
        }

        /// Does what a mount of v0.2.0 does.
        pub fn act_as_old_mount(&self) {
            let database = rusqlite::Connection::open(self.folder.path().join("cache.db"));
            let deleted = database.unwrap().execute("DELETE FROM cache_entries", []);
            assert!(deleted.unwrap() > 0);
            std::fs::remove_dir_all(self.folder.path().join("audio")).unwrap();
        }

        /// Starts again with the login of another browser.
        pub fn restart_with(&mut self, browser: &str) {
            self.core.stop();
            self.core = open_with(browser, &self.youtube, &self.folder, quick());
        }

        /// Starts again some time later, with what is on disk.
        pub fn restart_after(&mut self, seconds: f64) {
            self.core.stop();
            crate::store::tests::age(&self.folder, seconds);
            self.core = open(&self.youtube, &self.folder, quick());
        }
    }

    impl Core {
        /// Does what other commands asked for, and ends.
        pub fn act(&self) {
            assert!(self.apply_triggers());
            self.stop();
        }

        /// Does what is left after another command changed the database.
        pub fn read_again(&self) {
            assert!(!self.apply_triggers());
        }

        pub fn closed_songs(&self) -> usize {
            self.reader.recent_handles().len()
        }
    }

    fn names(core: &Arc<Core>, path: &str) -> Vec<String> {
        let entries = core.entries(path).unwrap().into_iter();
        entries.map(|entry| entry.name).collect()
    }

    fn status(core: &Core) -> Value {
        serde_json::from_slice(&core.status()).unwrap()
    }

    #[test]
    fn the_top_folders_need_no_network() {
        let setup = setup(quick());
        let core = &setup.core;
        for (path, expected) in [
            (
                "/",
                ["playlists", "liked_songs", "albums", ".ytmusicfs"].as_slice(),
            ),
            ("/playlists", &["Mix"]),
            ("/albums", &["First"]),
        ] {
            let entries = core.peek_entries(path).unwrap().unwrap();
            assert!(entries.iter().all(|entry| entry.is_folder));
            assert_eq!(names(core, path), expected);
            let attributes = core.peek_attributes(path).unwrap().unwrap();
            let folder = Attributes {
                is_folder: true,
                size: 4096,
                time: core.started,
            };
            assert_eq!(attributes, folder);
        }
        let entry = Entry {
            name: "status.json".into(),
            is_folder: false,
        };
        assert_eq!(core.entries("/.ytmusicfs"), Ok(vec![entry]));
        assert!(core.attributes("/.ytmusicfs").unwrap().is_folder);
    }

    #[test]
    fn a_folder_of_tracks_is_fetched_when_it_is_opened() {
        let mut timing = quick();
        // A downloaded track would show its real size.
        timing.precache_idle = NEVER;
        let setup = setup(timing);
        let core = &setup.core;
        // The folder itself is known without its tracks.
        let attributes = core.peek_attributes("/playlists/Mix").unwrap().unwrap();
        assert_eq!(attributes.time, core.started);
        assert!(core.peek_entries("/playlists/Mix").is_none());
        assert_eq!(
            names(core, "/playlists/Mix"),
            ["Artist - One.m4a", "Artist - Two.m4a"]
        );
        assert!(core.peek_entries("/playlists/Mix").is_some());
        let attributes = core.attributes("/playlists/Mix").unwrap();
        assert!(attributes.is_folder && attributes.time > core.started);
        assert_eq!(names(core, "/albums/First"), ["Artist - Uno.m4a"]);
        let track = core.attributes("/playlists/Mix/Artist - Two.m4a").unwrap();
        assert_eq!(
            track,
            Attributes {
                is_folder: false,
                size: 100 * 34 * 1024,
                time: attributes.time,
            }
        );
    }

    #[test]
    fn a_track_can_be_used_before_its_folder_is_listed() {
        let setup = setup(quick());
        let data = audio(5000, 1);
        setup.youtube.set_track("a1", "141", &data);
        let path = "/playlists/Mix/Artist - One.m4a";
        assert!(setup.core.peek_attributes(path).is_none());
        assert!(setup.core.peek_open(path).is_none());
        let (file, final_size) = setup.core.open(path).unwrap();
        assert_eq!(final_size, None);
        assert!(setup.core.peek_read(&file, 0, 4096).is_none());
        assert_eq!(setup.core.read(&file, 0, 4096).unwrap(), data[..4096]);
        let rest = setup.core.peek_read(&file, 4096, 4096).unwrap();
        assert_eq!(rest.unwrap(), data[4096..]);
        assert_eq!(setup.core.attributes(path).unwrap().size, 5000);
        setup.core.close(&file);
        let status = status(&setup.core);
        assert_eq!(status["recent_handles"][0]["path"], path);
        assert!(status["stats"]["read_total_ms"].as_f64().unwrap() > 0.0);
        assert!(setup.core.reader.precache("a1", path));
        assert_eq!(setup.core.open(path).unwrap().1, Some(5000));
    }

    #[test]
    fn what_does_not_exist_is_missing() {
        let setup = setup(quick());
        let core = &setup.core;
        for path in [
            "/other",
            "/playlists/Other",
            "/playlists/Mix/Other.m4a",
            "/playlists/Mix/cover.jpg",
            "/playlists/Other/One.m4a",
            "/.ytmusicfs/other",
        ] {
            assert_eq!(core.attributes(path), Err(Errno::ENOENT), "{path}");
            assert_eq!(core.entries(path), Err(Errno::ENOENT), "{path}");
            assert_eq!(core.open(path).err(), Some(Errno::ENOENT), "{path}");
        }
        // Looking for cover art asks nobody.
        setup.core.library.reload();
        assert!(core.peek_attributes("/playlists/Mix/cover.jpg").is_some());
    }

    #[test]
    fn a_folder_that_failed_to_load_is_an_error_and_not_empty() {
        let setup = setup(quick());
        setup.youtube.set_ytdlp("PL1", &["ERROR: no".into()]);
        let core = &setup.core;
        for _ in 0..2 {
            assert_eq!(core.entries("/playlists/Mix"), Err(Errno::EIO));
            let track = core.attributes("/playlists/Mix/Artist - One.m4a");
            assert_eq!(track, Err(Errno::EIO));
        }
        assert_eq!(setup.youtube.calls_about("PL1"), 1);
        // The folder still shows up.
        assert!(core.attributes("/playlists/Mix").unwrap().is_folder);
    }

    #[test]
    fn an_answer_that_never_comes_is_an_error() {
        let setup = setup(quick());
        assert_eq!(setup.core.wait_for::<()>("/x", || None), Err(Errno::EIO));
    }

    #[test]
    fn liked_songs_never_block() {
        let setup = setup(quick());
        let core = &setup.core;
        assert_eq!(core.peek_entries(LIKED_SONGS), Some(Ok(Vec::new())));
        let path = "/liked_songs/Artist - One.m4a";
        assert_eq!(core.peek_attributes(path), Some(Err(Errno::ENOENT)));
        assert_eq!(setup.youtube.calls_about("LM"), 0);
        core.library
            .refresh(&core.library.folder(LIKED_SONGS).unwrap())
            .unwrap();
        assert_eq!(names(core, LIKED_SONGS), ["Artist - One.m4a"]);
    }

    #[test]
    fn dead_tracks_are_hidden() {
        let setup = setup(quick());
        let path = "/playlists/Mix/Artist - One.m4a";
        setup.core.open(path).unwrap();
        setup.core.library.mark_unavailable("a1", path, "gone");
        assert_eq!(names(&setup.core, "/playlists/Mix"), ["Artist - Two.m4a"]);
        assert_eq!(setup.core.attributes(path), Err(Errno::ENOENT));
        assert_eq!(setup.core.open(path).err(), Some(Errno::ENOENT));
    }

    #[test]
    fn estimates_are_never_too_small() {
        assert_eq!(estimated_size(None), MIN_ESTIMATE);
        assert_eq!(estimated_size(Some(1)), MIN_ESTIMATE);
        assert_eq!(estimated_size(Some(200)), 200 * 34 * 1024);
        assert_eq!(estimated_size(Some(u64::MAX)), u64::MAX);
    }

    #[test]
    fn yt_dlp_finds_our_copy_of_deno() {
        let youtube = YouTube::new();
        let folder = tempfile::tempdir().unwrap();
        fake_youtube::write_program(&youtube.ytdlp(), "echo \"ERROR: $PATH\" >&2; exit 1");
        let core = open(&youtube, &folder, quick());
        let error = format!("{:#}", core.load().unwrap_err());
        let ours = core.settings.tools.folder.display();
        assert!(error.contains(&format!("{ours}:")), "{error}");
    }

    #[test]
    fn a_mount_updates_our_copy_of_yt_dlp_only() {
        let youtube = YouTube::new();
        tools::tests::publish_both(&youtube);
        let folder = tempfile::tempdir().unwrap();
        let ours = Tools::new(folder.path(), &youtube.origin).folder;
        // The user's own one.
        let core = open(&youtube, &folder, quick());
        core.start(false);
        assert!(core.tasks.sleep(Duration::from_millis(50)));
        core.stop();
        assert!(!ours.exists());

        let start = || {
            let core = Core::new(Settings {
                ytdlp: ours.join("yt-dlp"),
                ..open(&youtube, &folder, quick()).settings.clone()
            });
            let core = core.unwrap();
            core.start(false);
            core
        };
        let core = start();
        eventually("the update", || ours.join("deno").exists());
        assert!(core.tasks.stop(LONG), "The updates did not end");
        assert!(ours.join("yt-dlp").exists() && ours.join("checked").exists());
        // It is new, so nobody asks again.
        let list = "/yt-dlp/yt-dlp/releases/latest/download/SHA2-256SUMS";
        assert_eq!(youtube.requests(list).len(), 1);
        let core = start();
        assert!(core.tasks.sleep(Duration::from_millis(50)));
        core.stop();
        assert_eq!(youtube.requests(list).len(), 1);

        // Without a network it tries again later.
        std::fs::remove_file(ours.join("checked")).unwrap();
        youtube.set_answers(list, Vec::new());
        let core = start();
        eventually("another try", || youtube.requests(list).len() > 2);
        core.stop();
        assert!(!ours.join("checked").exists());
    }

    #[test]
    fn status_json_tells_what_the_mount_does() {
        let setup = setup(quick());
        let core = &setup.core;
        let (file, final_size) = core.open(STATUS).unwrap();
        assert_eq!(final_size, None);
        // It was written for this reader, so nothing has to load.
        core.learn_size(&file);
        assert!(core.knows_size(&file));
        assert_eq!(core.problem(&file), None);
        let text = core.read(&file, 0, 1 << 20).unwrap();
        assert_eq!(text.last(), Some(&b'\n'));
        assert_eq!(core.read(&file, 5, 10).unwrap(), text[5..15]);
        assert_eq!(core.read(&file, 1 << 20, 10).unwrap(), b"");
        core.close(&file);
        let attributes = core.attributes(STATUS).unwrap();
        assert!(!attributes.is_folder);
        assert!(attributes.time > core.started);
        assert_eq!(attributes.size, core.status().len() as u64);
        let status: Value = serde_json::from_slice(&text).unwrap();
        assert_eq!(status["version"], VERSION);
        assert_eq!(status["browser"], "brave");
        assert_eq!(status["cache_dir"], json!(setup.folder.path()));
        let now = unix_now();
        let generated = status["generated_at"].as_f64().unwrap();
        assert!((now - 60.0..=now).contains(&generated));
        assert_eq!(status["stats"]["open"], 0);
        assert_eq!(status["timings"]["read_avg_ms"], 0.0);
        assert_eq!(
            status["precache"],
            json!({"queue_depth": 0, "active": false})
        );
        assert_eq!(status["recent_handles"], json!([]));
        assert_eq!(
            status["refresh"],
            json!({
                "running": false,
                "phase": "idle",
                "last_started": null,
                "last_finished": null,
                "last_result": null,
                "backoffs": 0,
                "playlist_prefetch": {
                    "queued": 0, "completed": 0, "skipped": 0, "failed": 0, "current": null,
                },
            })
        );
    }

    #[test]
    fn load_uses_the_saved_library() {
        let setup = setup(quick());
        let asked = setup.youtube.requests("FEmusic_liked_playlists").len();
        let core = open(&setup.youtube, &setup.folder, quick());
        assert!(core.load().unwrap());
        assert_eq!(names(&core, "/playlists"), ["Mix"]);
        assert_eq!(
            setup.youtube.requests("FEmusic_liked_playlists").len(),
            asked
        );
        // Nobody would notice a missing login until the first song.
        setup.youtube.set_cookies(None);
        assert!(open(&setup.youtube, &setup.folder, quick()).load().is_err());
    }

    #[test]
    fn load_needs_the_network_only_once() {
        let youtube = YouTube::new();
        youtube.set_answers("FEmusic_liked_playlists", vec![Answer::Nothing]);
        let folder = tempfile::tempdir().unwrap();
        let core = open(&youtube, &folder, quick());
        assert!(core.load().is_err());
        youtube.set_library(&[("PL1", "Mix")], &[]);
        assert!(!core.load().unwrap());
        std::fs::remove_file(folder.path().join("cache.db")).unwrap();
        std::fs::create_dir(folder.path().join("cache.db")).unwrap();
        let settings = core.settings.clone();
        let error = Core::new(settings).err().unwrap();
        assert!(error.to_string().starts_with("Failed to open /"));
    }

    #[test]
    fn the_background_refresh_fills_every_folder() {
        let setup = setup(quick());
        let core = &setup.core;
        core.library
            .listing(&core.library.folder("/albums/First").unwrap())
            .unwrap();
        core.start(false);
        eventually("the refresh", || {
            status(core)["refresh"]["last_finished"].is_u64()
        });
        let refresh = status(core)["refresh"].clone();
        assert_eq!(refresh["running"], false);
        assert_eq!(refresh["phase"], "idle");
        assert_eq!(refresh["last_result"], "ok");
        assert!(refresh["last_started"].as_u64() <= refresh["last_finished"].as_u64());
        assert_eq!(
            refresh["playlist_prefetch"],
            json!({"queued": 2, "completed": 1, "skipped": 1, "failed": 0, "current": null})
        );
        assert!(core.library.peek(LIKED_SONGS).is_some());
        assert!(core.library.peek("/playlists/Mix").is_some());
        // The folders were just fetched, so they were not fetched again.
        assert_eq!(setup.youtube.requests("FEmusic_liked_playlists").len(), 1);
        core.stop();
    }

    #[test]
    fn a_refresh_reports_failures_and_repairs_liked_songs() {
        let setup = setup(quick());
        let core = &setup.core;
        core.library
            .refresh(&core.library.folder(LIKED_SONGS).unwrap())
            .unwrap();
        core.library
            .mark_unavailable("a1", "/liked_songs/Artist - One.m4a", "gone");
        let results = search(&[("new", "One", "Artist", 61)]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        setup.youtube.set_track("new", "141", b"");
        setup.youtube.set_ytdlp("a1", &[GONE.into()]);
        setup.youtube.set_ytdlp("LM", &["ERROR: no".into()]);
        setup.youtube.set_ytdlp("PL1", &["ERROR: no".into()]);
        let refused = Answer::Error(400, String::new());
        setup
            .youtube
            .set_answers("FEmusic_liked_playlists", vec![refused]);
        core.start(true);
        eventually("the refresh", || {
            status(core)["refresh"]["last_finished"].is_u64()
        });
        let refresh = status(core)["refresh"].clone();
        assert_eq!(refresh["last_result"], "failed: no");
        assert_eq!(refresh["playlist_prefetch"]["failed"], 1);
        assert_eq!(refresh["playlist_prefetch"]["completed"], 1);
        assert_eq!(core.library.peek(LIKED_SONGS).unwrap().tracks[0].id, "new");
        assert_eq!(names(core, "/playlists"), ["Mix"]);
        core.stop();
    }

    #[test]
    fn a_mount_in_use_is_left_alone() {
        let mut timing = quick();
        timing.refresh_idle = NEVER;
        let setup = setup(timing);
        setup.core.library.listing(&Folder::liked_songs()).unwrap();
        setup.core.start(false);
        eventually("two pauses", || {
            status(&setup.core)["refresh"]["backoffs"].as_u64() > Some(1)
        });
        let refresh = status(&setup.core)["refresh"].clone();
        assert_eq!(refresh["phase"], "scheduled");
        assert_eq!(
            refresh["last_result"],
            "backing off for filesystem activity"
        );
        assert_eq!(setup.youtube.calls_about("LM"), 1);
        setup.core.stop();
        let refresh = status(&setup.core)["refresh"].clone();
        assert_eq!(refresh["phase"], "idle");
        assert_eq!(refresh["running"], false);
        assert_eq!(refresh["last_result"], "cancelled during shutdown");
    }

    #[test]
    fn a_refresh_waits_after_mounting() {
        let mut timing = quick();
        timing.refresh_delay = NEVER;
        let setup = setup(timing);
        setup.core.library.listing(&Folder::liked_songs()).unwrap();
        setup.core.start(false);
        eventually("the schedule", || {
            status(&setup.core)["refresh"]["last_result"] == "waiting for idle filesystem"
        });
        assert_eq!(status(&setup.core)["refresh"]["phase"], "scheduled");
        assert_eq!(status(&setup.core)["refresh"]["running"], false);
        let lines = logged(|| setup.core.stop());
        assert_eq!(lines, ["Shutting down"]);
        assert_eq!(setup.youtube.calls_about("LM"), 1);
    }

    #[test]
    fn stopping_does_not_wait_forever() {
        let mut timing = quick();
        timing.shutdown = Duration::ZERO;
        let setup = setup(timing);
        let (started, start) = channel();
        let (_end, ended) = channel::<()>();
        setup.core.tasks.spawn(Pool::Download, move || {
            started.send(()).unwrap();
            let _ended = ended.recv();
        });
        start.recv().unwrap();
        let lines = logged(|| setup.core.stop());
        let late = "Some background work did not end in time";
        assert_eq!(lines, ["Shutting down", late]);
    }

    #[test]
    fn stopping_ends_a_refresh_in_the_middle() {
        let setup = setup(quick());
        setup.youtube.set_ytdlp("LM", &["HANG".into()]);
        let library = &setup.core.library;
        library.mark_unavailable("a1", "/liked_songs/Artist - One.m4a", "gone");
        setup.core.start(false);
        eventually("the refresh", || setup.youtube.calls_about("LM") == 1);
        assert_eq!(status(&setup.core)["refresh"]["phase"], "liked_songs");
        assert_eq!(status(&setup.core)["refresh"]["running"], true);
        let start = Instant::now();
        setup.core.stop();
        assert!(start.elapsed() < LONG);
        assert_eq!(setup.youtube.calls_about("PL1"), 0);
        assert!(setup.youtube.requests("search").is_empty());
        assert_eq!(status(&setup.core)["refresh"]["phase"], "idle");
    }

    #[test]
    fn requests_from_other_commands_are_noticed() {
        let setup = setup(quick());
        let core = &setup.core;
        core.start(false);
        let finished = || status(core)["refresh"]["last_finished"].is_u64();
        eventually("the first refresh", finished);
        setup
            .youtube
            .set_library(&[("PL1", "Mix"), ("PL2", "New")], &[]);
        setup.youtube.set_playlist("PL2", &[]);
        setup
            .youtube
            .set_playlist("PL1", &[("a3", "Three", "Artist", 61)]);
        setup.youtube.set_track("a3", "141", &audio(5000, 1));
        setup.trigger(Trigger::Refresh);
        eventually("the new library", || {
            names(core, "/playlists") == ["Mix", "New"]
        });
        eventually("the new tracks", || {
            names(core, "/playlists/Mix") == ["Artist - Three.m4a"]
        });
        core.stop();
    }

    #[test]
    fn the_first_liked_songs_do_not_wait_for_a_quiet_mount() {
        let mut timing = quick();
        timing.refresh_delay = NEVER;
        timing.refresh_idle = NEVER;
        let setup = setup(timing);
        setup.core.start(false);
        eventually("the liked songs", || {
            names(&setup.core, LIKED_SONGS) == ["Artist - One.m4a"]
        });
        setup.core.stop();
    }

    #[test]
    fn a_request_does_not_wait_for_a_quiet_mount() {
        let mut timing = quick();
        timing.refresh_idle = NEVER;
        let setup = setup(timing);
        let core = &setup.core;
        core.library.listing(&Folder::liked_songs()).unwrap();
        core.start(false);
        setup.youtube.set_playlist("PL2", &[]);
        setup.youtube.set_track("a4", "141", b"");
        eventually("the first refresh", || {
            status(core)["refresh"]["backoffs"].as_u64() > Some(0)
        });
        assert_eq!(setup.youtube.calls_about("LM"), 1);
        // More requests than there are threads.
        for number in 0..8 {
            let name = format!("New {number}");
            setup
                .youtube
                .set_library(&[("PL1", "Mix"), ("PL2", &name)], &[]);
            let liked = format!("Song {number}");
            setup
                .youtube
                .set_playlist("LM", &[("a4", &liked, "Artist", 61)]);
            setup.trigger(Trigger::Refresh);
            eventually("the new library", || {
                names(core, "/playlists") == ["Mix", &name]
                    && names(core, "/liked_songs") == [format!("Artist - {liked}.m4a")]
            });
        }
        names(core, "/playlists/Mix");
        eventually("a download", || core.stats.get("precache_completed") >= 1);
        // The rest is less urgent.
        assert_eq!(status(core)["refresh"]["running"], true);
        assert_eq!(status(core)["refresh"]["last_finished"], Value::Null);
        core.stop();
    }

    #[test]
    fn dead_tracks_of_every_folder_are_replaced() {
        let mut timing = quick();
        timing.precache_idle = NEVER;
        let setup = setup(timing);
        let core = &setup.core;
        names(core, "/playlists/Mix");
        let song = |id: &str, title: &str| search(&[(id, title, "Artist", 61)]);
        let answers = vec![
            Answer::Json(song("b1", "One")),
            Answer::Json(song("b2", "Two")),
        ];
        setup.youtube.set_answers("search", answers);
        for id in ["b1", "b2"] {
            setup.youtube.set_track(id, "141", b"");
        }
        setup
            .youtube
            .set_playlist("LM", &[("a1", "One", "Artist", 61)]);
        for id in ["a1", "a2"] {
            setup.youtube.set_ytdlp(id, &[GONE.into()]);
            core.library
                .mark_unavailable(id, "/somewhere/else.m4a", "gone");
        }
        assert!(core.refresh_when_idle(0));
        assert_eq!(names(core, "/liked_songs"), ["Artist - One.m4a"]);
        assert_eq!(names(core, "/playlists/Mix").len(), 2);
        assert_eq!(setup.youtube.requests("search").len(), 2);
    }

    #[test]
    fn a_later_refresh_replaces_the_earlier_one() {
        let setup = setup(quick());
        let core = &setup.core;
        lock(&core.refresh).number = 2;
        assert!(!core.set_refresh(1, |refresh| refresh.running = true));
        assert!(!core.refresh_when_idle(1));
        assert_eq!(status(core)["refresh"]["running"], false);
        assert!(core.refresh_when_idle(2));
        assert_eq!(status(core)["refresh"]["last_result"], "ok");
        core.stop();
        assert!(!core.refresh_when_idle(2));
    }

    #[test]
    fn stopping_ends_a_wait_for_a_quiet_mount() {
        let mut timing = quick();
        timing.precache_idle = NEVER;
        let setup = setup(timing);
        names(&setup.core, "/playlists/Mix");
        eventually("the wait", || {
            status(&setup.core)["precache"]["active"] == true
        });
        // Without a stop, this waits until `precache_idle` is over.
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| setup.core.run_precache());
            setup.core.stop();
            waiting.join().unwrap();
        });
        assert_eq!(setup.core.stats.get("precache_started"), 0);
    }

    #[test]
    fn stopping_ends_repairs_and_prefetching() {
        let setup = setup(quick());
        let core = &setup.core;
        core.library.listing(&Folder::liked_songs()).unwrap();
        core.library
            .mark_unavailable("a1", "/liked_songs/Artist - One.m4a", "gone");
        core.tasks.stop(LONG);
        assert!(!core.refresh_when_idle(0));
        assert!(!core.repair(0, Instant::now()));
        assert!(!core.prefetch(0, Instant::now()));
        assert!(setup.youtube.requests("search").is_empty());
    }

    #[test]
    fn stopping_ends_a_repair_that_has_begun() {
        let setup = setup(quick());
        let library = &setup.core.library;
        let mix = library.folder("/playlists/Mix").unwrap();
        library.listing(&mix).unwrap();
        for id in ["a1", "a2"] {
            library.mark_unavailable(id, "/playlists/Mix/Artist - One.m4a", "gone");
            setup.youtube.set_ytdlp(id, &["HANG".into()]);
        }
        setup.core.start(false);
        eventually("the first check", || setup.youtube.calls_about("a1") == 1);
        // It must know before that check ends.
        assert!(!setup.core.tasks.stop(Duration::ZERO));
        setup.core.stop();
        assert_eq!(setup.youtube.calls_about("a2"), 0);
        let refresh = &status(&setup.core)["refresh"];
        assert_eq!(refresh["last_result"], "cancelled during shutdown");
        assert_eq!(refresh["playlist_prefetch"]["queued"], 0);
    }

    #[test]
    fn dead_tracks_are_checked_once() {
        let setup = setup(quick());
        let core = &setup.core;
        core.ensure_tracks("/playlists/Mix");
        for id in ["a1", "a2"] {
            core.library.mark_unavailable(id, "/x", "gone");
        }
        // YouTube says nothing about this one, for example because there is no network.
        setup.youtube.set_ytdlp("a1", &["ERROR: Offline".into()]);
        // As if a thread is at it already.
        lock(&core.dead).running = true;
        core.check_dead("/playlists/Mix");
        let first = lock(&core.dead).next().unwrap();
        assert_eq!(first.1, "a1");
        core.check_dead("/playlists/Mix");
        lock(&core.dead).queue.push_front(first);
        // Meanwhile, someone found out that this one plays.
        core.library.forget("a2");
        core.run_dead();
        let checked = |id| setup.youtube.calls_about(id);
        assert_eq!((checked("a1"), checked("a2")), (1, 0));
        // Someone who asks later gets another answer.
        core.check_dead("/playlists/Mix");
        eventually("the second check", || checked("a1") == 2);
    }

    #[test]
    fn a_clear_is_noticed_when_everything_is_deleted() {
        let setup = setup(quick());
        let audio = setup.folder.path().join("audio");
        std::fs::create_dir_all(&audio).unwrap();
        for number in 0..1000 {
            std::fs::write(audio.join(format!("n{number}.m4a")), "x").unwrap();
            std::fs::write(audio.join(format!("n{number}.status")), "complete:141").unwrap();
        }
        let window = open(&setup.youtube, &setup.folder, quick());
        let count = || (0..1000).filter(|number| window.audio.is_complete(&format!("n{number}")));
        assert_eq!(count().count(), 1000);
        std::thread::scope(|scope| {
            let cleared = scope.spawn(|| setup.clear());
            while !cleared.is_finished() {
                window.notice_clear();
            }
        });
        window.notice_clear();
        assert_eq!(count().count(), 0);
        window.stop();
    }

    /// A player can use another browser than a mount that runs.
    #[test]
    fn a_mount_keeps_what_it_knows_when_the_library_is_that_of_another_browser() {
        let setup = setup(quick());
        let mount = &setup.core;
        assert!(!mount.check_browser().unwrap());
        mount.library.refresh(&Folder::liked_songs()).unwrap();
        mount.library.mark_unavailable("a3", "/x", "gone");
        let known = || {
            let dead = mount.library.unavailable("a3").is_some();
            (names(mount, "/liked_songs"), dead)
        };
        assert_eq!(known(), (vec!["Artist - One.m4a".to_owned()], true));
        let player = open_with("firefox", &setup.youtube, &setup.folder, quick());
        assert!(player.check_browser().unwrap());
        player.tell_mount().unwrap();
        mount.read_again();
        assert_eq!(known(), (vec!["Artist - One.m4a".to_owned()], true));
        // Someone who wants new songs gets them.
        setup.trigger(Trigger::Refresh);
        assert!(mount.apply_triggers());
        assert_eq!(known(), (vec![], false));
        player.stop();
    }

    /// Someone chooses another browser and then the one from before.
    #[test]
    fn a_mount_fetches_what_is_not_saved_anymore() {
        let setup = setup(quick());
        let mount = &setup.core;
        mount.check_browser().unwrap();
        mount.library.refresh(&Folder::liked_songs()).unwrap();
        let players = ["firefox", "brave"].map(|browser| {
            let player = open_with(browser, &setup.youtube, &setup.folder, quick());
            assert!(player.check_browser().unwrap());
            player
        });
        players[1].tell_mount().unwrap();
        assert!(mount.apply_triggers());
        assert_eq!(names(mount, "/liked_songs"), Vec::<String>::new());
        // It is a new library, and nobody has to fetch it twice.
        players[1].tell_mount().unwrap();
        mount.read_again();
        players.iter().for_each(|player| player.stop());
    }

    /// Someone can have changed it on another device since.
    #[test]
    fn a_saved_library_is_fetched_again_after_the_start() {
        let setup = setup(quick());
        let mount = &setup.core;
        mount.check_browser().unwrap();
        mount.library.refresh_folders().unwrap();
        setup.youtube.set_library(&[("PL9", "Other")], &[]);
        assert!(!mount.check_browser().unwrap());
        mount.start(true);
        eventually("the other folders", || {
            names(mount, "/playlists") == ["Other"]
        });
        mount.stop();
    }

    /// A player is the first one that sees it.
    #[test]
    fn the_library_of_an_earlier_version_needs_no_network() {
        let setup = setup(quick());
        forget_browser(&setup.folder);
        setup.core.check_browser().unwrap();
        let playlists = "FEmusic_liked_playlists";
        setup.youtube.set_answers(playlists, vec![Answer::Nothing]);
        let mount = setup.mount();
        assert!(mount.load().unwrap());
        assert_eq!(names(&mount, "/playlists"), ["Mix"]);
    }

    fn new_like() -> crate::ytdlp::Entry {
        crate::ytdlp::Entry {
            id: "n1".into(),
            title: Some("New".into()),
            artist: Some("Artist".into()),
            duration: None,
        }
    }

    /// Until then, the account has none.
    #[test]
    fn the_first_like_shows_up_in_its_folder() {
        let setup = setup(quick());
        let mount = &setup.core;
        setup.youtube.set_playlist("LM", &[]);
        mount.start(false);
        eventually("the refresh", || {
            status(mount)["refresh"]["last_finished"].is_u64()
        });
        assert_eq!(names(mount, LIKED_SONGS), [""; 0]);
        let player = setup.mount();
        player.library.add_liked_song(&new_like());
        player.tell_mount().unwrap();
        eventually("the like", || {
            names(mount, LIKED_SONGS) == ["Artist - New.m4a"]
        });
        mount.stop();
    }

    /// YouTube needs a moment for its list.
    #[test]
    fn a_new_like_outlives_a_clear() {
        for trigger in [Trigger::Refresh, Trigger::Clear] {
            let setup = setup(quick());
            let library = &setup.core.library;
            library.listing(&Folder::liked_songs()).unwrap();
            setup.mount().library.add_liked_song(&new_like());
            setup.trigger(trigger);
            assert!(setup.core.apply_triggers());
            library.refresh_folders().unwrap();
            library.listing(&Folder::liked_songs()).unwrap();
            let names = names(&setup.core, LIKED_SONGS);
            assert_eq!(names, ["Artist - New.m4a", "Artist - One.m4a"]);
        }
    }

    /// Until then, a player can use it.
    #[test]
    fn only_a_mount_that_works_replaces_the_library_of_another_browser() {
        let setup = setup(quick());
        let player = &setup.core;
        player.check_browser().unwrap();
        player.library.refresh_folders().unwrap();
        setup.youtube.set_library(&[("PL9", "Other")], &[]);
        let mount = open_with("firefox", &setup.youtube, &setup.folder, quick());
        assert!(!mount.load().unwrap());
        assert_eq!(names(&mount, "/playlists"), ["Other"]);
        assert!(player.store.is_mine() && player.library.load_saved());
        assert_eq!(names(player, "/playlists"), ["Mix"]);
        mount.start(false);
        assert!(!player.store.is_mine() && mount.store.is_mine());
        // What it had to fetch before that is saved now.
        eventually("the folders", || {
            let later = open_with("firefox", &setup.youtube, &setup.folder, quick());
            let is_saved = later.library.load_saved();
            is_saved && names(&later, "/playlists") == ["Other"]
        });
        mount.stop();
    }

    /// The login can end after the mount has begun.
    #[test]
    fn a_mount_without_a_login_deletes_nothing() {
        let setup = setup(quick());
        let player = &setup.core;
        player.check_browser().unwrap();
        setup.youtube.set_cookies(None);
        let mount = open_with("firefox", &setup.youtube, &setup.folder, quick());
        mount.start(false);
        assert!(player.has_library() && !mount.has_library());
        assert_eq!(names(player, "/playlists"), ["Mix"]);
        mount.stop();
    }

    #[test]
    fn whoever_asks_during_a_clear_waits() {
        let setup = setup(quick());
        let core = &setup.core;
        setup.trigger(Trigger::Clear);
        setup.act_as_mount();
        std::thread::scope(|scope| {
            let paused = core.audio.pause();
            let asked = [(); 2].map(|()| scope.spawn(|| core.notice_clear()));
            std::thread::sleep(Duration::from_millis(200));
            assert!(asked.iter().all(|asked| !asked.is_finished()));
            drop(paused);
        });
    }

    #[test]
    fn a_clear_is_noticed_when_the_clock_was_wrong() {
        let setup = setup(quick());
        *lock(&setup.core.cleared) += 1000.;
        setup.core.library.mark_unavailable("a3", "/x", "gone");
        setup.core.store.delete("unavailable:a3");
        setup.core.notice_clear();
        assert!(setup.core.library.unavailable("a3").is_none());
    }

    #[test]
    fn triggers_differ_in_what_they_delete() {
        let setup = setup(quick());
        let core = &setup.core;
        let download = || {
            setup.youtube.set_track("a1", "141", &audio(5000, 1));
            assert!(
                core.reader
                    .precache("a1", "/playlists/Mix/Artist - One.m4a")
            );
            names(core, "/playlists/Mix");
            core.store.set("filesize:other", 5);
            core.audio.reload();
        };
        let left = || {
            let listing = core.library.peek("/playlists/Mix").is_some();
            let sizes = ["a1", "other"].map(|id| core.audio.size(id, None));
            (listing, core.audio.is_complete("a1"), sizes)
        };
        download();
        assert!(!core.apply_triggers());
        let everything = (true, true, [Some(5000), Some(5)]);
        assert_eq!(left(), everything);
        setup.trigger(Trigger::Repair);
        assert!(!core.apply_triggers());
        assert_eq!(left(), everything);
        setup.trigger(Trigger::Refresh);
        assert!(core.apply_triggers());
        assert_eq!(left(), (false, true, [Some(5000), None]));
        assert!(!core.apply_triggers());
        download();
        setup.trigger(Trigger::Clear);
        assert!(core.apply_triggers());
        assert_eq!(left(), (false, false, [None, None]));
    }

    #[test]
    fn tracks_are_cached_one_after_the_other() {
        let setup = setup(quick());
        let stats = &setup.core.stats;
        setup.youtube.hold_audio(Some(0));
        names(&setup.core, "/playlists/Mix");
        eventually("the first track", || stats.get("precache_started") == 1);
        names(&setup.core, "/albums/First");
        assert_eq!(stats.get("precache_queued"), 3);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(stats.get("precache_started"), 1);
        setup.youtube.hold_audio(None);
        eventually("the others", || stats.get("precache_completed") == 3);
        names(&setup.core, "/playlists/Mix");
        assert_eq!(stats.get("precache_queued"), 3);
    }

    #[test]
    fn a_dead_track_in_many_folders_is_asked_about_once_when_nobody_knows() {
        let setup = setup(quick());
        let library = &setup.core.library;
        for folder in library.folders() {
            library.listing(&folder).unwrap();
        }
        library.mark_unavailable("a1", "/playlists/Mix/Artist - One.m4a", "gone");
        let failures = |text: &str| {
            let logged = logged(|| assert!(setup.core.refresh_when_idle(0)));
            logged.iter().filter(|line| line.contains(text)).count()
        };
        setup.youtube.set_ytdlp("a1", &["ERROR: no".into()]);
        assert_eq!(failures("Failed to check /"), 1);
        assert_eq!(setup.youtube.calls_about("a1"), 1);
        // It is dead for sure now, but the search for another one fails.
        setup.youtube.set_ytdlp("a1", &[GONE.into()]);
        let no = Answer::Error(400, String::new());
        setup.youtube.set_answers("search", vec![no]);
        assert_eq!(failures("Failed to repair /"), 1);
        assert_eq!(setup.youtube.calls_about("a1"), 2);
        assert_eq!(setup.youtube.requests("search").len(), 1);
        assert!(library.unavailable("a1").is_some());
    }

    #[test]
    fn old_replacements_are_checked_again() {
        let setup = setup(quick());
        let library = &setup.core.library;
        let song = crate::api::Song {
            id: "a2".into(),
            title: "One".into(),
            artists: Vec::new(),
            duration: None,
        };
        library.replace_track("a1", &song);
        assert!(setup.core.refresh_when_idle(0));
        assert_eq!(library.replacement("a1"), Some(song));
        age(&setup.folder, 31.0 * DAY);
        assert!(setup.core.refresh_when_idle(0));
        assert_eq!(library.replacement("a1"), None);
    }

    #[test]
    fn a_track_that_plays_again_shows_up_again() {
        let setup = setup(quick());
        let core = &setup.core;
        names(core, "/playlists/Mix");
        core.library
            .mark_unavailable("a1", "/playlists/Mix/Artist - One.m4a", "gone");
        assert_eq!(names(core, "/playlists/Mix"), ["Artist - Two.m4a"]);
        assert!(core.refresh_when_idle(0));
        assert_eq!(names(core, "/playlists/Mix").len(), 2);
        assert!(setup.youtube.requests("search").is_empty());
    }

    #[test]
    fn a_repair_by_another_process_shows_up() {
        let setup = setup(quick());
        names(&setup.core, "/playlists/Mix");
        let other = open(&setup.youtube, &setup.folder, quick());
        other.library.mark_unavailable("a1", "/a1.m4a", "gone");
        setup.youtube.set_ytdlp("a1", &[GONE.into()]);
        setup.trigger(Trigger::Repair);
        setup.core.start(false);
        eventually("the repair", || {
            names(&setup.core, "/playlists/Mix") == ["Artist - Two.m4a"]
        });
        setup.core.stop();
    }

    #[test]
    fn opening_a_folder_downloads_its_first_tracks() {
        let setup = setup(quick());
        let ids: Vec<_> = (0..12).map(|number| format!("t{number}")).collect();
        let tracks: Vec<_> = ids
            .iter()
            .map(|id| (id.as_str(), id.as_str(), "A", 61))
            .collect();
        setup.youtube.set_playlist("PL1", &tracks);
        for id in &ids {
            setup.youtube.set_track(id, "141", &audio(5000, 1));
        }
        // The first one is dead, so there is one more.
        setup
            .core
            .library
            .mark_unavailable("t0", "/playlists/Mix/A - t0.m4a", "gone");
        setup.youtube.set_ytdlp("t3", &["ERROR: no".into()]);
        names(&setup.core, "/playlists/Mix");
        let stat = |name: &str| setup.core.stats.get(name);
        eventually("the downloads", || {
            stat("precache_completed") + stat("precache_failed") == 8
        });
        assert_eq!(stat("precache_queued"), 8);
        assert_eq!(stat("precache_started"), 8);
        assert_eq!(stat("precache_failed"), 1);
        let complete = ids.iter().filter(|id| setup.core.audio.is_complete(id));
        let complete: Vec<_> = complete.collect();
        assert_eq!(complete, ["t1", "t2", "t4", "t5", "t6", "t7", "t8"]);
        let idle = json!({"queue_depth": 0, "active": false});
        eventually("the end", || status(&setup.core)["precache"] == idle);
        // Next time only what is missing is queued.
        names(&setup.core, "/playlists/Mix");
        eventually("the end", || status(&setup.core)["precache"] == idle);
        assert_eq!(stat("precache_queued"), 9);
        setup.core.stop();
    }

    #[test]
    fn the_queue_waits_for_a_quiet_mount_and_has_a_limit() {
        let mut timing = quick();
        timing.precache_idle = NEVER;
        let setup = setup(timing);
        let queue = |path: &str, ids: std::ops::Range<usize>| {
            let tracks = ids.map(|number| Track {
                id: format!("t{number}"),
                filename: format!("{number}.m4a"),
                title: None,
                artist: None,
                duration_seconds: None,
            });
            let listing = Listing::new(tracks.collect(), 0.0, 0.0);
            setup.core.schedule_precache(path, &listing);
            status(&setup.core)["precache"]["queue_depth"]
                .as_u64()
                .unwrap()
        };
        assert_eq!(queue("/a", 0..3), 3);
        assert_eq!(queue("/a", 1..5), 5);
        assert_eq!(queue("/b", 0..3), 8);
        for number in 1..=10 {
            let depth = queue(&format!("/{number}"), 0..100);
            assert_eq!(depth, (8 + number * 8).min(64));
        }
        assert_eq!(status(&setup.core)["precache"]["active"], true);
        assert_eq!(setup.core.stats.get("precache_started"), 0);
        let start = Instant::now();
        setup.core.stop();
        assert!(start.elapsed() < LONG);
        assert_eq!(setup.core.stats.get("precache_started"), 0);
    }

    #[test]
    fn a_library_of_the_python_version_is_used_as_it_is() {
        let youtube = YouTube::new();
        let folder = tempfile::tempdir().unwrap();
        let database = rusqlite::Connection::open(folder.path().join("cache.db")).unwrap();
        let dump = include_str!("../tests/fixtures/python-cache.sql");
        database.execute_batch(dump).unwrap();
        drop(database);
        let mut timing = quick();
        timing.precache_idle = NEVER;
        let core = open(&youtube, &folder, timing);
        assert!(core.load().unwrap());
        // No answer of YouTube is needed for any of this.
        let peek = |path: &str| {
            let entries = core.peek_entries(path).unwrap().unwrap().into_iter();
            entries.map(|entry| entry.name).collect::<Vec<_>>()
        };
        let playlists = peek("/playlists");
        assert_eq!(playlists[..2], ["Road Trip", "Rock-Metal"]);
        let long = &playlists[2];
        assert!(long.starts_with("It's long long") && long.len() == 304);
        assert_eq!(peek("/albums"), ["First Album"]);
        assert_eq!(
            peek("/liked_songs"),
            ["Artist - One.m4a", "Artist - Two.m4a"]
        );
        assert_eq!(
            peek("/playlists/Road Trip"),
            ["Artist - Uno.m4a", "Artist - Dos- parte-.m4a"]
        );
        // The Python version only showed one of these.
        assert_eq!(
            peek(&format!("/playlists/{long}")),
            ["Artist - Same.m4a", "Artist - Same [cccccccccc2].m4a"]
        );
        assert!(core.peek_entries("/playlists/Rock-Metal").is_none());
        let dead = core.library.unavailable_in("/liked_songs");
        assert_eq!(dead[0].0, "aaaaaaaaaa3");
        assert!(core.library.has_no_replacement("aaaaaaaaaa3"));
        let track = core.attributes("/liked_songs/Artist - One.m4a").unwrap();
        assert_eq!(track.size, 200 * BYTES_PER_SECOND);
        core.stop();
    }
}
