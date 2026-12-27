//! Reading an open track, from disk when we can and from YouTube when we must.

use std::collections::VecDeque;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant, SystemTime};

use log::{info, warn};
use nix::errno::Errno;
use serde_json::{Value, json};

use crate::audio::{AudioCache, FetchError};
use crate::library::Library;
use crate::repair::Repairer;
use crate::stats::Stats;
use crate::streams::Streams;
use crate::tasks::{Pool, Tasks};
use crate::util::lock;
use crate::ytdlp::{Stream, StreamError};

/// Remote reads ask for more than the player did, and for more each time it reads on.
const FIRST_WINDOW: u64 = 256 * 1024;
const MAX_WINDOW: u64 = 2 * 1024 * 1024;
/// Two, because the kernel can send neighboring reads out of order.
const BUFFERS: usize = 2;
/// Someone who streamed this much is listening, so the whole track is worth keeping.
const DOWNLOAD_AFTER: u64 = 512 * 1024;
/// File managers and players look for tags at the end of a file.
const TAIL: u64 = 512 * 1024;
const MIN_TAIL_START: u64 = 1024 * 1024;
/// How long a track that failed is not tried again.
const FAILURE: Duration = Duration::from_secs(10);
/// A program that got a guess instead of the size reads the track at once, and must not get it
/// for so long.
const GUESS: Duration = Duration::from_secs(2);
const RECENT_HANDLES: usize = 100;
const RECORDED_RANGES: usize = 12;

struct Buffer {
    start: u64,
    data: Vec<u8>,
    at_end: bool,
}

impl Buffer {
    fn end(&self) -> u64 {
        self.start + self.data.len() as u64
    }

    fn read(&self, offset: u64, size: usize) -> Option<Vec<u8>> {
        let inside = self.start <= offset && offset <= self.end();
        let enough = self.at_end || offset + size as u64 <= self.end();
        if !inside || !enough {
            return None;
        }
        let rest = &self.data[usize::try_from(offset - self.start).ok()?..];
        Some(rest[..size.min(rest.len())].to_vec())
    }
}

/// The audio file that a handle reads.
#[derive(Clone, Default)]
struct Version {
    /// The format of the bytes this handle returned. Another one would not fit them.
    format: Option<String>,
    /// The size in this format, once it is known. Another handle can read the track in another
    /// one.
    size: Option<u64>,
}

struct State {
    file: Option<File>,
    stream: Option<Arc<Stream>>,
    /// Why this handle does not read, and until when.
    failure: Option<(Errno, Instant)>,
    /// Until when nobody gets the track, because someone got a guess instead of its size.
    guessed: Option<Instant>,
    /// YouTube has another file for the track now than the one that was read here. Whoever reads
    /// on would get the end of the new one.
    is_outdated: bool,
    buffers: VecDeque<Buffer>,
    window: u64,
    streamed: u64,
    downloading: bool,
    read_calls: u64,
    requested_bytes: u64,
    read_ranges: Vec<(u64, usize)>,
}

/// An open track.
pub struct Handle {
    path: String,
    id: String,
    /// The video to play instead, found while the track was open.
    replacement: Mutex<Option<String>>,
    estimated_size: u64,
    version: Mutex<Version>,
    /// The size that a Mac knows. It reads only as far as that.
    told: Mutex<Option<u64>>,
    /// What has to change on this computer before the track can be read.
    problem: OnceLock<String>,
    /// When its folder was fetched.
    pub time: SystemTime,
    opened: Instant,
    state: Mutex<State>,
}

pub struct Reader {
    audio: Arc<AudioCache>,
    streams: Arc<Streams>,
    library: Arc<Library>,
    repairer: Arc<Repairer>,
    tasks: Arc<Tasks>,
    stats: Arc<Stats>,
    /// How long a read waits for a replacement of a dead track.
    repair_patience: Duration,
    recent: Mutex<VecDeque<Value>>,
}

impl Handle {
    pub fn new(path: &str, id: &str, estimated_size: u64, time: SystemTime) -> Self {
        Self {
            path: path.to_owned(),
            id: id.to_owned(),
            replacement: Mutex::default(),
            estimated_size,
            version: Mutex::default(),
            told: Mutex::default(),
            problem: OnceLock::new(),
            time,
            opened: Instant::now(),
            state: Mutex::new(State {
                file: None,
                stream: None,
                failure: None,
                guessed: None,
                is_outdated: false,
                buffers: VecDeque::new(),
                window: 0,
                streamed: 0,
                downloading: false,
                read_calls: 0,
                requested_bytes: 0,
                read_ranges: Vec::new(),
            }),
        }
    }

    fn version(&self) -> Version {
        lock(&self.version).clone()
    }

    /// Notes what this handle reads. The first format and the first size stay.
    fn remember(&self, format: &str, size: Option<u64>) {
        let mut version = lock(&self.version);
        version.format.get_or_insert_with(|| format.to_owned());
        version.size = version.size.or(size);
    }

    fn id(&self) -> String {
        let replacement = lock(&self.replacement).clone();
        replacement.unwrap_or_else(|| self.id.clone())
    }

    pub fn problem(&self) -> Option<&str> {
        self.problem.get().map(String::as_str)
    }

    /// Forgets what this handle has read, because it is not the track anymore. Someone else can
    /// begin with the file that YouTube has now.
    fn outdate(&self, state: &mut State, error: Errno) -> Errno {
        *lock(&self.version) = Version::default();
        state.is_outdated = true;
        state.buffers.clear();
        state.downloading = false;
        error
    }
}

impl State {
    fn record(&mut self, offset: u64, size: usize) {
        self.read_calls += 1;
        self.requested_bytes += size as u64;
        if self.read_ranges.len() < RECORDED_RANGES {
            self.read_ranges.push((offset, size));
        }
    }

    /// Why nobody can read here now. On a Mac, all programs share one handle, so a track that
    /// failed has to work again without being closed.
    fn refusal(&self, offset: u64) -> Option<Errno> {
        let now = Instant::now();
        let failure = self.failure.filter(|(_, until)| now < *until);
        let is_guess = self.guessed.is_some_and(|until| now < until);
        let reads_on = self.is_outdated && offset > 0;
        let refused = (is_guess || reads_on).then_some(Errno::EIO);
        failure.map(|(error, _)| error).or(refused)
    }

    /// How much to ask for: more while the player reads on, less after it jumps.
    fn next_window(&mut self, offset: u64, size: usize) -> u64 {
        let reads_on = self.buffers.iter().any(|buffer| buffer.end() == offset);
        self.window = if reads_on {
            (self.window * 2).min(MAX_WINDOW)
        } else {
            FIRST_WINDOW
        };
        self.window.max(size as u64)
    }
}

impl Reader {
    pub fn new(
        audio: Arc<AudioCache>,
        streams: Arc<Streams>,
        library: Arc<Library>,
        repairer: Arc<Repairer>,
        tasks: Arc<Tasks>,
        stats: Arc<Stats>,
        repair_patience: Duration,
    ) -> Self {
        Self {
            audio,
            streams,
            library,
            repairer,
            tasks,
            stats,
            repair_patience,
            recent: Mutex::default(),
        }
    }

    /// The size of an open track. It never waits, not even for a read.
    pub fn size(&self, handle: &Handle) -> u64 {
        self.known_size(handle).unwrap_or(handle.estimated_size)
    }

    pub fn knows_size(&self, handle: &Handle) -> bool {
        self.known_size(handle).is_some()
    }

    fn known_size(&self, handle: &Handle) -> Option<u64> {
        let Version { format, size } = handle.version();
        size.or_else(|| self.audio.size(&handle.id(), format.as_deref()))
    }

    /// Notes that a Mac gets the size of an open track now. It asks again after a guess, so that
    /// one does not count.
    pub fn tell_size(&self, handle: &Handle) {
        if let Some(size) = self.known_size(handle) {
            *lock(&handle.told) = Some(size);
        }
    }

    /// Refuses to read a track that has another size than a Mac was told, for example because it
    /// is there in another format since then. Its end would be cut off without an error. This
    /// works again as soon as someone asks for the size, and every program does that first.
    fn check_size(&self, handle: &Handle, data: Vec<u8>) -> Result<Vec<u8>, Errno> {
        let told = *lock(&handle.told);
        let is_other = |told| self.known_size(handle).is_some_and(|size| size != told);
        if told.is_some_and(is_other) {
            warn!("{} has another size now", handle.path);
            return Err(Errno::EIO);
        }
        Ok(data)
    }

    /// Finds out the size of an open track. When nobody can, the handle does not read for some
    /// time: whoever believes a guess would cut the end of the track off, or add zeros to it.
    pub fn learn_size(&self, handle: &Handle) {
        let mut state = lock(&handle.state);
        if self.knows_size(handle) {
            return;
        }
        let failure = state.failure.map(|(_, until)| until);
        if failure.is_none_or(|until| until <= Instant::now()) {
            // The start can be on disk while nobody knows the size, so this asks for it again.
            let result = self.read_remote(handle, &mut state, 0, 1);
            if self.knows_size(handle) {
                return;
            }
            let error = result.err().unwrap_or(Errno::EIO);
            state.failure = Some((error, Instant::now() + FAILURE));
        }
        state.guessed = Some(Instant::now() + GUESS);
    }

    /// Reads without waiting for the network. `None` means that [`Self::read`] has to.
    pub fn try_read(
        &self,
        handle: &Handle,
        offset: u64,
        size: usize,
    ) -> Option<Result<Vec<u8>, Errno>> {
        let mut state = handle.state.try_lock().ok()?;
        let result = self.read_local(handle, &mut state, offset, size)?;
        state.record(offset, size);
        Some(result.and_then(|data| self.check_size(handle, data)))
    }

    pub fn read(&self, handle: &Handle, offset: u64, size: usize) -> Result<Vec<u8>, Errno> {
        let mut state = lock(&handle.state);
        state.record(offset, size);
        self.read_local(handle, &mut state, offset, size)
            .unwrap_or_else(|| self.read_remote(handle, &mut state, offset, size))
            .and_then(|data| self.check_size(handle, data))
    }

    fn read_local(
        &self,
        handle: &Handle,
        state: &mut State,
        offset: u64,
        size: usize,
    ) -> Option<Result<Vec<u8>, Errno>> {
        if let Some(error) = state.refusal(offset) {
            return Some(Err(error));
        }
        state.is_outdated = false;
        let id = handle.id();
        let known_size = self.known_size(handle);
        if known_size.is_some_and(|known| offset >= known) {
            return Some(Ok(Vec::new()));
        }
        let mut buffers = state.buffers.iter();
        if let Some(data) = buffers.find_map(|buffer| buffer.read(offset, size)) {
            self.stats.count("readahead_hits");
            return Some(Ok(data));
        }
        let ours = handle.version().format;
        if state.file.is_none()
            && let Some((file, format)) = self.audio.open(&id)
            && ours.as_ref().is_none_or(|ours| *ours == format)
        {
            state.file = Some(file);
            handle.remember(&format, self.audio.size(&id, Some(&format)));
        }
        if let Some(file) = &state.file {
            return Some(read_up_to(file, offset, size));
        }
        if let Some((data, format)) = self.audio.read(&id, ours.as_deref(), offset, size) {
            self.stats.count("range_cache_hits");
            handle.remember(&format, self.audio.size(&id, Some(&format)));
            return Some(Ok(data));
        }
        let file_size = known_size.unwrap_or(handle.estimated_size);
        // A Mac would add zeros up to the size it knows, and remember them.
        let is_told = lock(&handle.told).is_some();
        let unused = ours.is_none() && !is_told && !self.audio.is_downloading(&id);
        if unused && offset >= MIN_TAIL_START && offset + TAIL >= file_size {
            // Not worth finding a stream for a track nobody is playing yet.
            self.stats.count("probe_eof_skips");
            return Some(Ok(Vec::new()));
        }
        None
    }

    fn read_remote(
        &self,
        handle: &Handle,
        state: &mut State,
        offset: u64,
        size: usize,
    ) -> Result<Vec<u8>, Errno> {
        let window = state.next_window(offset, size);
        let mut stream = self.stream(handle, state)?;
        let mut result = self.audio.fetch(&handle.id(), &stream, offset, window);
        if result == Err(FetchError::Expired) {
            self.streams.forget(&handle.id());
            state.stream = None;
            stream = self.stream(handle, state)?;
            result = self.audio.fetch(&handle.id(), &stream, offset, window);
        }
        let (data, total) = result.map_err(|error| {
            warn!("Failed to read {}: {error}", handle.path);
            Errno::EIO
        })?;
        handle.remember(&stream.format, total);
        let answer = data[..size.min(data.len())].to_vec();
        state.streamed += data.len() as u64;
        self.audio.keep(&handle.id(), &stream.format, offset, &data);
        state.buffers.truncate(BUFFERS - 1);
        state.buffers.push_front(Buffer {
            start: offset,
            at_end: total == Some(offset + data.len() as u64),
            data,
        });
        if state.streamed >= DOWNLOAD_AFTER && !state.downloading {
            state.downloading = true;
            self.download_in_background(&handle.id(), stream);
        }
        Ok(answer)
    }

    /// The stream of a handle. A failure stays for some time.
    fn stream(&self, handle: &Handle, state: &mut State) -> Result<Arc<Stream>, Errno> {
        if let Some(stream) = &state.stream {
            return Ok(Arc::clone(stream));
        }
        let found = self.find_stream(handle, state);
        let error = found.as_ref().err().copied();
        state.failure = error.map(|error| (error, Instant::now() + FAILURE));
        state.stream = found.as_ref().ok().cloned();
        found
    }

    fn find_stream(&self, handle: &Handle, state: &mut State) -> Result<Arc<Stream>, Errno> {
        let path = &handle.path;
        let ours = handle.version().format;
        if ours.is_none()
            && let Some(song) = self.library.replacement(&handle.id())
        {
            // Found since this handle was opened.
            *lock(&handle.replacement) = Some(song.id);
        }
        let mut id = handle.id();
        if self.library.unavailable(&id).is_some() {
            self.stats.count("unavailable_cache_hits");
            return Err(Errno::ENOENT);
        }
        let mut stream = self.streams.get(&id);
        if let Err(StreamError::Unavailable(reason)) = &stream {
            self.library.mark_unavailable(&id, path, reason);
            let Some(new) = self.replace(&id, path) else {
                return Err(Errno::ENOENT);
            };
            info!("Playing {new} instead of {id} for {path}");
            *lock(&handle.replacement) = Some(new.clone());
            if ours.is_some() {
                return Err(handle.outdate(state, Errno::ENOENT));
            }
            id = new;
            stream = self.streams.get(&id);
        }
        let stream = stream.map_err(|error| {
            if let StreamError::Here(problem) = error {
                // The first one stays, and there is only one.
                let _known = handle.problem.set(problem);
            }
            Errno::EIO
        })?;
        let new = &stream.format;
        self.audio.keep_format(&id, new);
        if let Some(old) = ours.filter(|old| old != new) {
            warn!("{path} is cached in format {old} and streams in {new}; starting over");
            return Err(handle.outdate(state, Errno::EIO));
        }
        handle.remember(new, None);
        Ok(stream)
    }

    /// Looks for another video of a dead track. The search goes on after we stop waiting.
    fn replace(&self, id: &str, path: &str) -> Option<String> {
        let (sender, receiver) = mpsc::channel();
        let repairer = Arc::clone(&self.repairer);
        let (id, path) = (id.to_owned(), path.to_owned());
        self.tasks.spawn(Pool::Repair, move || {
            // Fails when nobody waits anymore.
            let _sent = sender.send(repairer.repair_track(&id, &path));
        });
        receiver.recv_timeout(self.repair_patience).ok().flatten()
    }

    fn download_in_background(&self, id: &str, stream: Arc<Stream>) {
        let (audio, streams) = (Arc::clone(&self.audio), Arc::clone(&self.streams));
        let id = id.to_owned();
        self.stats.count("background_downloads");
        self.tasks.spawn(Pool::Download, move || {
            let _finished = download(&audio, &streams, &id, &stream);
        });
    }

    /// Downloads a track that will probably be played soon. Returns whether it is on disk.
    pub fn precache(&self, id: &str, path: &str) -> bool {
        if self.audio.is_complete(id) {
            return true;
        }
        if self.library.unavailable(id).is_some() {
            return false;
        }
        match self.streams.get(id) {
            Ok(stream) => download(&self.audio, &self.streams, id, &stream),
            Err(StreamError::Unavailable(reason)) => {
                self.library.mark_unavailable(id, path, &reason);
                // Nobody sees the track now, so nobody else can ask for a replacement.
                self.repairer.repair_track(id, path);
                false
            }
            Err(_) => false,
        }
    }

    /// Closes a handle without waiting. Returns whether it could: someone else can still ask for
    /// the size of the track.
    pub fn try_close(&self, handle: &Handle) -> bool {
        let state = handle.state.try_lock();
        state.map(|state| self.report(handle, &state)).is_ok()
    }

    pub fn close(&self, handle: &Handle) {
        self.report(handle, &lock(&handle.state));
    }

    /// Records how a handle was used, for `status.json`.
    fn report(&self, handle: &Handle, state: &State) {
        let mut recent = lock(&self.recent);
        recent.truncate(RECENT_HANDLES - 1);
        recent.push_front(json!({
            "path": handle.path,
            "video_id": handle.id(),
            "read_calls": state.read_calls,
            "requested_bytes": state.requested_bytes,
            "read_ranges": state.read_ranges,
            "bytes_read": state.streamed,
            "stream_extracted": state.stream.is_some(),
            "format_id": handle.version().format,
            "cache_started": state.downloading,
            "open_ms": u64::try_from(handle.opened.elapsed().as_millis()).unwrap_or(u64::MAX),
        }));
    }

    /// Recently closed handles, newest last.
    pub fn recent_handles(&self) -> Vec<Value> {
        lock(&self.recent).iter().rev().cloned().collect()
    }
}

fn download(audio: &AudioCache, streams: &Streams, id: &str, stream: &Stream) -> bool {
    let result = audio.download(id, stream);
    if result == Err(FetchError::Expired) {
        streams.forget(id);
    }
    result
        .inspect_err(|error| warn!("Failed to download {id}: {error}"))
        .is_ok()
}

/// Reads until `size` bytes or the end of the file.
fn read_up_to(file: &File, offset: u64, size: usize) -> Result<Vec<u8>, Errno> {
    let mut data = vec![0; size];
    let mut filled = 0;
    while filled < size {
        match file.read_at(&mut data[filled..], offset + filled as u64) {
            Ok(0) => break,
            Ok(count) => filled += count,
            Err(error) => {
                warn!("Failed to read cached audio: {error}");
                return Err(Errno::EIO);
            }
        }
    }
    data.truncate(filled);
    Ok(data)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::api::Api;
    use crate::library::LIKED_SONGS;
    use crate::store::Store;
    use crate::ytdlp::YtDlp;
    use fake_youtube::{Answer, YouTube, audio, eventually, search};
    use std::time::UNIX_EPOCH;
    use tempfile::TempDir;

    const LONG: Duration = Duration::from_secs(20);
    const PATH: &str = "/liked_songs/Artist - One.m4a";
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * 1024;

    struct Setup {
        youtube: YouTube,
        reader: Reader,
        ytdlp: Arc<YtDlp>,
        folder: TempDir,
    }

    impl Drop for Setup {
        /// Otherwise a download could put its folder back after it is deleted.
        fn drop(&mut self) {
            self.ytdlp.close();
            self.reader.tasks.stop(LONG);
        }
    }

    fn setup() -> Setup {
        let youtube = YouTube::new();
        let folder = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&folder.path().join("cache.db")).unwrap());
        let ytdlp = Arc::new(YtDlp::new(youtube.ytdlp(), "brave").unwrap());
        let api = Api::new(&youtube.origin, Arc::clone(&ytdlp), Duration::ZERO);
        let api = Arc::new(api);
        let (tasks, stats) = (Arc::<Tasks>::default(), Arc::<Stats>::default());
        let library = Library::new(
            Arc::clone(&store),
            Arc::clone(&api),
            Arc::clone(&ytdlp),
            Duration::ZERO,
        );
        let library = Arc::new(library);
        let audio = AudioCache::new(
            folder.path().to_owned(),
            store,
            Arc::clone(&tasks),
            Arc::clone(&stats),
            Duration::ZERO,
        );
        let streams = Streams::new(
            Arc::clone(&ytdlp),
            Arc::clone(&tasks),
            Arc::clone(&stats),
            LONG,
        );
        let streams = Arc::new(streams);
        let repairer = Repairer::new(api, Arc::clone(&library), Arc::clone(&streams));
        let audio = Arc::new(audio);
        let repairer = Arc::new(repairer);
        let reader = Reader::new(audio, streams, library, repairer, tasks, stats, LONG);
        Setup {
            youtube,
            reader,
            ytdlp,
            folder,
        }
    }

    impl Setup {
        fn open(&self) -> Handle {
            Handle::new(PATH, "a", 100 * MIB, SystemTime::now())
        }

        fn ranges(&self, id: &str) -> Vec<(u64, u64)> {
            let requests = self.youtube.requests(&format!("/audio/{id}")).into_iter();
            requests
                .map(|request| {
                    let range = request.headers["range"].strip_prefix("bytes=").unwrap();
                    let (start, end) = range.split_once('-').unwrap();
                    let start = start.parse().unwrap();
                    (start, end.parse::<u64>().unwrap() + 1 - start)
                })
                .collect()
        }

        fn wait_for_download(&self, id: &str) {
            eventually("the download", || self.reader.audio.is_complete(id));
        }
    }

    fn part(data: &[u8], offset: u64, size: usize) -> &[u8] {
        let offset = usize::try_from(offset).unwrap();
        &data[offset..offset + size]
    }

    #[test]
    fn reading_on_asks_for_more_each_time() {
        let setup = setup();
        let data = audio(5_000_000, 1);
        // The background download would answer some reads.
        setup.youtube.set_track("a", "141", &data);
        let handle = setup.open();
        lock(&handle.state).downloading = true;
        let mut offset = 0;
        let size = 128 * 1024;
        while offset + (size as u64) < data.len() as u64 {
            let read = setup.reader.read(&handle, offset, size).unwrap();
            assert!(read == part(&data, offset, size));
            offset += size as u64;
        }
        let rest = setup.reader.read(&handle, offset, size).unwrap();
        assert!(rest == data[usize::try_from(offset).unwrap()..]);
        let end = setup.reader.read(&handle, data.len() as u64, size);
        assert_eq!(end, Ok(Vec::new()));
        let windows = [
            (0, 256 * KIB),
            (256 * KIB, 512 * KIB),
            (768 * KIB, MIB),
            (1792 * KIB, 2 * MIB),
            (3840 * KIB, 2 * MIB),
        ];
        assert_eq!(setup.ranges("a"), windows);
        assert_eq!(setup.youtube.calls_about("a"), 1);
        // The other reads, and the last one too, needed nothing else.
        assert_eq!(setup.reader.stats.get("readahead_hits"), 39 - 5);
        assert_eq!(setup.reader.stats.get("range_cache_hits"), 0);
        // Another handle reads the same bytes from disk.
        let again = setup.open();
        let read = setup.reader.try_read(&again, 300 * KIB, size).unwrap();
        assert!(read.unwrap() == part(&data, 300 * KIB, size));
        assert_eq!(setup.ranges("a").len(), 5);
    }

    #[test]
    fn neighboring_reads_may_come_out_of_order() {
        let setup = setup();
        let data = audio(5_000_000, 1);
        setup.youtube.set_track("a", "141", &data);
        let handle = setup.open();
        lock(&handle.state).downloading = true;
        for offset in [0, 256 * KIB, 128 * KIB, 384 * KIB, 100 * KIB] {
            let read = setup.reader.read(&handle, offset, 4096).unwrap();
            assert!(read == part(&data, offset, 4096));
        }
        assert_eq!(setup.ranges("a").len(), 2);
        assert_eq!(setup.reader.stats.get("readahead_hits"), 3);
        // A jump starts with a small request again.
        setup.reader.read(&handle, 3 * MIB, 4096).unwrap();
        assert_eq!(setup.ranges("a")[2], (3 * MIB, FIRST_WINDOW));
        assert_eq!(lock(&handle.state).buffers.len(), BUFFERS);
    }

    #[test]
    fn a_large_read_is_answered_in_full() {
        let setup = setup();
        let data = audio(5_000_000, 1);
        setup.youtube.set_track("a", "141", &data);
        let size = 1024 * 1024;
        let read = setup.reader.read(&setup.open(), 0, size).unwrap();
        assert!(read == part(&data, 0, size));
        assert_eq!(setup.ranges("a")[0], (0, MIB));
    }

    #[test]
    fn listening_downloads_the_track() {
        let setup = setup();
        let data = audio(3_000_000, 1);
        setup.youtube.set_track("a", "141", &data);
        let handle = setup.open();
        setup.reader.read(&handle, 0, 4096).unwrap();
        assert!(!lock(&handle.state).downloading);
        setup.reader.read(&handle, 256 * KIB, 4096).unwrap();
        assert!(lock(&handle.state).downloading);
        setup.wait_for_download("a");
        let asked = setup.ranges("a").len();
        // The open handle and new ones use the file.
        for handle in [handle, setup.open()] {
            let read = setup.reader.try_read(&handle, 2_000_000, 4096).unwrap();
            assert!(read.unwrap() == part(&data, 2_000_000, 4096));
            let end = setup.reader.try_read(&handle, 2_999_000, 4096).unwrap();
            assert!(end.unwrap() == data[2_999_000..]);
        }
        assert_eq!(setup.ranges("a").len(), asked);
        assert_eq!(setup.reader.stats.get("background_downloads"), 1);
    }

    #[test]
    fn each_handle_has_the_size_of_its_own_format() {
        let setup = setup();
        let (large, small) = (audio(3_000_000, 1), audio(1_500_000, 2));
        setup.youtube.set_track("a", "141", &large);
        let handle = Handle::new(PATH, "a", 1000, UNIX_EPOCH);
        assert_eq!(setup.reader.size(&handle), 1000);
        setup.reader.read(&handle, 0, 4096).unwrap();
        assert_eq!(setup.reader.size(&handle), 3_000_000);

        // Someone downloads it in another format.
        setup.youtube.set_track("a", "140", &small);
        setup.reader.streams.forget("a");
        setup.reader.audio.keep_format("a", "140");
        assert!(setup.reader.precache("a", PATH));
        setup.youtube.set_track("a", "141", &large);
        assert_eq!(setup.reader.size(&handle), 3_000_000);
        let read = setup.reader.read(&handle, 2_000_000, 4096).unwrap();
        assert!(read == part(&large, 2_000_000, 4096));
        assert_eq!(setup.reader.read(&handle, 3_000_000, 4096), Ok(Vec::new()));

        let other = Handle::new(PATH, "a", 1000, UNIX_EPOCH);
        assert_eq!(setup.reader.size(&other), 1_500_000);
        let read = setup.reader.read(&other, 1_499_000, 4096).unwrap();
        assert!(read == small[1_499_000..]);
        assert_eq!(setup.reader.size(&other), 1_500_000);
        assert_eq!(setup.reader.read(&other, 1_500_000, 4096), Ok(Vec::new()));
    }

    #[test]
    fn pieces_have_the_size_that_was_known_when_they_were_found() {
        let setup = setup();
        let audio = &setup.reader.audio;
        audio.keep("a", "141", 0, b"abcdef");
        let sized = Handle::new(PATH, "a", 1000, UNIX_EPOCH);
        let unsized_one = Handle::new(PATH, "a", 1000, UNIX_EPOCH);
        assert_eq!(
            setup.reader.try_read(&unsized_one, 0, 3),
            Some(Ok(b"abc".to_vec()))
        );
        audio.set_size("a", "141", 6);
        assert_eq!(
            setup.reader.try_read(&sized, 0, 3),
            Some(Ok(b"abc".to_vec()))
        );
        audio.set_size("a", "140", 3);
        assert_eq!(
            setup.reader.try_read(&sized, 3, 3),
            Some(Ok(b"def".to_vec()))
        );
        assert_eq!(setup.reader.try_read(&sized, 6, 3), Some(Ok(Vec::new())));
        // This one has to ask where the end is.
        assert_eq!(setup.reader.try_read(&unsized_one, 6, 3), None);
    }

    #[test]
    fn a_track_replaced_since_it_was_opened_plays_the_replacement() {
        let setup = setup();
        let handle = Handle::new(PATH, "a", 1000, UNIX_EPOCH);
        setup.youtube.set_track("new", "141", b"music");
        let song = search_song("new");
        setup.reader.library.replace_track("a", &song);
        assert_eq!(setup.reader.read(&handle, 0, 5).unwrap(), b"music");
        assert_eq!(setup.youtube.calls_about("a"), 0);
        assert!(setup.youtube.requests("search").is_empty());
        // Not in the middle of what it reads already.
        setup.youtube.set_track("b", "141", b"music");
        let handle = Handle::new(PATH, "b", 1000, UNIX_EPOCH);
        setup.reader.audio.keep("b", "141", 0, b"mu");
        assert_eq!(setup.reader.read(&handle, 0, 2).unwrap(), b"mu");
        setup.reader.library.replace_track("b", &song);
        assert_eq!(setup.reader.read(&handle, 2, 3).unwrap(), b"sic");
        assert_eq!(setup.youtube.calls_about("b"), 1);
    }

    #[test]
    fn a_dead_track_is_replaced_before_anyone_opens_it() {
        let setup = setup();
        let found = vec![Answer::Json(search(&[("new", "One", "Artist", 61)]))];
        setup.youtube.set_answers("search", found);
        setup.youtube.set_track("new", "141", b"music");
        assert!(!setup.reader.precache("a", PATH));
        let library = &setup.reader.library;
        assert_eq!(library.replacement("a").unwrap().id, "new");
        assert!(library.unavailable("a").is_none());
    }

    fn search_song(id: &str) -> crate::api::Song {
        crate::api::Song {
            id: id.into(),
            title: "One".into(),
            artists: vec!["Artist".into()],
            duration: None,
        }
    }

    #[test]
    fn the_end_of_a_track_in_use_is_not_a_probe() {
        let setup = setup();
        let data = audio(3_000_000, 1);
        setup.youtube.set_track("a", "141", &data);
        // The start was cached earlier, so this handle has no stream.
        setup.reader.audio.keep("a", "141", 0, &data[..2_700_000]);
        let handle = Handle::new(PATH, "a", 3_000_000, UNIX_EPOCH);
        let start = setup.reader.try_read(&handle, 0, 4096);
        assert_eq!(start, Some(Ok(data[..4096].to_vec())));
        assert!(setup.reader.try_read(&handle, 2_700_000, 4096).is_none());
        let end = setup.reader.read(&handle, 2_700_000, 4096).unwrap();
        assert!(end == part(&data, 2_700_000, 4096));
    }

    #[test]
    fn the_end_of_a_track_that_downloads_is_not_a_probe() {
        let setup = setup();
        let data = audio(3_000_000, 1);
        setup.youtube.set_track("a", "141", &data);
        setup.youtube.hold_audio(Some(0));
        let handle = Handle::new(PATH, "a", 3_000_000, UNIX_EPOCH);
        std::thread::scope(|scope| {
            scope.spawn(|| setup.reader.precache("a", PATH));
            eventually("the download", || setup.reader.audio.is_downloading("a"));
            assert!(setup.reader.try_read(&handle, 2_900_000, 4096).is_none());
            setup.youtube.hold_audio(None);
        });
    }

    #[test]
    fn looking_for_tags_at_the_end_does_not_find_a_stream() {
        let setup = setup();
        let handle = setup.open();
        let end = 100 * MIB;
        let tail = setup.reader.try_read(&handle, end - 512 * KIB, 4096);
        assert_eq!(tail, Some(Ok(Vec::new())));
        assert!(
            setup
                .reader
                .try_read(&handle, end - 512 * KIB - 1, 4096)
                .is_none()
        );
        assert!(setup.reader.try_read(&handle, 0, 4096).is_none());
        // The end of a short track is where its music is.
        let short = Handle::new(PATH, "a", MIB + 1, SystemTime::now());
        assert!(setup.reader.try_read(&short, MIB - 1, 4096).is_none());
        assert_eq!(
            setup.reader.try_read(&short, MIB, 4096),
            Some(Ok(Vec::new()))
        );
        assert_eq!(setup.reader.stats.get("probe_eof_skips"), 2);
        assert!(setup.youtube.calls().is_empty());

        // While playing, the end is a part like any other.
        let data = audio(3_000_000, 1);
        setup.youtube.set_track("a", "141", &data);
        setup.reader.read(&handle, 0, 4096).unwrap();
        let end = setup.reader.read(&handle, 2_900_000, 4096).unwrap();
        assert!(end == part(&data, 2_900_000, 4096));
        assert_eq!(
            setup.reader.try_read(&handle, 3_000_000, 1),
            Some(Ok(Vec::new()))
        );
    }

    /// Whoever reads the end first can play the song after that.
    #[test]
    fn a_mac_gets_the_real_end_of_a_track() {
        let setup = setup();
        let data = audio(3_000_000, 1);
        setup.youtube.set_track("a", "141", &data);
        setup.reader.audio.set_size("a", "141", 3_000_000);
        let [mac, linux] = [(); 2].map(|()| setup.open());
        setup.reader.tell_size(&mac);
        let end = setup.reader.read(&linux, 2_999_000, 1000);
        assert_eq!(end, Ok(Vec::new()));
        let end = setup.reader.read(&mac, 2_999_000, 1000).unwrap();
        assert!(end == data[2_999_000..]);
    }

    #[test]
    fn a_broken_file_is_an_error() {
        let folder = File::open("/").unwrap();
        assert_eq!(read_up_to(&folder, 0, 10), Err(Errno::EIO));
    }

    #[test]
    fn a_busy_handle_does_not_block() {
        let setup = setup();
        let handle = setup.open();
        let guard = lock(&handle.state);
        assert!(setup.reader.try_read(&handle, 0, 1).is_none());
        drop(guard);
        assert_eq!(lock(&handle.state).read_calls, 0);
    }

    #[test]
    fn an_expired_url_is_replaced_once() {
        let setup = setup();
        let data = audio(3_000_000, 1);
        let expired = || Answer::Error(403, String::new());
        setup.youtube.set_track("a", "141", &data);
        let answers = vec![expired(), Answer::Audio(data.clone())];
        setup.youtube.set_answers("/audio/a", answers);
        let handle = setup.open();
        let read = setup.reader.read(&handle, 0, 4096).unwrap();
        assert!(read == part(&data, 0, 4096));
        assert_eq!(setup.youtube.calls_about("a"), 2);
        setup.youtube.set_answers("/audio/a", vec![expired()]);
        assert_eq!(setup.reader.read(&handle, 2_000_000, 1), Err(Errno::EIO));
        // The next read tries again.
        setup
            .youtube
            .set_answers("/audio/a", vec![Answer::Audio(data)]);
        assert!(setup.reader.read(&handle, 2_000_000, 1).is_ok());
    }

    #[test]
    fn a_failed_search_rests_and_ends() {
        let setup = setup();
        setup.youtube.set_ytdlp("a", &["ERROR: no".into()]);
        let handle = setup.open();
        assert_eq!(setup.reader.read(&handle, 0, 1), Err(Errno::EIO));
        assert_eq!(setup.reader.try_read(&handle, 0, 1), Some(Err(Errno::EIO)));
        setup.reader.learn_size(&handle);
        assert_eq!(setup.youtube.calls_about("a"), 1);
        // Whoever opens the track again does not wait for that.
        setup.youtube.set_track("a", "141", &audio(5000, 1));
        assert!(setup.reader.read(&setup.open(), 0, 1).is_ok());
        age_failure(&handle, FAILURE - Duration::from_secs(5));
        assert_eq!(setup.reader.try_read(&handle, 0, 1), Some(Err(Errno::EIO)));
        age_failure(&handle, Duration::from_secs(5));
        assert!(setup.reader.read(&handle, 0, 1).is_ok());
    }

    /// Lets time pass since a track failed.
    fn age_failure(handle: &Handle, time: Duration) {
        let mut state = lock(&handle.state);
        state.failure = state.failure.map(|(error, until)| (error, until - time));
        state.guessed = state.guessed.map(|until| until - time);
    }

    #[test]
    fn a_guess_is_not_believed() {
        let setup = setup();
        setup.youtube.set_ytdlp("a", &["ERROR: no".into()]);
        let handle = setup.open();
        setup.reader.learn_size(&handle);
        setup.youtube.set_track("a", "141", &audio(5000, 1));
        let second = Duration::from_secs(1);
        let read = || setup.reader.try_read(&handle, 0, 1);
        // Someone gets a guess at the last moment.
        age_failure(&handle, FAILURE - second);
        setup.reader.learn_size(&handle);
        age_failure(&handle, second);
        assert_eq!(read(), Some(Err(Errno::EIO)));
        age_failure(&handle, second);
        assert_eq!(read(), None);
        // An early one changes nothing.
        lock(&handle.state).failure = Some((Errno::ENOENT, Instant::now() + FAILURE));
        setup.reader.learn_size(&handle);
        age_failure(&handle, FAILURE - second);
        assert_eq!(read(), Some(Err(Errno::ENOENT)));
        age_failure(&handle, second);
        assert_eq!(read(), None);
    }

    /// A Mac can ask for the size all the time.
    #[test]
    fn questions_do_not_make_a_failure_longer() {
        let setup = setup();
        setup.youtube.set_ytdlp("a", &["ERROR: no".into()]);
        let handle = setup.open();
        setup.reader.learn_size(&handle);
        let data = audio(5000, 1);
        setup.youtube.set_track("a", "141", &data);
        let mut seconds = 0;
        while !setup.reader.knows_size(&handle) {
            seconds += 1;
            age_failure(&handle, Duration::from_secs(1));
            setup.reader.learn_size(&handle);
        }
        assert_eq!(seconds, 10);
        // Someone got a guess one second ago.
        assert_eq!(setup.reader.read(&handle, 0, 3), Err(Errno::EIO));
        setup.reader.learn_size(&handle);
        age_failure(&handle, Duration::from_secs(1));
        assert!(setup.reader.read(&handle, 0, 3).unwrap() == data[..3]);
    }

    /// On a Mac, whoever opens the track now gets the handle of someone who has read other bytes.
    #[test]
    fn a_handle_begins_again_with_another_file() {
        for (is_dead, learns) in [(false, false), (false, true), (true, false), (true, true)] {
            let setup = setup();
            let data = audio(5000, 1);
            if is_dead {
                let results = search(&[("new", "One", "Artist", 61)]);
                let results = vec![Answer::Json(results)];
                setup.youtube.set_answers("search", results);
                setup.youtube.set_track("new", "141", &data);
            } else {
                setup.youtube.set_track("a", "141", &data);
            }
            setup.reader.audio.keep("a", "140", 0, b"abc");
            setup.reader.audio.set_size("a", "140", 9000);
            let handle = setup.open();
            assert_eq!(setup.reader.read(&handle, 0, 3).unwrap(), b"abc");
            assert_eq!(setup.reader.size(&handle), 9000);
            let error = if is_dead { Errno::ENOENT } else { Errno::EIO };
            assert_eq!(setup.reader.read(&handle, 3, 3), Err(error));
            assert_eq!(setup.reader.read(&handle, 0, 3), Err(error));
            // The old size would cut the new file off, or add zeros to it.
            assert!(!setup.reader.knows_size(&handle));
            age_failure(&handle, FAILURE);
            if learns {
                setup.reader.learn_size(&handle);
                assert_eq!(setup.reader.size(&handle), 5000);
            }
            // Whoever read the old one gets nothing of the new one.
            assert_eq!(setup.reader.read(&handle, 3, 3), Err(Errno::EIO));
            assert!(setup.reader.read(&handle, 0, 3).unwrap() == data[..3]);
            assert_eq!(setup.reader.size(&handle), 5000);
            assert!(setup.reader.read(&handle, 3, 3).unwrap() == data[3..6]);
        }
    }

    #[test]
    fn a_handle_forgets_what_it_streamed_in_another_format() {
        let setup = setup();
        let (old, new) = (audio(3_000_000, 1), audio(3_000_000, 2));
        setup.youtube.set_track("a", "140", &old);
        let handle = setup.open();
        assert!(setup.reader.read(&handle, 0, 100).unwrap() == old[..100]);
        lock(&handle.state).downloading = true;
        setup.youtube.set_track("a", "141", &new);
        let answers = [
            Answer::Error(403, String::new()),
            Answer::Audio(new.clone()),
        ];
        setup.youtube.set_answers("/audio/a", answers.into());
        let read = |offset| setup.reader.read(&handle, offset, 100);
        assert_eq!(read(2_000_000), Err(Errno::EIO));
        age_failure(&handle, FAILURE);
        assert!(read(0).unwrap() == new[..100]);
        assert!(read(2_000_000).unwrap() == part(&new, 2_000_000, 100));
        // The download was the one of the old file.
        setup.wait_for_download("a");
    }

    #[test]
    fn a_new_handle_does_not_get_the_size_of_an_old_stream() {
        let setup = setup();
        let (old, new) = (audio(2_000_000, 1), audio(3_000_000, 2));
        setup.youtube.set_track("a", "140", &old);
        let [first, second, third] = [(); 3].map(|()| setup.open());
        // Otherwise a download would answer some reads.
        for handle in [&first, &second, &third] {
            lock(&handle.state).downloading = true;
        }
        let read = |handle: &Handle, offset, data: &[u8]| {
            let read = setup.reader.read(handle, offset, 100).unwrap();
            assert!(read == part(data, offset, 100));
        };
        read(&first, 0, &old);
        // The URL that the first one has still works.
        setup.youtube.set_track("a", "141", &new);
        let answers = [&new, &new, &old, &new].map(|data| Answer::Audio(data.clone()));
        setup.youtube.set_answers("/audio/a", answers.into());
        setup.reader.streams.forget("a");
        read(&second, 500_000, &new);
        read(&second, 0, &new);
        read(&first, 1_000_000, &old);
        read(&third, 0, &new);
        let sizes = [&first, &second, &third].map(|handle| setup.reader.size(handle));
        assert_eq!(sizes, [2_000_000, 3_000_000, 3_000_000]);
    }

    #[test]
    fn a_replacement_can_be_replaced_too() {
        let setup = setup();
        let find = |id| {
            let results = search(&[(id, "One", "Artist", 61)]);
            setup
                .youtube
                .set_answers("search", vec![Answer::Json(results)]);
        };
        let (first, second) = (audio(3_000_000, 1), audio(3_000_000, 2));
        find("new");
        setup.youtube.set_track("new", "141", &first);
        let handle = setup.open();
        assert!(setup.reader.read(&handle, 0, 100).unwrap() == first[..100]);
        find("newer");
        setup.youtube.set_track("newer", "141", &second);
        setup
            .youtube
            .set_ytdlp("new", &["ERROR: Video unavailable".into()]);
        let expired = vec![Answer::Error(403, String::new())];
        setup.youtube.set_answers("/audio/new", expired);
        let read = |offset| setup.reader.read(&handle, offset, 100);
        assert_eq!(read(2_000_000), Err(Errno::ENOENT));
        age_failure(&handle, FAILURE);
        assert!(read(0).unwrap() == second[..100]);
        assert_eq!(handle.id(), "newer");
    }

    #[test]
    fn a_replacement_that_someone_else_found_is_another_file() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.youtube.set_track("new", "140", &data);
        setup.reader.audio.keep("a", "140", 0, b"abc");
        let handle = setup.open();
        assert_eq!(setup.reader.read(&handle, 0, 3).unwrap(), b"abc");
        let song = search_song("new");
        setup.reader.library.replace_track("a", &song);
        assert_eq!(setup.reader.read(&handle, 3, 3), Err(Errno::ENOENT));
        age_failure(&handle, FAILURE);
        assert!(setup.reader.read(&handle, 0, 3).unwrap() == data[..3]);
    }

    /// The size and the pieces of a track have to be about the same format.
    #[test]
    fn a_track_is_not_cut_off_when_its_format_changed() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.youtube.set_track("a", "140", &data);
        setup.reader.audio.keep("a", "141", 0, &audio(9000, 2));
        setup.reader.learn_size(&setup.open());
        let handle = setup.open();
        assert_eq!(setup.reader.size(&handle), 5000);
        assert!(setup.reader.read(&handle, 0, 9000).unwrap() == data);
    }

    /// A Mac reads only as far as the size it knows.
    #[test]
    fn a_track_with_another_size_than_the_told_one_is_not_read() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.youtube.set_track("a", "140", &data);
        let handle = setup.open();
        // Nobody knows it yet.
        setup.reader.tell_size(&handle);
        assert_eq!(*lock(&handle.told), None);
        // From an earlier day. YouTube has another format now.
        setup.reader.audio.set_size("a", "141", 9000);
        setup.reader.tell_size(&handle);
        let read = |offset| setup.reader.read(&handle, offset, 3);
        // Someone else asks while YouTube answers, and gets a guess.
        setup.reader.audio.keep_format("a", "140");
        setup.reader.tell_size(&handle);
        assert_eq!(read(0), Err(Errno::EIO));
        assert_eq!(read(6000), Err(Errno::EIO));
        assert_eq!(setup.reader.try_read(&handle, 0, 3), Some(Err(Errno::EIO)));
        // The next question is enough.
        assert_eq!(setup.reader.size(&handle), 5000);
        setup.reader.tell_size(&handle);
        assert!(read(0).unwrap() == data[..3]);
        assert_eq!(read(6000), Ok(Vec::new()));
    }

    #[test]
    fn a_track_on_disk_in_another_format_plays_without_a_network() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.youtube.set_ytdlp("a", &["ERROR: no".into()]);
        setup.reader.audio.set_size("a", "141", 9000);
        let [mac, linux] = [(); 2].map(|()| setup.open());
        setup.reader.tell_size(&mac);
        // Another process has downloaded it.
        let folder = setup.folder.path().join("audio");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("a.m4a"), &data).unwrap();
        std::fs::write(folder.join("a.status"), "complete:140").unwrap();
        assert_eq!(setup.reader.read(&mac, 0, 3), Err(Errno::EIO));
        assert!(setup.reader.read(&linux, 0, 9000).unwrap() == data);
        setup.reader.tell_size(&mac);
        assert!(setup.reader.read(&mac, 0, 9000).unwrap() == data);
        assert!(setup.youtube.calls().is_empty());
    }

    #[test]
    fn the_size_is_learned_once() {
        let setup = setup();
        setup.youtube.set_track("a", "141", &audio(5000, 1));
        let handle = setup.open();
        setup.reader.learn_size(&handle);
        assert_eq!(setup.reader.size(&handle), 5000);
        setup.reader.learn_size(&handle);
        assert_eq!(setup.ranges("a").len(), 1);
        // The start of a track can be on disk while nobody knows its size.
        setup.youtube.set_track("b", "141", &audio(5000, 1));
        setup.reader.audio.keep("b", "141", 0, b"abc");
        let handle = Handle::new(PATH, "b", 100 * MIB, SystemTime::now());
        setup.reader.learn_size(&handle);
        assert_eq!(setup.reader.size(&handle), 5000);
    }

    #[test]
    fn a_track_with_a_wrong_size_is_not_read() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.youtube.set_track("a", "141", &data);
        setup.youtube.set_answers("/audio/a", Vec::new());
        let handle = setup.open();
        setup.reader.learn_size(&handle);
        assert!(!setup.reader.knows_size(&handle));
        // The network is there again, but someone has just seen a wrong size.
        setup.youtube.set_track("a", "141", &data);
        assert_eq!(setup.reader.read(&handle, 0, 10), Err(Errno::EIO));
        age_failure(&handle, FAILURE);
        setup.reader.learn_size(&handle);
        assert_eq!(setup.reader.size(&handle), 5000);
        assert!(setup.reader.read(&handle, 0, 10).unwrap() == data[..10]);
    }

    #[test]
    fn a_busy_handle_is_closed_later() {
        let setup = setup();
        let handle = setup.open();
        let guard = lock(&handle.state);
        assert!(!setup.reader.try_close(&handle));
        assert_eq!(setup.reader.recent_handles().len(), 0);
        drop(guard);
        assert!(setup.reader.try_close(&handle));
        assert_eq!(setup.reader.recent_handles().len(), 1);
        setup.reader.close(&handle);
        assert_eq!(setup.reader.recent_handles().len(), 2);
    }

    #[test]
    fn a_dead_track_is_replaced_while_it_opens() {
        let setup = setup();
        let results = search(&[("new", "One", "Artist", 61)]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        let data = audio(5000, 1);
        setup.youtube.set_track("new", "141", &data);
        let handle = setup.open();
        assert_eq!(setup.reader.read(&handle, 0, 4096).unwrap(), data[..4096]);
        assert_eq!(handle.id(), "new");
        assert_eq!(setup.ranges("a"), []);
    }

    #[test]
    fn a_dead_track_without_a_replacement_disappears() {
        let setup = setup();
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(search(&[]))]);
        assert_eq!(setup.reader.read(&setup.open(), 0, 1), Err(Errno::ENOENT));
        let track = setup.reader.library.unavailable("a").unwrap();
        assert_eq!(track.path.as_deref(), Some(PATH));
        assert!(track.reason.unwrap().contains("Video unavailable"));
        assert_eq!(setup.reader.read(&setup.open(), 0, 1), Err(Errno::ENOENT));
        assert_eq!(setup.youtube.calls_about("a"), 1);
        assert_eq!(setup.reader.stats.get("unavailable_cache_hits"), 1);
    }

    #[test]
    fn a_handle_never_mixes_two_videos_or_formats() {
        let setup = setup();
        let results = search(&[("new", "One", "Artist", 61)]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        setup.youtube.set_track("new", "140", &audio(5000, 2));
        setup.reader.audio.keep("a", "140", 0, b"abc");
        let handle = setup.open();
        assert_eq!(setup.reader.read(&handle, 0, 3).unwrap(), b"abc");
        assert_eq!(setup.reader.read(&handle, 3, 3), Err(Errno::ENOENT));

        let data = audio(3_000_000, 1);
        setup.youtube.set_track("b", "141", &data);
        setup.reader.audio.keep("b", "140", 0, b"abc");
        let handle = Handle::new(PATH, "b", 100 * MIB, SystemTime::now());
        assert_eq!(setup.reader.read(&handle, 0, 3).unwrap(), b"abc");
        assert_eq!(setup.reader.read(&handle, 3, 3), Err(Errno::EIO));
        // The old piece is gone, so the next time works.
        let handle = Handle::new(PATH, "b", 100 * MIB, SystemTime::now());
        assert!(setup.reader.read(&handle, 0, 3).unwrap() == data[..3]);
        // Neither does a file that another handle downloaded.
        lock(&handle.version).format = Some("139".into());
        assert!(setup.reader.precache("b", PATH));
        assert!(setup.reader.try_read(&handle, 2_000_000, 1).is_none());
    }

    #[test]
    fn precache_downloads_what_can_be_played() {
        let setup = setup();
        setup.youtube.set_track("a", "141", &audio(5000, 1));
        assert!(setup.reader.precache("a", PATH));
        assert!(setup.reader.audio.is_complete("a"));
        assert!(setup.reader.precache("a", PATH));
        assert_eq!(setup.youtube.calls_about("a"), 1);

        let nothing = vec![Answer::Json(search(&[]))];
        setup.youtube.set_answers("search", nothing);
        assert!(!setup.reader.precache("dead", PATH));
        assert!(setup.reader.library.unavailable("dead").is_some());
        assert!(setup.reader.library.has_no_replacement("dead"));
        assert!(!setup.reader.precache("dead", PATH));
        assert_eq!(setup.youtube.calls_about("dead"), 1);

        setup.youtube.set_ytdlp("odd", &["ERROR: no".into()]);
        assert!(!setup.reader.precache("odd", PATH));
        assert!(setup.reader.library.unavailable("odd").is_none());

        setup.youtube.set_track("old", "141", b"");
        for (status, calls) in [(403, 2), (500, 2)] {
            let refused = Answer::Error(status, String::new());
            setup.youtube.set_answers("/audio/old", vec![refused]);
            assert!(!setup.reader.precache("old", PATH));
            assert!(!setup.reader.precache("old", PATH));
            // Only an expired URL is worth another search.
            assert_eq!(setup.youtube.calls_about("old"), calls, "{status}");
            setup.reader.streams.forget("old");
            setup.youtube.set_track("old", "141", b"");
            std::fs::write(setup.youtube.programs().join("calls"), "x=old\n").unwrap();
        }
    }

    #[test]
    fn closed_handles_are_reported() {
        let setup = setup();
        let data = audio(3_000_000, 1);
        setup.youtube.set_track("a", "141", &data);
        let handle = setup.open();
        for _ in 0..RECORDED_RANGES + 1 {
            setup.reader.read(&handle, 0, 10).unwrap();
        }
        setup.reader.try_read(&handle, 10, 5).unwrap().unwrap();
        setup.reader.close(&handle);
        let recent = setup.reader.recent_handles();
        let [report] = recent.as_slice() else {
            panic!("one handle");
        };
        assert_eq!(report["path"], PATH);
        assert_eq!(report["video_id"], "a");
        assert_eq!(report["read_calls"], RECORDED_RANGES + 2);
        assert_eq!(report["requested_bytes"], (RECORDED_RANGES + 1) * 10 + 5);
        assert_eq!(
            report["read_ranges"].as_array().unwrap().len(),
            RECORDED_RANGES
        );
        assert_eq!(report["read_ranges"][0], json!([0, 10]));
        assert_eq!(report["bytes_read"], FIRST_WINDOW);
        assert_eq!(report["stream_extracted"], true);
        assert_eq!(report["format_id"], "141");
        assert_eq!(report["cache_started"], false);
        assert!(report["open_ms"].as_u64().unwrap() < 20_000);
        for number in 0..RECENT_HANDLES {
            setup
                .reader
                .close(&Handle::new(&number.to_string(), "b", 1, UNIX_EPOCH));
        }
        let recent = setup.reader.recent_handles();
        assert_eq!(recent.len(), RECENT_HANDLES);
        assert_eq!(recent[0]["path"], "0");
        assert_eq!(recent[RECENT_HANDLES - 1]["path"], "99");
    }

    #[test]
    fn a_liked_song_plays_its_replacement_from_then_on() {
        let setup = setup();
        let library = &setup.reader.library;
        setup
            .youtube
            .set_playlist("LM", &[("a", "One", "Artist", 61)]);
        let liked = crate::library::Folder::liked_songs();
        library.listing(&liked).unwrap();
        let results = search(&[("new", "One", "Artist", 61)]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        setup.youtube.set_track("new", "141", &audio(5000, 1));
        setup.reader.read(&setup.open(), 0, 1).unwrap();
        assert_eq!(library.peek(LIKED_SONGS).unwrap().tracks[0].id, "new");
        assert!(library.unavailable("a").is_none());
    }
}
