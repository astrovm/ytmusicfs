//! Audio on disk: finished tracks, pieces of others, and the downloads that finish them.
//!
//! `audio/ID.m4a` holds a track and `audio/ID.status` says how much to trust it:
//! `complete:FORMAT`, or `downloading:FORMAT` while it only has the start.
//! `ranges/FORMAT/ID/START-END.part` holds pieces read before there was a download.

use std::collections::HashMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Read};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use log::{info, warn};

use crate::config::write_atomically;
use crate::stats::Stats;
use crate::store::{Source, Store};
use crate::tasks::Tasks;
use crate::util::{lock, unix_now};
use crate::ytdlp::Stream;

const FETCH_ATTEMPTS: u32 = 3;
/// Larger requests are slowed down by YouTube.
const DOWNLOAD_STEP: u64 = 10 * 1024 * 1024;
const BUFFER_SIZE: usize = 64 * 1024;
const MIN_AUDIO_SIZE: usize = 100;
/// Headers from `yt-dlp` that we set ourselves.
const OWN_HEADERS: [&str; 4] = ["accept-encoding", "content-length", "host", "range"];
/// How often to look whether another process has finished a download.
const LOCK_POLL: Duration = Duration::from_millis(200);
/// Best first. Pieces of a better format are preferred.
const FORMATS: [&str; 3] = ["141", "140", "139"];

type Body = ureq::BodyReader<'static>;

#[derive(Debug, PartialEq)]
pub enum FetchError {
    /// The URL is no longer accepted.
    Expired,
    /// Unmounting, or the cache was cleared.
    Stopped,
    Failed(String),
}

impl std::fmt::Display for FetchError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::Expired => formatter.write_str("the stream URL expired"),
            Self::Stopped => formatter.write_str("stopped"),
            Self::Failed(reason) => formatter.write_str(reason),
        }
    }
}

impl From<io::Error> for FetchError {
    fn from(error: io::Error) -> Self {
        Self::Failed(error.to_string())
    }
}

impl From<ureq::Error> for FetchError {
    fn from(error: ureq::Error) -> Self {
        Self::Failed(error.to_string())
    }
}

/// A piece of a track that is on disk.
#[derive(Clone, Debug, PartialEq)]
struct Piece {
    start: u64,
    end: u64,
    file: PathBuf,
}

/// The pieces of a track in one format.
#[derive(Clone, Debug, PartialEq)]
struct Pieces {
    format: String,
    pieces: Vec<Piece>,
}

#[derive(Clone, Debug)]
struct Download {
    /// Tells it from earlier ones of the same track, which end when the cache is cleared.
    number: u64,
    format: String,
    written: u64,
}

/// How large a track is in one format.
#[derive(Clone, Debug, PartialEq)]
struct Size {
    bytes: u64,
    /// Earlier versions did not save it.
    format: Option<String>,
}

impl Size {
    /// Whether it can be about this format.
    fn fits(&self, format: Option<&str>) -> bool {
        let own = self.format.as_deref();
        own.zip(format).is_none_or(|(own, format)| own == format)
    }
}

/// A whole track on disk. Other processes wait while its file is open.
struct Finished {
    file: File,
    format: String,
    size: u64,
}

#[derive(Default)]
struct State {
    /// The format of each finished track.
    complete: HashMap<String, String>,
    sizes: HashMap<String, Size>,
    pieces: HashMap<String, Vec<Pieces>>,
    downloads: HashMap<String, Download>,
    last_download: u64,
}

impl State {
    fn current_download(&mut self, id: &str, number: u64) -> Option<&mut Download> {
        let download = self.downloads.get_mut(id);
        download.filter(|download| download.number == number)
    }
}

pub struct AudioCache {
    folder: PathBuf,
    store: Arc<Store>,
    http: ureq::Agent,
    tasks: Arc<Tasks>,
    stats: Arc<Stats>,
    retry_delay: Duration,
    state: Mutex<State>,
}

/// Notes which finished tracks have lost their end. Without the saved sizes, nobody sees that.
pub fn note_cut_off(folder: &Path, store: &Arc<Store>) {
    let (tasks, stats) = (Arc::default(), Arc::default());
    AudioCache::new(
        folder.into(),
        Arc::clone(store),
        tasks,
        stats,
        Duration::ZERO,
    );
}

impl AudioCache {
    pub fn new(
        folder: PathBuf,
        store: Arc<Store>,
        tasks: Arc<Tasks>,
        stats: Arc<Stats>,
        retry_delay: Duration,
    ) -> Self {
        let timeout = Some(Duration::from_secs(30));
        let http = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .accept_encoding("identity")
            .timeout_connect(timeout)
            .timeout_recv_response(timeout)
            .timeout_per_read(timeout);
        let cache = Self {
            folder,
            store,
            http: http.build().into(),
            tasks,
            stats,
            retry_delay,
            state: Mutex::default(),
        };
        cache.reload();
        cache
    }

    /// Reads which tracks are finished and how large tracks are.
    pub fn reload(&self) {
        // Locked, so that a download that ends now is not forgotten.
        let mut state = lock(&self.state);
        let sizes = self.store.scan("filesize:").into_iter();
        let mut sizes: HashMap<_, _> = sizes
            .filter_map(|(id, saved)| {
                let bytes = saved.value.as_u64()?;
                let format = saved.source.map(|source| source.id);
                Some((id?, Size { bytes, format }))
            })
            .collect();
        let mut complete = HashMap::new();
        for file in files(&self.folder.join("audio")) {
            let Some(id) = name_without(&file, ".status") else {
                continue;
            };
            let path = self.audio_file(&id);
            let (Some((Status::Complete, format)), Ok(audio)) =
                (read_status(&file), std::fs::metadata(&path))
            else {
                continue;
            };
            // The size can also be about another format, in which someone streamed it.
            let size = sizes.get(&id).map(|size| size.bytes);
            let is_shorter = size.is_some_and(|size| audio.len() < size);
            if is_shorter && !File::open(&path).is_ok_and(|audio| check_end(&audio, &file, &format))
            {
                // Its end never reached the disk, for example because the power went out.
                warn!("The cached audio of {id} is cut off");
                continue;
            }
            let size = Size {
                bytes: audio.len(),
                format: Some(format.clone()),
            };
            sizes.insert(id.clone(), size);
            complete.insert(id, format);
        }
        state.sizes = sizes;
        state.complete = complete;
    }

    fn audio_file(&self, id: &str) -> PathBuf {
        self.folder.join("audio").join(format!("{id}.m4a"))
    }

    fn status_file(&self, id: &str) -> PathBuf {
        self.folder.join("audio").join(format!("{id}.status"))
    }

    fn pieces_folder(&self, id: &str, format: &str) -> PathBuf {
        self.folder.join("ranges").join(format).join(id)
    }

    /// The exact size of a track, once YouTube has told us. Without a format, it is the one in
    /// which someone streamed it last.
    pub fn size(&self, id: &str, format: Option<&str>) -> Option<u64> {
        let state = lock(&self.state);
        let size = state.sizes.get(id).filter(|size| size.fits(format));
        size.map(|size| size.bytes)
    }

    pub fn set_size(&self, id: &str, format: &str, bytes: u64) {
        let state = lock(&self.state);
        // Someone can still stream it in another format, which has another size.
        if !state.complete.contains_key(id) {
            self.save_size(state, id, format, bytes);
        }
    }

    fn save_size(&self, mut state: MutexGuard<State>, id: &str, format: &str, bytes: u64) {
        let format = Some(format.to_owned());
        let size = Size { bytes, format };
        let known = state.sizes.insert(id.to_owned(), size.clone());
        // Another process can keep the database busy, and nobody has to wait for that here.
        drop(state);
        if known.as_ref() != Some(&size) {
            let source = size.format.map(|id| Source {
                id,
                fetched: unix_now(),
            });
            self.store.set_from(&size_key(id), bytes, source);
        }
    }

    pub fn is_complete(&self, id: &str) -> bool {
        lock(&self.state).complete.contains_key(id)
    }

    pub fn is_downloading(&self, id: &str) -> bool {
        lock(&self.state).downloads.contains_key(id)
    }

    /// Opens a finished track.
    pub fn open(&self, id: &str) -> Option<(File, String)> {
        let format = lock(&self.state).complete.get(id).cloned()?;
        match File::open(self.audio_file(id)) {
            Ok(file) => Some((file, format)),
            Err(error) => {
                warn!("The cached audio of {id} is gone: {error}");
                lock(&self.state).complete.remove(id);
                None
            }
        }
    }

    /// Reads from the pieces of a track, or from a download in progress. Only one format is
    /// used when `format` is given; otherwise the answer says which one it was.
    pub fn read(
        &self,
        id: &str,
        format: Option<&str>,
        offset: u64,
        size: usize,
    ) -> Option<(Vec<u8>, String)> {
        let read = || self.read_saved(id, format, offset, size);
        read().or_else(|| self.find_finished(id).then(read)?)
    }

    fn read_saved(
        &self,
        id: &str,
        format: Option<&str>,
        offset: u64,
        size: usize,
    ) -> Option<(Vec<u8>, String)> {
        let end = offset + size as u64;
        let mut state = lock(&self.state);
        let known = state.sizes.get(id).cloned();
        // Who knows the size has to get the file that has it.
        let own = known.as_ref().and_then(|size| size.format.as_deref());
        let format = format.or(own);
        let accepts = |candidate: &str| format.is_none_or(|format| format == candidate);
        if let Some(download) = state.downloads.get(id)
            && accepts(&download.format)
            && end <= download.written
        {
            let format = download.format.clone();
            drop(state);
            let data = read_at(&self.audio_file(id), offset, size)?;
            return self.has_begun(id, &format).then_some((data, format));
        }
        let known_size = known.as_ref().filter(|size| size.fits(format));
        let known_size = known_size.map(|size| size.bytes);
        let all = state
            .pieces
            .entry(id.to_owned())
            .or_insert_with(|| self.find_pieces(id));
        let (format, piece) = all
            .iter()
            .filter(|pieces| accepts(&pieces.format))
            .flat_map(|pieces| {
                pieces
                    .pieces
                    .iter()
                    .map(move |piece| (&pieces.format, piece))
            })
            .find(|(_, piece)| {
                let to_the_end = Some(piece.end) == known_size && offset < piece.end;
                piece.start <= offset && (end <= piece.end || to_the_end)
            })
            .map(|(format, piece)| (format.clone(), piece.clone()))?;
        drop(state);
        let wanted = usize::try_from(end.min(piece.end) - offset).ok()?;
        let data = read_at(&piece.file, offset - piece.start, wanted);
        // Asked after the read, because another process says it before it writes.
        let data =
            data.filter(|_| piece.file != self.audio_file(id) || self.has_begun(id, &format));
        if data.is_none() {
            // Someone deleted the files. Look again next time.
            lock(&self.state).pieces.remove(id);
        }
        data.map(|data| (data, format))
    }

    /// Whether the audio file of a track has this format. Another process can have begun again in
    /// another one.
    fn has_begun(&self, id: &str, format: &str) -> bool {
        read_status(&self.status_file(id)).is_some_and(|(_, now)| now == format)
    }

    /// Looks whether another process has finished a track since this one looked. It can be in
    /// another format than the one that is known here.
    fn find_finished(&self, id: &str) -> bool {
        let Ok(file) = File::open(self.audio_file(id)) else {
            return false;
        };
        let mut state = lock(&self.state);
        if state.downloads.contains_key(id) || state.complete.contains_key(id) {
            return false;
        }
        let Some((format, bytes)) = self.finished(&file, id) else {
            return false;
        };
        state.pieces.remove(id);
        self.complete(&mut state, id, &format);
        // The other one has saved it, so nobody has to wait for the database here.
        let format = Some(format);
        state.sizes.insert(id.to_owned(), Size { bytes, format });
        true
    }

    fn find_pieces(&self, id: &str) -> Vec<Pieces> {
        let mut found: Vec<Pieces> = FORMATS
            .iter()
            .map(|format| Pieces {
                format: (*format).to_owned(),
                pieces: files(&self.pieces_folder(id, format))
                    .into_iter()
                    .filter_map(parse_piece)
                    .collect(),
            })
            .collect();
        // The start of a track, left by a download that did not finish. It is only looked for
        // when the track is not complete, whatever its status says.
        if let (Some((_, format)), Ok(audio)) = (
            read_status(&self.status_file(id)),
            std::fs::metadata(self.audio_file(id)),
        ) && let Some(pieces) = found.iter_mut().find(|pieces| pieces.format == format)
        {
            pieces.pieces.push(Piece {
                start: 0,
                end: audio.len(),
                file: self.audio_file(id),
            });
        }
        found
    }

    /// Keeps bytes that were streamed, for the next time they are read.
    pub fn keep(&self, id: &str, format: &str, offset: u64, data: &[u8]) {
        let end = offset + data.len() as u64;
        let folder = self.pieces_folder(id, format);
        let piece = Piece {
            start: offset,
            end,
            file: folder.join(format!("{offset}-{end}.part")),
        };
        let mut state = lock(&self.state);
        if state.downloads.contains_key(id) || state.complete.contains_key(id) {
            return;
        }
        let all = state
            .pieces
            .entry(id.to_owned())
            .or_insert_with(|| self.find_pieces(id));
        let Some(pieces) = all.iter_mut().find(|pieces| pieces.format == format) else {
            return;
        };
        if data.is_empty() || pieces.pieces.contains(&piece) {
            return;
        }
        // Under the lock, so that a finishing download cannot delete the folder in between.
        let written =
            std::fs::create_dir_all(&folder).and_then(|()| write_atomically(&piece.file, data));
        match written {
            Ok(()) => {
                pieces.pieces.push(piece);
                self.stats.count("range_cache_writes");
            }
            Err(error) => warn!("Failed to cache a part of {id}: {error}"),
        }
    }

    /// Forgets what is saved of a track in other formats than the one in which it streams now.
    pub fn keep_format(&self, id: &str, format: &str) {
        if let Some(size) = self.forget_others(id, format) {
            // Without the lock, because another process can keep the database busy. Someone can
            // have saved the right size since.
            self.store.delete_number(&size_key(id), size);
        }
    }

    /// Returns the size that has to be forgotten too.
    fn forget_others(&self, id: &str, format: &str) -> Option<u64> {
        let mut state = lock(&self.state);
        let all = state
            .pieces
            .entry(id.to_owned())
            .or_insert_with(|| self.find_pieces(id));
        let mut has_others = false;
        for other in all.iter_mut().filter(|pieces| pieces.format != format) {
            has_others |= !other.pieces.is_empty();
            // When another process downloads it, this one can still play the stream.
            other.pieces.clear();
        }
        if has_others {
            for other in FORMATS.into_iter().filter(|other| *other != format) {
                remove_folder(&self.pieces_folder(id, other));
            }
        }
        if state.downloads.contains_key(id) || state.complete.contains_key(id) {
            return None;
        }
        // Without a format, it can be about any of them.
        let is_other = |size: &Size| {
            size.format
                .as_deref()
                .map_or(has_others, |own| own != format)
        };
        let size = state.sizes.get(id).filter(|size| is_other(size));
        let size = size.map(|size| size.bytes);
        if size.is_some() {
            state.sizes.remove(id);
        }
        let status = self.status_file(id);
        if !has_others || self.has_begun(id, format) {
            return size;
        }
        // The lock ends with the file.
        let file = OpenOptions::new()
            .write(true)
            .read(true)
            .open(self.audio_file(id));
        if let Ok(file) = file {
            if is_locked(&file) {
                return size;
            }
            if let Some((format, bytes)) = self.finished(&file, id) {
                self.finish(state, id, &format, bytes);
                return None;
            }
            // Not deleted, because another process can be about to write into it.
            let _emptied = file.set_len(0);
        }
        let _removed = std::fs::remove_file(status);
        size
    }

    /// Notes that all of a track is on disk.
    fn finish(&self, mut state: MutexGuard<State>, id: &str, format: &str, bytes: u64) {
        self.complete(&mut state, id, format);
        // Again, because a refresh can have forgotten it since the first answer.
        self.save_size(state, id, format, bytes);
    }

    fn complete(&self, state: &mut State, id: &str, format: &str) {
        state.complete.insert(id.to_owned(), format.to_owned());
        for format in FORMATS {
            remove_folder(&self.pieces_folder(id, format));
        }
    }

    /// Deletes all audio.
    pub fn clear(&self) {
        let mut state = lock(&self.state);
        *state = State {
            last_download: state.last_download,
            ..State::default()
        };
        for name in ["audio", "ranges"] {
            remove_folder(&self.folder.join(name));
        }
    }

    /// Reads a part of a stream. Fewer bytes than asked mean that the track ends there. The
    /// number is the size of the whole track, if the server says it.
    pub fn fetch(
        &self,
        id: &str,
        stream: &Stream,
        offset: u64,
        size: u64,
    ) -> Result<(Vec<u8>, Option<u64>), FetchError> {
        self.fetch_from(id, offset, size, || self.request(id, stream, offset, size))
    }

    /// Like [`Self::fetch`], for a video. Its size says nothing about the audio of this ID.
    pub fn fetch_video(
        &self,
        id: &str,
        stream: &Stream,
        offset: u64,
        size: u64,
    ) -> Result<(Vec<u8>, Option<u64>), FetchError> {
        self.fetch_from(id, offset, size, || self.ask(stream, offset, size))
    }

    fn fetch_from(
        &self,
        id: &str,
        offset: u64,
        size: u64,
        request: impl Fn() -> Result<(Option<Body>, Option<u64>), FetchError>,
    ) -> Result<(Vec<u8>, Option<u64>), FetchError> {
        self.retry(id, || {
            let (body, total) = request()?;
            let Some(body) = body else {
                self.stats.count("range_416_eof");
                return Ok((Vec::new(), total));
            };
            let mut data = Vec::new();
            body.take(size).read_to_end(&mut data)?;
            let end = offset + data.len() as u64;
            if total.is_some_and(|total| end < total.min(offset + size)) {
                return Err(ended_early());
            }
            Ok((data, total))
        })
    }

    /// Repeats an action that failed, waiting longer each time.
    fn retry<T>(
        &self,
        id: &str,
        mut action: impl FnMut() -> Result<T, FetchError>,
    ) -> Result<T, FetchError> {
        let mut attempt = 1;
        loop {
            match action() {
                Err(FetchError::Failed(reason)) if attempt < FETCH_ATTEMPTS => {
                    warn!("Failed to read {id} on attempt {attempt}: {reason}");
                    if !self.tasks.sleep(self.retry_delay * attempt) {
                        return Err(FetchError::Stopped);
                    }
                    attempt += 1;
                }
                result => return result,
            }
        }
    }

    /// Like [`Self::ask`], and remembers the size of the track.
    fn request(
        &self,
        id: &str,
        stream: &Stream,
        offset: u64,
        size: u64,
    ) -> Result<(Option<Body>, Option<u64>), FetchError> {
        let (body, total) = self.ask(stream, offset, size)?;
        if let Some(total) = total {
            self.set_size(id, &stream.format, total);
        }
        Ok((body, total))
    }

    /// Asks for a part of a stream. No body means that the track ends before it. The number is
    /// the size of the whole track, if the server says it.
    fn ask(
        &self,
        stream: &Stream,
        offset: u64,
        size: u64,
    ) -> Result<(Option<Body>, Option<u64>), FetchError> {
        let mut request = self.http.get(&stream.url);
        for (name, value) in &stream.headers {
            if !OWN_HEADERS.contains(&name.to_lowercase().as_str()) {
                request = request.header(name, value);
            }
        }
        let range = format!("bytes={offset}-{}", offset + size - 1);
        let response = request.header("Range", range).call()?;
        let header = |name| response.headers().get(name)?.to_str().ok();
        let range_total = header("Content-Range").and_then(|range| range.rsplit('/').next());
        let status = response.status().as_u16();
        let total = match status {
            200 => header("Content-Length"),
            206 | 416 => range_total,
            403 | 410 => return Err(FetchError::Expired),
            _ => return Err(FetchError::Failed(format!("HTTP {status}"))),
        };
        let total = total.and_then(|total| total.parse().ok());
        if status == 416 {
            return Ok((None, total));
        }
        let mut body = response.into_body().into_reader();
        if status == 200 {
            // The server ignored the range and starts from the beginning.
            io::copy(&mut body.by_ref().take(offset), &mut io::sink())?;
        }
        Ok((Some(body), total))
    }

    /// Downloads the rest of a track, unless it is finished or someone else is at it.
    pub fn download(&self, id: &str, stream: &Stream) -> Result<(), FetchError> {
        let Some((number, pieces)) = self.claim(id, &stream.format) else {
            return Ok(());
        };
        let result = self.download_file(id, stream, number, &pieces);
        let mut state = lock(&self.state);
        if state.current_download(id, number).is_none() {
            return Err(FetchError::Stopped);
        }
        state.downloads.remove(id);
        state.pieces.remove(id);
        let Finished { file, format, size } = result?;
        if is_deleted(&file) {
            return Err(FetchError::Stopped);
        }
        std::fs::write(self.status_file(id), format!("complete:{format}"))?;
        self.finish(state, id, &format, size);
        info!("Downloaded {id} ({size} bytes)");
        Ok(())
    }

    fn claim(&self, id: &str, format: &str) -> Option<(u64, Vec<Piece>)> {
        let mut state = lock(&self.state);
        if state.complete.contains_key(id) || state.downloads.contains_key(id) {
            return None;
        }
        let pieces = state.pieces.remove(id);
        let pieces = pieces.unwrap_or_else(|| self.find_pieces(id));
        state.last_download += 1;
        let number = state.last_download;
        let download = Download {
            number,
            format: format.to_owned(),
            written: 0,
        };
        state.downloads.insert(id.to_owned(), download);
        let same_format = pieces.into_iter().find(|pieces| pieces.format == format);
        let pieces = same_format.map(|pieces| pieces.pieces).unwrap_or_default();
        Some((number, pieces))
    }

    fn download_file(
        &self,
        id: &str,
        stream: &Stream,
        number: u64,
        pieces: &[Piece],
    ) -> Result<Finished, FetchError> {
        let path = self.audio_file(id);
        std::fs::create_dir_all(self.folder.join("audio"))?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .read(true)
            .open(&path)?;
        self.wait_for_others(&file, id, number)?;
        if is_deleted(&file) {
            return Err(FetchError::Stopped);
        }
        if let Some((format, size)) = self.finished(&file, id) {
            return Ok(Finished { file, format, size });
        }
        let status = format!("downloading:{}", stream.format);
        if !self.has_begun(id, &stream.format) {
            file.set_len(0)?;
        }
        std::fs::write(self.status_file(id), status)?;

        let mut written = file.metadata()?.len();
        // Start from what was already read, as far as it has no gaps.
        while let Some(piece) = pieces
            .iter()
            .find(|piece| piece.start <= written && piece.end > written)
        {
            let size = usize::try_from(piece.end - written).unwrap_or(0);
            let Some(data) = read_at(&piece.file, written - piece.start, size) else {
                break;
            };
            file.write_all_at(&data, written)?;
            written = piece.end;
        }
        self.retry(id, || {
            let total = self.download_rest(id, stream, &file, &mut written, number)?;
            if total.is_some_and(|total| total != written) || !is_whole(&file) {
                // Continuing would only add to the bad bytes.
                file.set_len(0)?;
                written = 0;
                return Err(FetchError::Failed("The download is damaged".into()));
            }
            // On disk before the status says so.
            file.sync_all()?;
            Ok(())
        })?;
        Ok(Finished {
            file,
            format: stream.format.clone(),
            size: written,
        })
    }

    /// Waits while another process downloads this track, such as the mount when this is the
    /// player.
    fn wait_for_others(&self, file: &File, id: &str, number: u64) -> Result<(), FetchError> {
        while is_locked(file) {
            self.record_progress(id, 0, number)?;
            self.tasks.sleep(LOCK_POLL);
        }
        Ok(())
    }

    /// The format and size of a track that another process has finished.
    fn finished(&self, file: &File, id: &str) -> Option<(String, u64)> {
        let (status, format) = read_status(&self.status_file(id))?;
        let size = file.metadata().ok()?.len();
        (status == Status::Complete && is_whole(file)).then_some((format, size))
    }

    /// Returns the size of the whole track, if the server says it.
    fn download_rest(
        &self,
        id: &str,
        stream: &Stream,
        file: &File,
        written: &mut u64,
        number: u64,
    ) -> Result<Option<u64>, FetchError> {
        let mut buffer = vec![0; BUFFER_SIZE];
        self.record_progress(id, *written, number)?;
        loop {
            let (body, total) = self.request(id, stream, *written, DOWNLOAD_STEP)?;
            let Some(mut body) = body else {
                return Ok(total);
            };
            let before = *written;
            loop {
                let count = body.read(&mut buffer)?;
                if count == 0 {
                    break;
                }
                // At its place, because an earlier attempt can have written a part of it.
                file.write_all_at(&buffer[..count], *written)?;
                *written += count as u64;
                self.record_progress(id, *written, number)?;
            }
            let received = *written - before;
            // Without a size, a short answer is the last one.
            if total.map_or(received < DOWNLOAD_STEP, |total| total <= *written) {
                return Ok(total);
            }
            if received == 0 {
                return Err(ended_early());
            }
        }
    }

    /// Lets readers use what is written so far. Fails when the download should end.
    fn record_progress(&self, id: &str, written: u64, number: u64) -> Result<(), FetchError> {
        let mut state = lock(&self.state);
        let download = state.current_download(id, number);
        let download = download.filter(|_| !self.tasks.stopping());
        download.ok_or(FetchError::Stopped)?.written = written;
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
enum Status {
    Complete,
    /// The file has the start of the track.
    Partial,
}

/// Locks a file, unless another process has done that. Some file systems know nothing about
/// locks, and there nobody waits.
fn is_locked(file: &File) -> bool {
    matches!(file.try_lock(), Err(TryLockError::WouldBlock))
}

/// Whether another process has deleted a file that is open here. Its name can belong to a new
/// one.
fn is_deleted(file: &File) -> bool {
    file.metadata().is_ok_and(|file| file.nlink() == 0)
}

/// Reads a status file. `None` means that nothing is known about the audio beside it.
fn read_status(path: &Path) -> Option<(Status, String)> {
    let text = std::fs::read_to_string(path).ok()?;
    let (status, format) = text.trim().split_once(':')?;
    let status = match status {
        "complete" => Status::Complete,
        "downloading" | "partial" | "interrupted" => Status::Partial,
        _ => return None,
    };
    Some((status, format.to_owned()))
}

/// Whether a track that should be finished has its end. If not, its status says so from now on,
/// because the size that shows it can be deleted.
fn check_end(audio: &File, status: &Path, format: &str) -> bool {
    // Before the file is read, so that nobody changes it afterwards.
    let is_free = !is_locked(audio);
    let is_whole = is_whole(audio);
    if is_free && !is_whole {
        let _noted = std::fs::write(status, format!("downloading:{format}"));
    }
    is_whole
}

fn size_key(id: &str) -> String {
    format!("filesize:{id}")
}

fn ended_early() -> FetchError {
    FetchError::Failed("The stream ended early".into())
}

fn parse_piece(file: PathBuf) -> Option<Piece> {
    let name = name_without(&file, ".part")?;
    let (start, end) = name.split_once('-')?;
    let (start, end) = (start.parse().ok()?, end.parse().ok()?);
    (start < end).then_some(Piece { start, end, file })
}

fn name_without(path: &Path, extension: &str) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    name.strip_suffix(extension).map(str::to_owned)
}

fn files(folder: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(folder).into_iter().flatten().flatten();
    entries.map(|entry| entry.path()).collect()
}

fn remove_folder(path: &Path) {
    match std::fs::remove_dir_all(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            warn!("Failed to delete {}: {error}", path.display());
        }
        _ => {}
    }
}

/// Reads exactly `size` bytes, or nothing.
fn read_at(path: &Path, offset: u64, size: usize) -> Option<Vec<u8>> {
    let mut data = vec![0; size];
    let read = File::open(path).and_then(|file| file.read_exact_at(&mut data, offset));
    read.ok().map(|()| data)
}

/// Whether a file starts like an M4A file does.
fn is_audio(file: &File) -> bool {
    let mut start = [0; 4096];
    let size = file.read_at(&mut start, 0).unwrap_or(0);
    size >= MIN_AUDIO_SIZE && start[..size].windows(4).any(|window| window == b"ftyp")
}

/// Whether a finished track is still there from its start to its end. An M4A file is made of
/// boxes, and each says how long it is.
fn is_whole(file: &File) -> bool {
    if !is_audio(file) {
        return false;
    }
    let read = |place| {
        let mut bytes = [0; 8];
        let read = file.read_exact_at(&mut bytes, place);
        read.ok().map(|()| bytes)
    };
    let end = file.metadata().map_or(0, |file| file.len());
    let mut place = 0;
    while place < end {
        let Some([a, b, c, d, kind @ ..]) = read(place) else {
            return false;
        };
        let size = match u32::from_be_bytes([a, b, c, d]) {
            // It goes on to the end, wherever that is.
            0 if kind == *b"mdat" => return true,
            // The real size does not fit there.
            1 => read(place + 8).map_or(0, u64::from_be_bytes),
            size => size.into(),
        };
        if size < 8 {
            return false;
        }
        place = place.saturating_add(size);
    }
    place == end
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::logging::tests::logged;
    use fake_youtube::{Answer, YouTube, audio, eventually};
    use std::collections::HashSet;
    use std::time::Instant;
    use tempfile::TempDir;

    const LONG: Duration = Duration::from_secs(20);

    struct Setup {
        youtube: YouTube,
        folder: TempDir,
        cache: Arc<AudioCache>,
    }

    impl AudioCache {
        /// Lets everybody wait who asks for something.
        pub fn pause(&self) -> impl Sized + '_ {
            lock(&self.state)
        }
    }

    fn open(folder: &TempDir) -> Arc<AudioCache> {
        let store = Arc::new(Store::open(&folder.path().join("cache.db")).unwrap());
        let (tasks, stats) = (Arc::default(), Arc::default());
        let folder = folder.path().to_owned();
        Arc::new(AudioCache::new(folder, store, tasks, stats, Duration::ZERO))
    }

    fn setup() -> Setup {
        let folder = tempfile::tempdir().unwrap();
        Setup {
            youtube: YouTube::new(),
            cache: open(&folder),
            folder,
        }
    }

    impl Setup {
        fn stream(&self, format: &str) -> Stream {
            Stream {
                url: format!("{}/audio/a", self.youtube.origin),
                format: format.into(),
                headers: vec![
                    ("User-Agent".into(), "Player".into()),
                    ("RANGE".into(), "bytes=7-".into()),
                    ("Accept-Encoding".into(), "gzip".into()),
                ],
            }
        }

        fn serve(&self, answers: Vec<Answer>) {
            self.youtube.set_answers("/audio/a", answers);
        }

        fn ranges(&self) -> Vec<String> {
            let requests = self.youtube.requests("/audio/a").into_iter();
            requests
                .map(|request| request.headers["range"].clone())
                .collect()
        }

        fn path(&self, name: &str) -> PathBuf {
            self.folder.path().join(name)
        }

        fn write(&self, name: &str, data: &[u8]) {
            let path = self.path(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, data).unwrap();
        }

        fn has(&self, data: &[u8], format: &str) {
            assert_eq!(std::fs::read(self.path("audio/a.m4a")).unwrap(), data);
            let status = std::fs::read_to_string(self.path("audio/a.status")).unwrap();
            assert_eq!(status, format!("complete:{format}"));
            assert!(self.cache.is_complete("a"));
            assert_eq!(self.cache.size("a", None), Some(data.len() as u64));
            assert!(!self.path("ranges/141/a").exists());
        }
    }

    #[test]
    fn fetch_asks_for_a_part_with_the_headers_of_the_player() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        let fetch = |offset, size| setup.cache.fetch("a", &setup.stream("141"), offset, size);
        assert_eq!(setup.cache.size("a", None), None);
        let part = |from: usize, to: usize| (data[from..to].to_vec(), Some(5000));
        assert_eq!(fetch(100, 50).unwrap(), part(100, 150));
        assert_eq!(setup.cache.size("a", None), Some(5000));
        assert_eq!(fetch(4990, 50).unwrap(), part(4990, 5000));
        assert_eq!(fetch(5000, 50).unwrap(), part(0, 0));
        assert_eq!(setup.cache.stats.get("range_416_eof"), 1);
        assert_eq!(
            setup.ranges(),
            ["bytes=100-149", "bytes=4990-5039", "bytes=5000-5049"]
        );
        let request = &setup.youtube.requests("/audio/a")[0];
        assert_eq!(request.headers["user-agent"], "Player");
        assert_eq!(request.headers["accept-encoding"], "identity");
        // Another run of the program knows the size too.
        assert_eq!(open(&setup.folder).size("a", None), Some(5000));
    }

    #[test]
    fn fetch_handles_a_server_without_ranges() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.serve(vec![Answer::WholeAudio(data.clone())]);
        let part = setup.cache.fetch("a", &setup.stream("141"), 100, 50);
        assert_eq!(part.unwrap(), (data[100..150].to_vec(), Some(5000)));
        assert_eq!(setup.cache.size("a", None), Some(5000));
        assert_eq!(open(&setup.folder).size("a", None), Some(5000));
    }

    #[test]
    fn a_folder_that_cannot_be_deleted_is_reported() {
        let setup = setup();
        assert!(logged(|| remove_folder(&setup.path("missing"))).is_empty());
        setup.write("file", b"");
        let file = setup.path("file");
        let lines = logged(|| remove_folder(&file));
        let expected = format!("Failed to delete {}: ", file.display());
        assert!(lines[0].starts_with(&expected), "{lines:?}");
    }

    #[test]
    fn a_repeated_request_waits_longer_each_time() {
        let setup = setup();
        let store = Arc::new(Store::open(&setup.path("other.db")).unwrap());
        let (tasks, stats) = (Arc::default(), Arc::default());
        let folder = setup.path("other");
        let delay = Duration::from_millis(100);
        let cache = AudioCache::new(folder, store, tasks, stats, delay);
        setup.serve(vec![Answer::Error(500, String::new())]);
        let start = Instant::now();
        cache.fetch("a", &setup.stream("141"), 0, 10).unwrap_err();
        assert!(start.elapsed() >= delay * 3);
        assert!(start.elapsed() < delay * 30);
    }

    #[test]
    fn every_download_has_its_own_number() {
        let setup = setup();
        let claim = |id: &str| setup.cache.claim(id, "141").unwrap().0;
        let first = claim("a");
        // The first one may still run, and must notice that it is not wanted anymore.
        setup.cache.clear();
        let numbers = HashSet::from([first, claim("a"), claim("b")]);
        assert_eq!(numbers.len(), 3);
    }

    #[test]
    fn fetch_repeats_what_failed_and_reports_what_cannot_work() {
        let setup = setup();
        let data = audio(5000, 1);
        let fetch = |answers| {
            let asked = setup.ranges().len();
            setup.serve(answers);
            let result = setup.cache.fetch("a", &setup.stream("141"), 0, 1000);
            (result, setup.ranges().len() - asked)
        };
        let error = |status| Answer::Error(status, String::new());
        let good = || Answer::Audio(data.clone());
        let expected = || Ok((data[..1000].to_vec(), Some(5000)));
        assert_eq!(
            fetch(vec![error(500), Answer::Nothing, good()]),
            (expected(), 3)
        );
        let cut = Answer::CutAudio(data.clone(), 10);
        assert_eq!(fetch(vec![cut, good()]), (expected(), 2));
        let failed = FetchError::Failed("HTTP 500".into());
        assert_eq!(fetch(vec![error(500)]), (Err(failed), 3));
        assert_eq!(fetch(vec![error(403)]), (Err(FetchError::Expired), 1));
        assert_eq!(fetch(vec![error(410)]), (Err(FetchError::Expired), 1));
        assert!(setup.cache.tasks.stop(LONG));
        assert_eq!(fetch(vec![error(500)]), (Err(FetchError::Stopped), 1));
    }

    #[test]
    fn errors_have_a_text() {
        assert_eq!(FetchError::Expired.to_string(), "the stream URL expired");
        assert_eq!(FetchError::Stopped.to_string(), "stopped");
        assert_eq!(
            FetchError::from(io::Error::other("full")).to_string(),
            "full"
        );
    }

    #[test]
    fn a_download_is_kept() {
        let setup = setup();
        // More than one request can carry.
        let data = audio(usize::try_from(DOWNLOAD_STEP).unwrap() + 1000, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        assert!(setup.cache.open("a").is_none());
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&data, "141");
        assert_eq!(
            setup.ranges(),
            ["bytes=0-10485759", "bytes=10485760-20971519"]
        );
        let (_, format) = setup.cache.open("a").unwrap();
        assert_eq!(format, "141");
        // Once is enough.
        setup.cache.download("a", &setup.stream("141")).unwrap();
        assert_eq!(setup.ranges().len(), 2);

        let again = open(&setup.folder);
        assert!(again.is_complete("a"));
        std::fs::remove_file(setup.path("audio/a.m4a")).unwrap();
        assert!(again.open("a").is_none());
        assert!(!again.is_complete("a"));
        assert!(!open(&setup.folder).is_complete("a"));
    }

    #[test]
    fn a_download_starts_from_what_is_on_disk() {
        let data = audio(5000, 1);
        let ask = |status: &str, start: &[u8]| {
            let setup = setup();
            setup.write("audio/a.m4a", start);
            setup.write("audio/a.status", status.as_bytes());
            setup.serve(vec![Answer::Audio(data.clone())]);
            setup.cache.download("a", &setup.stream("141")).unwrap();
            setup.has(&data, "141");
            setup.ranges()[0].clone()
        };
        for status in ["downloading:141", "partial:141", "interrupted:141\n"] {
            assert_eq!(ask(status, &data[..1000]), "bytes=1000-10486759");
        }
        for status in ["downloading:140", "failed", "failed:141", ""] {
            assert_eq!(ask(status, &data[..1000]), "bytes=0-10485759");
        }
    }

    #[test]
    fn a_download_uses_the_pieces_that_were_streamed() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.cache.keep("a", "141", 0, &data[..1000]);
        setup.cache.keep("a", "141", 900, &data[900..2000]);
        // After a gap.
        setup.cache.keep("a", "141", 2001, &data[2001..3000]);
        setup.cache.keep("a", "140", 2000, b"another format");
        setup.serve(vec![Answer::Audio(data.clone())]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&data, "141");
        assert!(!setup.path("ranges/140/a").exists());
        assert_eq!(setup.ranges(), ["bytes=2000-10487759"]);
    }

    #[test]
    fn a_download_survives_pieces_that_disappeared() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.cache.keep("a", "141", 0, &data[..1000]);
        std::fs::remove_dir_all(setup.path("ranges")).unwrap();
        setup.serve(vec![Answer::Audio(data.clone())]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&data, "141");
    }

    #[test]
    fn a_whole_track_on_disk_only_needs_its_size() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.cache.keep("a", "141", 0, &data);
        setup.serve(vec![Answer::Audio(data.clone())]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&data, "141");
        assert_eq!(setup.ranges(), ["bytes=5000-10490759"]);
    }

    #[test]
    fn a_download_continues_after_a_cut() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.serve(vec![
            Answer::CutAudio(data.clone(), 1000),
            Answer::ShortAudio(data.clone(), 500),
            Answer::Audio(data.clone()),
        ]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&data, "141");
        let ranges = setup.ranges();
        assert_eq!(ranges.len(), 3);
        // Nothing that arrived is asked for again.
        assert_eq!(ranges[1], "bytes=1000-10486759");
        assert_eq!(ranges[2], "bytes=1500-10487259");
    }

    #[test]
    fn a_track_that_lost_its_end_gets_it_back() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.write("audio/a.m4a", &data[..3000]);
        setup.write("audio/a.status", b"complete:141");
        setup.cache.store.set("filesize:a", 5000);
        setup.cache.reload();
        let read = setup.cache.read("a", None, 1000, 2000);
        assert_eq!(read, Some((data[1000..3000].to_vec(), "141".into())));
        setup.serve(vec![Answer::Audio(data.clone())]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&data, "141");
        assert_eq!(setup.ranges(), ["bytes=3000-10488759"]);
    }

    #[test]
    fn a_refresh_does_not_cut_a_download() {
        let setup = setup();
        let data = audio(15_000_000, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        let (cache, stream) = (Arc::clone(&setup.cache), setup.stream("141"));
        let download = std::thread::spawn(move || cache.download("a", &stream));
        while !download.is_finished() {
            setup.cache.store.clear();
            setup.cache.reload();
        }
        download.join().unwrap().unwrap();
        setup.has(&data, "141");
        // Saved too, whatever the refresh deleted.
        setup.cache.reload();
        assert_eq!(setup.cache.size("a", None), Some(15_000_000));
    }

    #[test]
    fn a_download_without_a_known_size_can_have_several_steps() {
        let setup = setup();
        // A full answer does not say whether there is more.
        let data = audio(usize::try_from(DOWNLOAD_STEP).unwrap(), 1);
        setup.serve(vec![Answer::UnsizedAudio(data.clone())]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&data, "141");
        assert_eq!(setup.ranges().len(), 2);
    }

    #[test]
    fn a_download_writes_over_what_a_failed_write_left() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        let (number, _) = setup.cache.claim("a", "141").unwrap();
        // The first 1000 bytes were counted, and then the disk was full after 200 more.
        setup.write("part", &data[..1200]);
        let mut options = OpenOptions::new();
        let file = options.read(true).write(true).open(setup.path("part"));
        let file = file.unwrap();
        let mut written = 1000;
        let stream = setup.stream("141");
        let rest = setup
            .cache
            .download_rest("a", &stream, &file, &mut written, number);
        assert_eq!((rest, written), (Ok(Some(5000)), 5000));
        assert!(std::fs::read(setup.path("part")).unwrap() == data);
    }

    #[test]
    fn a_finished_track_keeps_its_size() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        // Someone who started earlier still streams the smaller format.
        setup.serve(vec![Answer::Audio(audio(3000, 2))]);
        setup
            .cache
            .fetch("a", &setup.stream("140"), 0, 100)
            .unwrap();
        setup.has(&data, "141");
        assert_eq!(open(&setup.folder).size("a", None), Some(5000));
    }

    #[test]
    fn an_answer_that_ends_early_is_not_the_end_of_the_track() {
        let setup = setup();
        let data = audio(5000, 1);
        let short = |size| Answer::ShortAudio(data.clone(), size);
        setup.serve(vec![short(0), short(99), short(100)]);
        let fetch = |offset, size| setup.cache.fetch("a", &setup.stream("141"), offset, size);
        let part = |from: usize, to: usize| (data[from..to].to_vec(), Some(5000));
        assert_eq!(fetch(1000, 100).unwrap(), part(1000, 1100));
        assert_eq!(setup.ranges().len(), 3);
        assert_eq!(fetch(4950, 100).unwrap(), part(4950, 5000));
        assert_eq!(setup.ranges().len(), 4);
        setup.serve(vec![short(0)]);
        assert_eq!(fetch(1000, 100), Err(ended_early()));
    }

    #[test]
    fn a_damaged_download_starts_over() {
        let setup = setup();
        let data = audio(5000, 1);
        // Too long, so it cannot be this track.
        setup.write("audio/a.m4a", &audio(6000, 2));
        setup.write("audio/a.status", b"downloading:141");
        setup.serve(vec![Answer::Audio(data.clone())]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&data, "141");
        assert_eq!(setup.ranges(), ["bytes=6000-10491759", "bytes=0-10485759"]);
    }

    #[test]
    fn a_page_is_not_audio() {
        let setup = setup();
        setup.serve(vec![Answer::Audio(vec![b'x'; 5000])]);
        let result = setup.cache.download("a", &setup.stream("141"));
        let error = FetchError::Failed("The download is damaged".into());
        assert_eq!(result, Err(error));
        assert!(!setup.cache.is_complete("a"));
        assert_eq!(setup.ranges().len(), 3);
        // Another try is allowed, and nothing bad is left.
        setup.serve(vec![Answer::Audio(audio(5000, 1))]);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.has(&audio(5000, 1), "141");
    }

    #[test]
    fn audio_has_a_minimum_size_and_a_mark_near_the_start() {
        let check = |data: &[u8]| {
            let file = tempfile::tempfile().unwrap();
            file.write_all_at(data, 0).unwrap();
            is_audio(&file)
        };
        assert!(check(&audio(100, 1)));
        assert!(!check(&audio(99, 1)));
        assert!(!check(b""));
        let at = |position: usize| {
            let mut data = vec![0; 5000];
            data[position..position + 4].copy_from_slice(b"ftyp");
            check(&data)
        };
        assert!(at(4092));
        assert!(!at(4093));
    }

    #[test]
    fn an_answer_without_progress_is_a_failure() {
        let setup = setup();
        setup.serve(vec![Answer::ShortAudio(audio(5000, 1), 0)]);
        let result = setup.cache.download("a", &setup.stream("141"));
        assert_eq!(
            result,
            Err(FetchError::Failed("The stream ended early".into()))
        );
        assert_eq!(setup.ranges().len(), 3);
    }

    #[test]
    fn a_failed_download_can_be_read_and_continued() {
        let setup = setup();
        let data = audio(5000, 1);
        let refused = Answer::Error(403, String::new());
        setup.serve(vec![Answer::ShortAudio(data.clone(), 1000), refused]);
        let result = setup.cache.download("a", &setup.stream("141"));
        assert_eq!(result, Err(FetchError::Expired));
        for cache in [&setup.cache, &open(&setup.folder)] {
            let read = cache.read("a", None, 200, 300);
            assert_eq!(read, Some((data[200..500].to_vec(), "141".into())));
            assert_eq!(cache.read("a", None, 900, 200), None);
        }
    }

    #[test]
    fn a_download_can_be_read_while_it_runs() {
        let setup = setup();
        let data = audio(usize::try_from(DOWNLOAD_STEP).unwrap() * 3, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        let wait = |cache: &AudioCache, format: Option<&str>| {
            eventually("the start of the track", || {
                cache.read("a", format, 0, 1000).is_some()
            });
        };
        let (cache, stream) = (Arc::clone(&setup.cache), setup.stream("141"));
        let step = usize::try_from(DOWNLOAD_STEP).unwrap();
        setup.youtube.hold_audio(Some(step));
        let thread = std::thread::spawn(move || cache.download("a", &stream));
        wait(&setup.cache, Some("141"));
        assert!(!setup.cache.is_complete("a"));
        let read = |format, offset, size| setup.cache.read("a", format, offset, size);
        assert_eq!(
            read(None, 100, 50),
            Some((data[100..150].to_vec(), "141".into()))
        );
        assert_eq!(read(Some("140"), 100, 50), None);
        assert_eq!(read(None, data.len() as u64 - 50, 50), None);
        // What was read once must not hide what came later.
        setup.youtube.hold_audio(Some(2 * step));
        eventually("the second part", || {
            read(None, DOWNLOAD_STEP + 100, 50).is_some()
        });
        assert!(!setup.cache.is_complete("a"));
        // A second download leaves the first alone, and streamed bytes are not needed.
        setup.cache.download("a", &setup.stream("141")).unwrap();
        setup.cache.keep("a", "141", 0, b"streamed");
        assert!(!setup.path("ranges").exists());
        setup.cache.keep_format("a", "140");
        setup.youtube.hold_audio(None);
        thread.join().unwrap().unwrap();
        setup.has(&data, "141");
    }

    #[test]
    fn clearing_the_cache_ends_downloads() {
        let setup = setup();
        setup.write("ranges/141/b/0-3.part", b"abc");
        let step = usize::try_from(DOWNLOAD_STEP).unwrap();
        setup.serve(vec![Answer::Audio(audio(step * 2, 1))]);
        setup.youtube.hold_audio(Some(step));
        let (cache, stream) = (Arc::clone(&setup.cache), setup.stream("141"));
        let thread = std::thread::spawn(move || cache.download("a", &stream));
        eventually("the start of the track", || {
            setup.cache.read("a", None, 0, 1000).is_some()
        });
        setup.cache.clear();
        setup.youtube.hold_audio(None);
        assert_eq!(thread.join().unwrap(), Err(FetchError::Stopped));
        assert!(!setup.cache.is_complete("a"));
        assert!(!setup.path("audio").exists());
        assert!(!setup.path("ranges").exists());
    }

    /// Starts a download that waits after its first request.
    fn start(setup: &Setup) -> (Vec<u8>, std::thread::JoinHandle<Result<(), FetchError>>) {
        let step = usize::try_from(DOWNLOAD_STEP).unwrap();
        let data = audio(step + 1000, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        setup.youtube.hold_audio(Some(step));
        let (cache, stream) = (Arc::clone(&setup.cache), setup.stream("141"));
        let thread = std::thread::spawn(move || cache.download("a", &stream));
        eventually("the second request", || setup.ranges().len() == 2);
        (data, thread)
    }

    #[test]
    fn processes_share_what_they_download() {
        let setup = setup();
        let (second, third) = (open(&setup.folder), open(&setup.folder));
        let (data, first) = start(&setup);
        let (cache, stream) = (Arc::clone(&second), setup.stream("140"));
        let waiting = std::thread::spawn(move || cache.download("a", &stream));
        eventually("the second download", || second.is_downloading("a"));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!waiting.is_finished());
        setup.youtube.hold_audio(None);
        first.join().unwrap().unwrap();
        waiting.join().unwrap().unwrap();
        third.download("a", &setup.stream("140")).unwrap();
        setup.has(&data, "141");
        for other in [second, third] {
            assert_eq!(other.open("a").unwrap().1, "141");
            assert_eq!(other.size("a", None), Some(data.len() as u64));
        }
        assert_eq!(setup.ranges().len(), 2);
    }

    #[test]
    fn nobody_has_to_wait_for_another_process() {
        let setup = setup();
        let second = open(&setup.folder);
        let (_, first) = start(&setup);
        let (cache, stream) = (Arc::clone(&second), setup.stream("141"));
        let waiting = std::thread::spawn(move || cache.download("a", &stream));
        eventually("the second download", || second.is_downloading("a"));
        assert!(second.tasks.stop(LONG));
        assert_eq!(waiting.join().unwrap(), Err(FetchError::Stopped));
        setup.youtube.hold_audio(None);
        first.join().unwrap().unwrap();
    }

    #[test]
    fn a_track_that_another_process_finished_in_another_format_stays() {
        for (is_dropped, format) in [(false, "141"), (false, "140"), (true, "")] {
            let setup = setup();
            let second = open(&setup.folder);
            let data = audio(5000, 1);
            setup.serve(vec![Answer::Audio(data.clone())]);
            setup.cache.download("a", &setup.stream("140")).unwrap();
            // The other format is larger, and it can be the one that streams now.
            second.set_size("a", "141", 9000);
            assert!(open(&setup.folder).is_complete("a"));
            if is_dropped {
                second.keep_format("a", "141");
            } else {
                second.download("a", &setup.stream(format)).unwrap();
            }
            setup.has(&data, "140");
            assert_eq!(second.open("a").unwrap().1, "140");
            assert_eq!(second.size("a", None), Some(5000));
            assert_eq!(setup.ranges().len(), 1);
            // Whoever comes later knows the right size too.
            assert!(open(&setup.folder).is_complete("a"));
        }
    }

    #[test]
    fn nobody_deletes_what_another_process_downloads() {
        let setup = setup();
        let second = open(&setup.folder);
        let (data, first) = start(&setup);
        assert_eq!(second.read("a", None, 0, 100).unwrap().1, "141");
        second.keep_format("a", "140");
        // It starts again in its own format, without that file.
        assert_eq!(second.read("a", None, 0, 100), None);
        second.keep("a", "140", 0, b"streamed");
        let streamed = Some((b"stream".to_vec(), "140".to_owned()));
        assert_eq!(second.read("a", None, 0, 6), streamed);
        setup.youtube.hold_audio(None);
        first.join().unwrap().unwrap();
        setup.has(&data, "141");
        second.download("a", &setup.stream("140")).unwrap();
        assert_eq!(second.open("a").unwrap().1, "141");
        assert_eq!(setup.ranges().len(), 2);
    }

    #[test]
    fn a_finished_track_that_is_damaged_is_downloaded_again() {
        let data = audio(5000, 1);
        let (half, silence) = (&data[..3000], &[0; 5000]);
        for (status, size, kept) in [
            ("complete:141", 5000, half),
            ("complete:140", 5000, half),
            ("complete:140", 9, half),
            ("complete:141", 5000, silence),
        ] {
            for is_dropped in [false, true] {
                let setup = setup();
                setup.write("audio/a.m4a", kept);
                setup.write("audio/a.status", status.as_bytes());
                setup.cache.store.set("filesize:a", size);
                setup.serve(vec![Answer::Audio(data.clone())]);
                if is_dropped {
                    setup.cache.keep_format("a", "139");
                    assert!(!setup.cache.is_complete("a"), "{status}");
                }
                setup.cache.download("a", &setup.stream("141")).unwrap();
                setup.has(&data, "141");
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn open_files() -> Vec<PathBuf> {
        let open = files(Path::new("/proc/self/fd")).into_iter();
        open.filter_map(|file| std::fs::read_link(file).ok())
            .collect()
    }

    #[cfg(target_os = "macos")]
    fn open_files() -> Vec<PathBuf> {
        let mut lsof = std::process::Command::new("/usr/sbin/lsof");
        let output = lsof.args(["-Fn", "-p", &std::process::id().to_string()]);
        let output = String::from_utf8(output.output().unwrap().stdout).unwrap();
        let names = output.lines().filter_map(|line| line.strip_prefix('n'));
        names.map(PathBuf::from).collect()
    }

    #[test]
    fn a_download_into_a_deleted_file_is_not_a_finished_track() {
        let setup = setup();
        let second = open(&setup.folder);
        let (_, first) = start(&setup);
        let (cache, stream) = (Arc::clone(&second), setup.stream("141"));
        let waiting = std::thread::spawn(move || cache.download("a", &stream));
        let path = setup.path("audio/a.m4a").canonicalize().unwrap();
        eventually("the second download", || {
            let open = open_files().into_iter();
            open.filter(|file| *file == path).count() == 2
        });
        // Another process clears the cache, and starts with this track again.
        open(&setup.folder).clear();
        setup.write("audio/a.m4a", &audio(5000, 2)[..3000]);
        setup.write("audio/a.status", b"downloading:140");
        setup.youtube.hold_audio(None);
        for download in [first, waiting] {
            assert_eq!(download.join().unwrap(), Err(FetchError::Stopped));
        }
        assert_eq!(setup.ranges().len(), 2);
        let status = std::fs::read_to_string(setup.path("audio/a.status")).unwrap();
        assert_eq!(status, "downloading:140");
        for cache in [&setup.cache, &second, &open(&setup.folder)] {
            assert!(!cache.is_complete("a") && !cache.is_downloading("a"));
        }
    }

    #[test]
    fn a_download_that_another_one_wrote_into_starts_over() {
        let setup = setup();
        let (data, download) = start(&setup);
        // Earlier versions do not notice that someone else is at it.
        let other = File::create(setup.path("audio/a.m4a")).unwrap();
        other.write_all_at(&audio(4000, 2), 0).unwrap();
        setup.youtube.hold_audio(None);
        download.join().unwrap().unwrap();
        setup.has(&data, "141");
    }

    #[test]
    fn a_track_without_its_end_stays_unfinished() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.write("audio/a.m4a", &data[..3000]);
        setup.write("audio/a.status", b"complete:141");
        setup.cache.store.set("filesize:a", 5000);
        let status = || std::fs::read_to_string(setup.path("audio/a.status")).unwrap();
        // Another process can be about to change it.
        let other = File::open(setup.path("audio/a.m4a")).unwrap();
        assert!(!is_locked(&other));
        assert!(!open(&setup.folder).is_complete("a"));
        assert_eq!(status(), "complete:141");
        drop(other);
        assert!(!open(&setup.folder).is_complete("a"));
        assert_eq!(status(), "downloading:141");
        std::fs::write(setup.path("audio/a.status"), "complete:141").unwrap();
        note_cut_off(setup.folder.path(), &setup.cache.store);
        assert_eq!(status(), "downloading:141");
        // A refresh forgets how large it is.
        setup.cache.store.clear();
        let cache = open(&setup.folder);
        assert!(!cache.is_complete("a"));
        setup.serve(vec![Answer::Audio(data.clone())]);
        cache.download("a", &setup.stream("141")).unwrap();
        assert_eq!(setup.ranges(), ["bytes=3000-10488759"]);
        setup.cache.reload();
        setup.has(&data, "141");
    }

    #[test]
    fn stopping_ends_downloads() {
        let setup = setup();
        setup.serve(vec![Answer::Audio(audio(5000, 1))]);
        assert!(setup.cache.tasks.stop(LONG));
        let result = setup.cache.download("a", &setup.stream("141"));
        assert_eq!(result, Err(FetchError::Stopped));
        assert!(setup.ranges().is_empty());
    }

    #[test]
    fn pieces_answer_reads_inside_them() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.cache.keep("a", "141", 1000, &data[1000..2000]);
        let read = |format, offset: usize, size| {
            let read = setup.cache.read("a", format, offset as u64, size);
            read.map(|(read, format)| {
                assert_eq!(read, data[offset..offset + read.len()]);
                (read.len(), format)
            })
        };
        let whole = |size| Some((size, "141".to_owned()));
        assert_eq!(read(None, 1000, 1000), whole(1000));
        assert_eq!(read(Some("141"), 1500, 500), whole(500));
        assert_eq!(read(Some("140"), 1500, 500), None);
        assert_eq!(read(None, 999, 10), None);
        assert_eq!(read(None, 1500, 501), None);
        // Unless the track ends there.
        setup.cache.set_size("a", "141", 2000);
        assert_eq!(read(None, 1500, 501), whole(500));
        assert_eq!(read(None, 2000, 10), None);
        let names = files(&setup.path("ranges/141/a"));
        assert_eq!(names, [setup.path("ranges/141/a/1000-2000.part")]);
    }

    #[test]
    fn a_piece_is_kept_once() {
        let setup = setup();
        for _ in 0..2 {
            setup.cache.keep("a", "141", 0, b"abc");
        }
        setup.cache.keep("a", "141", 3, b"");
        setup.cache.keep("a", "251", 0, b"abc");
        assert_eq!(setup.cache.stats.get("range_cache_writes"), 1);
        assert!(!setup.path("ranges/251").exists());
    }

    #[test]
    fn a_full_disk_does_not_stop_the_music() {
        let setup = setup();
        setup.write("ranges", b"a file where a folder should be");
        setup.cache.keep("a", "141", 0, b"abc");
        assert_eq!(setup.cache.read("a", None, 0, 3), None);
        assert_eq!(setup.cache.stats.get("range_cache_writes"), 0);
    }

    #[test]
    fn a_size_that_nobody_tells_is_found_by_reading() {
        let setup = setup();
        let data = audio(5000, 1);
        setup.serve(vec![Answer::UnsizedAudio(data.clone())]);
        let part = setup.cache.fetch("a", &setup.stream("141"), 100, 50);
        assert_eq!(part.unwrap(), (data[100..150].to_vec(), None));
        assert_eq!(setup.cache.size("a", None), None);
        setup.cache.download("a", &setup.stream("141")).unwrap();
        assert!(std::fs::read(setup.path("audio/a.m4a")).unwrap() == data);
        assert!(setup.cache.is_complete("a"));
    }

    #[test]
    fn a_part_in_an_unknown_format_is_ignored() {
        let setup = setup();
        setup.write("audio/a.m4a", b"abc");
        setup.write("audio/a.status", b"partial:251");
        assert_eq!(setup.cache.read("a", None, 0, 3), None);
    }

    #[test]
    fn what_cannot_be_deleted_is_left_alone() {
        let setup = setup();
        setup.write("ranges", b"a file where a folder should be");
        setup.cache.clear();
        assert!(setup.path("ranges").exists());
    }

    #[test]
    fn deleted_pieces_are_noticed() {
        let setup = setup();
        setup.cache.keep("a", "141", 0, b"abc");
        let file = setup.path("ranges/141/a/0-3.part");
        std::fs::remove_file(&file).unwrap();
        assert_eq!(setup.cache.read("a", None, 0, 3), None);
        setup.write("ranges/141/a/0-3.part", b"abc");
        assert!(setup.cache.read("a", None, 0, 3).is_some());
    }

    #[test]
    fn pieces_of_another_format_can_be_dropped() {
        let setup = setup();
        setup.write("ranges/140/a/0-3.part", b"abc");
        setup.write("audio/a.m4a", b"abc");
        setup.write("audio/a.status", b"partial:140");
        assert!(setup.cache.read("a", None, 0, 3).is_some());
        setup.cache.set_size("a", "140", 3);
        setup.cache.keep_format("a", "141");
        assert_eq!(setup.cache.read("a", None, 0, 3), None);
        // The other format has another size.
        assert_eq!(setup.cache.size("a", None), None);
        setup.cache.reload();
        assert_eq!(setup.cache.size("a", None), None);
        assert!(!setup.path("ranges/140/a").exists());
        assert!(!setup.path("audio/a.status").exists());
        assert_eq!(std::fs::read(setup.path("audio/a.m4a")).unwrap(), b"");

        // A finished track stays.
        setup.write("audio/b.m4a", b"abc");
        setup.write("audio/b.status", b"complete:140");
        setup.cache.reload();
        setup.cache.keep_format("b", "141");
        assert_eq!(setup.cache.size("b", None), Some(3));
        assert!(setup.cache.open("b").is_some());
        assert_eq!(std::fs::read(setup.path("audio/b.m4a")).unwrap(), b"abc");
        // Nothing to keep for a finished track.
        setup.cache.keep("b", "140", 0, b"abc");
        assert_eq!(setup.cache.stats.get("range_cache_writes"), 0);
    }

    #[test]
    fn pieces_of_the_same_format_stay() {
        let setup = setup();
        let read = |id, format| setup.cache.read(id, Some(format), 0, 3).is_some();
        // The size can be about any format, because an earlier version saved it.
        for id in ["a", "b"] {
            setup.cache.store.set(&format!("filesize:{id}"), 9);
        }
        setup.cache.reload();
        setup.cache.keep("a", "140", 0, b"abc");
        setup.cache.keep_format("a", "140");
        assert!(read("a", "140"));
        assert_eq!(setup.cache.size("a", Some("140")), Some(9));
        setup.cache.keep("a", "141", 0, b"abcd");
        setup.cache.keep_format("a", "140");
        assert!(read("a", "140") && !read("a", "141"));
        assert!(setup.path("ranges/140/a").exists());
        assert!(!setup.path("ranges/141/a").exists());
        assert_eq!(setup.cache.size("a", None), None);
        assert!(setup.cache.store.get("filesize:a").is_none());

        // The same is true for the start of a track.
        setup.write("ranges/141/b/0-3.part", b"abc");
        setup.write("audio/b.m4a", b"abc");
        setup.write("audio/b.status", b"partial:140");
        setup.cache.keep_format("b", "140");
        assert_eq!(setup.cache.size("b", None), None);
        assert!(!setup.path("ranges/141/b").exists());
        assert!(read("b", "140"));
        assert_eq!(std::fs::read(setup.path("audio/b.m4a")).unwrap(), b"abc");
        assert!(setup.path("audio/b.status").exists());

        // A size that is about this format stays, whatever goes.
        setup.cache.keep("c", "140", 0, b"abc");
        setup.cache.keep("c", "141", 0, b"abcd");
        setup.cache.set_size("c", "140", 3);
        setup.cache.keep_format("c", "140");
        assert!(!read("c", "141"));
        assert_eq!(setup.cache.size("c", None), Some(3));
        assert_eq!(open(&setup.folder).size("c", Some("140")), Some(3));
    }

    #[test]
    fn a_size_belongs_to_a_format() {
        let setup = setup();
        let known = |cache: &AudioCache| {
            [None, Some("140"), Some("141")].map(|format| cache.size("a", format))
        };
        for (format, bytes) in [("140", 3), ("141", 3), ("141", 4)] {
            setup.cache.set_size("a", format, bytes);
            let is_140 = (format == "140").then_some(bytes);
            let expected = [Some(bytes), is_140, Some(bytes).xor(is_140)];
            assert_eq!(known(&setup.cache), expected);
            assert_eq!(known(&open(&setup.folder)), expected);
        }
        // Whoever knows it gets the file with this size, or nothing.
        setup.cache.keep("a", "140", 0, b"abc");
        assert_eq!(setup.cache.read("a", None, 0, 3), None);
        assert!(setup.cache.read("a", Some("140"), 0, 3).is_some());
        // The end of the other one is not the end of this one.
        setup.cache.set_size("a", "141", 3);
        assert_eq!(setup.cache.read("a", Some("140"), 0, 9), None);
        setup.cache.set_size("a", "140", 3);
        assert!(setup.cache.read("a", None, 0, 9).is_some());

        // It is not about a file that streams in another format, also without any pieces.
        setup.cache.set_size("b", "140", 3);
        setup.cache.keep_format("b", "141");
        assert_eq!(setup.cache.size("b", None), None);
        assert_eq!(open(&setup.folder).size("b", None), None);
    }

    #[test]
    fn a_track_that_another_process_has_in_another_format_is_not_cut_off() {
        let setup = setup();
        let player = open(&setup.folder);
        setup.cache.keep("a", "140", 0, b"abc");
        setup.cache.set_size("a", "140", 3);
        // The other one finds a better one, and downloads all of it.
        player.keep_format("a", "141");
        let data = audio(5000, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        player.download("a", &setup.stream("141")).unwrap();
        for _ in 0..2 {
            assert_eq!(setup.cache.read("a", Some("140"), 0, 3), None);
        }
        assert_eq!(setup.cache.size("a", None), Some(5000));
        let (read, format) = setup.cache.read("a", None, 0, 5000).unwrap();
        assert!(read == data && format == "141");
    }

    #[test]
    fn a_track_that_another_process_finished_plays_without_a_network() {
        let setup = setup();
        let player = open(&setup.folder);
        setup.cache.set_size("a", "141", 3);
        // Nothing is on disk yet, which it can remember.
        assert_eq!(setup.cache.read("a", None, 0, 3), None);
        let data = audio(5000, 1);
        setup.serve(vec![Answer::Audio(data.clone())]);
        player.download("a", &setup.stream("140")).unwrap();
        let (read, format) = setup.cache.read("a", None, 0, 5000).unwrap();
        assert!(read == data && format == "140");
        assert!(setup.cache.is_complete("a"));
        assert_eq!(setup.cache.size("a", None), Some(5000));
    }

    #[test]
    fn finding_a_finished_track_does_not_use_the_database() {
        let setup = setup();
        setup.cache.keep("a", "141", 9, b"left");
        setup.write("audio/a.m4a", &audio(5000, 1));
        setup.write("audio/a.status", b"complete:140");
        assert!(setup.cache.read("a", None, 0, 3).is_some());
        assert!(!setup.path("ranges/141/a").exists());
        // It could be busy, and the music would wait.
        assert!(setup.cache.store.get("filesize:a").is_none());
    }

    #[test]
    fn a_track_that_downloads_here_is_not_looked_for() {
        let setup = setup();
        setup.write("audio/a.m4a", &audio(5000, 1));
        setup.write("audio/a.status", b"complete:140");
        let download = Download {
            number: 1,
            format: "141".into(),
            written: 0,
        };
        lock(&setup.cache.state)
            .downloads
            .insert("a".into(), download);
        assert_eq!(setup.cache.read("a", Some("141"), 0, 3), None);
        assert!(!setup.cache.is_complete("a"));
    }

    #[test]
    fn a_download_that_lost_its_file_is_not_read() {
        let setup = setup();
        setup.write("audio/a.m4a", b"abcdef");
        setup.write("audio/a.status", b"downloading:140");
        let download = Download {
            number: 1,
            format: "140".into(),
            written: 6,
        };
        lock(&setup.cache.state)
            .downloads
            .insert("a".into(), download);
        let read = || setup.cache.read("a", Some("140"), 0, 3);
        assert_eq!(read(), Some((b"abc".to_vec(), "140".into())));
        // Another process deletes everything, and begins again.
        setup.write("audio/a.status", b"downloading:141");
        assert_eq!(read(), None);
    }

    #[test]
    fn a_start_that_another_process_replaced_is_not_used() {
        let setup = setup();
        setup.write("audio/a.m4a", b"abcdef");
        setup.write("audio/a.status", b"downloading:141");
        setup.cache.keep("a", "141", 6, b"ghi");
        let read = |offset| setup.cache.read("a", Some("141"), offset, 3);
        assert_eq!(read(0), Some((b"abc".to_vec(), "141".into())));
        // The other one gets another format, and begins again.
        setup.write("audio/a.status", b"downloading:140");
        setup.write("audio/a.m4a", b"ABCDEF");
        // This one is only about the 141 file.
        assert_eq!(read(6), Some((b"ghi".to_vec(), "141".into())));
        for _ in 0..2 {
            assert_eq!(read(0), None);
        }
        let new = setup.cache.read("a", None, 0, 3);
        assert_eq!(new, Some((b"ABC".to_vec(), "140".into())));
    }

    #[test]
    fn a_size_that_another_process_saved_since_is_kept() {
        let setup = setup();
        setup.cache.keep("a", "140", 0, b"abc");
        setup.cache.set_size("a", "140", 3);
        let player = open(&setup.folder);
        player.keep_format("a", "141");
        player.set_size("a", "141", 5000);
        setup.cache.keep_format("a", "141");
        assert_eq!(setup.cache.size("a", None), None);
        assert_eq!(open(&setup.folder).size("a", None), Some(5000));
    }

    #[test]
    fn a_busy_database_does_not_stop_the_music() {
        let setup = setup();
        setup.cache.set_size("a", "140", 3);
        let other = rusqlite::Connection::open(setup.path("cache.db")).unwrap();
        let acts: [fn(&AudioCache); 2] = [
            |cache| cache.keep_format("a", "141"),
            |cache| cache.set_size("a", "141", 4),
        ];
        for (act, size) in acts.into_iter().zip([None, Some(4)]) {
            other.execute_batch("BEGIN IMMEDIATE").unwrap();
            let cache = Arc::clone(&setup.cache);
            let thread = std::thread::spawn(move || act(&cache));
            eventually("the size", || setup.cache.size("a", None) == size);
            // It still waits, and nobody else does.
            assert!(!thread.is_finished());
            other.execute_batch("COMMIT").unwrap();
            thread.join().unwrap();
            assert_eq!(open(&setup.folder).size("a", None), size);
        }
    }

    #[test]
    fn reload_trusts_complete_files_only() {
        let setup = setup();
        for (id, status) in [
            ("good", "complete:141"),
            ("new", "complete:141"),
            ("longer", "complete:141"),
            ("whole", "complete:140"),
            ("cut", "complete:141"),
            ("half", "downloading:141"),
            ("odd", "complete"),
        ] {
            setup.write(&format!("audio/{id}.m4a"), b"audio");
            setup.write(&format!("audio/{id}.status"), status.as_bytes());
        }
        setup.write("audio/gone.status", b"complete:141");
        setup.cache.store.set("filesize:good", 5);
        setup.cache.store.set("filesize:longer", 4);
        setup.cache.store.set("filesize:cut", 6);
        // About another format.
        setup.cache.store.set("filesize:whole", 9000);
        setup.write("audio/whole.m4a", &audio(5000, 1));
        setup.cache.store.set("filesize:other", 7);
        setup.cache.reload();
        let complete = |id: &&str| setup.cache.is_complete(id);
        let all = [
            "good", "new", "longer", "whole", "cut", "half", "odd", "gone",
        ];
        let trusted: Vec<_> = all.into_iter().filter(complete).collect();
        assert_eq!(trusted, ["good", "new", "longer", "whole"]);
        assert_eq!(setup.cache.size("whole", None), Some(5000));
        for id in ["good", "new", "longer"] {
            assert_eq!(setup.cache.size(id, None), Some(5));
        }
        assert_eq!(setup.cache.size("cut", None), Some(6));
        assert_eq!(setup.cache.size("other", None), Some(7));
        assert_eq!(setup.cache.size("half", None), None);
    }

    #[test]
    fn a_whole_file_ends_with_its_last_box() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("a.m4a");
        let is_whole = |data: &[u8]| {
            std::fs::write(&path, data).unwrap();
            super::is_whole(&File::open(&path).unwrap())
        };
        let data = audio(5000, 1);
        assert!(is_whole(&data));
        let more = |more: &[u8]| [&data, more].concat();
        for (end, expected) in [
            (b"\0\0\0\x08free".as_slice(), true),
            (b"\0\0\0\x0amoofab", true),
            (b"\0\0\0\x0amoofa", false),
            (b"\0\0\0\x0amoofabc", false),
            // Not enough for a box.
            (b"\0\0\0\x04\0\0\0\x08free", false),
            (b"\0\0\0\x07free", false),
            (b"\0\0\0\x07fre", false),
            (b"\0\0\0\x01mdat\0\0\0", false),
            (b"\0\0\0\x01mdat\0\0\0\0\0\0\0\x12ab", true),
            (b"\0\0\0\x01mdat\0\0\0\0\0\0\0\x12a", false),
            (b"\0\0\0\x01mdat\xff\xff\xff\xff\xff\xff\xff\xff", false),
            (b"\0\0\0\0mdatabc", true),
            // The disk was not ready.
            (&[0; 100], false),
        ] {
            assert_eq!(is_whole(&more(end)), expected, "{end:?}");
        }
        for size in [0, 4, 28, 200, 4999] {
            assert!(!is_whole(&data[..size]), "{size}");
        }
        assert!(!is_whole(&[0; 5000]));
        assert!(!is_whole(&audio(99, 1)) && is_whole(&audio(100, 1)));
    }

    #[test]
    fn piece_names_say_what_they_hold() {
        let parse = |name: &str| {
            let piece = parse_piece(Path::new("/x").join(name))?;
            Some((piece.start, piece.end))
        };
        assert_eq!(parse("0-10.part"), Some((0, 10)));
        for bad in [
            "10-10.part",
            "11-10.part",
            "0-10.tmp",
            "0.part",
            "a-10.part",
            "0-b.part",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
    }
}
