//! The library: which folders exist, which tracks they hold, and which tracks are gone.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Result, anyhow};
use log::{info, warn};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::api::{Api, LibraryItem, Song, join_artists, without_topic};
use crate::store::{MAX_AGE_SECONDS, Saved, Source, Store};
use crate::util::{is_within, lock, system_time, unix_now};
use crate::ytdlp::{Entry, Playlist, Refused, YtDlp, is_partial};

pub const PLAYLISTS: &str = "/playlists";
pub const ALBUMS: &str = "/albums";
pub const LIKED_SONGS: &str = "/liked_songs";

pub const REGISTRY_KEY: &str = "playlist_registry_entries";
/// The podcast playlist. Its episodes are not songs.
const PODCASTS_ID: &str = "SE";
const NO_REPLACEMENT_SECONDS: f64 = 24.0 * 3600.0;
/// How long YouTube can need until its list of liked songs has a change.
const SETTLING_SECONDS: f64 = 60.0;
/// How long a changed like is noted. No fetch takes that long.
const LIKE_SECONDS: f64 = 24.0 * 3600.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Playlist,
    Album,
    LikedSongs,
}

/// A folder of tracks, saved the way the Python version did.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Folder {
    pub name: String,
    pub id: String,
    #[serde(rename = "type")]
    pub kind: Kind,
    pub path: String,
}

impl Folder {
    /// The liked songs, which every library has.
    pub fn liked_songs() -> Self {
        Self {
            name: "liked_songs".into(),
            id: "LM".into(),
            kind: Kind::LikedSongs,
            path: LIKED_SONGS.into(),
        }
    }
}

/// What YouTube says instead of the title of a video that is gone.
pub const NAMELESS: [&str; 2] = ["[Deleted video]", "[Private video]"];

/// A track, saved with the fields of the Python version that either version reads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Track {
    #[serde(rename = "videoId")]
    pub id: String,
    pub filename: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub artist: Option<String>,
    #[serde(default)]
    pub duration_seconds: Option<u64>,
}

impl Track {
    /// Whether the file has no real name, because YouTube does not tell the name of a video
    /// that is gone.
    fn is_nameless(&self) -> bool {
        NAMELESS.iter().any(|title| self.filename.contains(title))
    }

    /// Plays another song, and keeps the name of the file.
    fn play(&mut self, song: &Song) {
        self.id.clone_from(&song.id);
        self.title = Some(song.title.clone());
        self.artist = join_artists(&song.artists);
        self.duration_seconds = song.duration.or(self.duration_seconds);
    }
}

/// The tracks of one folder.
#[derive(Debug, Default)]
pub struct Listing {
    pub tracks: Vec<Track>,
    names: HashMap<String, usize>,
    /// When the tracks were saved, in seconds since 1970.
    time: f64,
    /// When YouTube sent them.
    fetched: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Unavailable {
    #[serde(rename = "videoId")]
    pub id: String,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// A dead track that this library plays as another song. YouTube goes on listing the dead one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Replaced {
    #[serde(rename = "videoId")]
    id: String,
    song: Song,
    /// Whether the account still likes the dead one.
    liked: bool,
}

/// A liked song that does not play: its ID in the account, its path, and the song that plays
/// instead.
#[derive(Clone, Debug, PartialEq)]
pub struct DeadLike {
    pub id: String,
    pub path: String,
    pub song: Option<Song>,
}

/// A song that someone liked here a moment ago, or not anymore.
#[derive(Serialize, Deserialize)]
struct Like {
    id: String,
    /// Nothing when the like is gone.
    track: Option<Track>,
}

/// A folder that was empty or failed to load, so that asking again right away does not
/// send another request.
struct Pause {
    since: Instant,
    outcome: Result<Arc<Listing>, String>,
}

#[derive(Default)]
struct State {
    folders: Vec<Folder>,
    by_path: HashMap<String, usize>,
    listings: HashMap<String, Arc<Listing>>,
    unavailable: HashMap<String, Unavailable>,
    replaced: HashMap<String, Replaced>,
    paused: HashMap<String, Pause>,
    fetching: HashSet<String>,
    /// When the folders were asked for, if they could not be saved. Those on disk are older then,
    /// unless another process has saved them since.
    unsaved: Option<f64>,
    /// Changes when saved lists were deleted, so that nobody remembers one that was read before.
    version: u64,
    /// When the folders or their dead tracks changed. The lists of tracks have their own time.
    changed: f64,
}

pub struct Library {
    store: Arc<Store>,
    api: Arc<Api>,
    ytdlp: Arc<YtDlp>,
    /// How long an empty or failed folder is not fetched again.
    pause: Duration,
    state: Mutex<State>,
    fetched: Condvar,
    /// Held while a list is read, changed and saved.
    changing: Mutex<()>,
}

impl Listing {
    /// Gives every track its own name: one that is taken gets the video ID added.
    pub fn new(tracks: Vec<Track>, time: f64, fetched: f64) -> Self {
        let mut listing = Self {
            tracks: Vec::with_capacity(tracks.len()),
            names: HashMap::with_capacity(tracks.len()),
            time,
            fetched,
        };
        let mut ids = HashSet::new();
        for mut track in tracks {
            if !ids.insert(track.id.clone()) {
                continue;
            }
            while listing.names.contains_key(&track.filename) {
                let name = &track.filename;
                let stem = name.strip_suffix(".m4a").unwrap_or(name);
                track.filename = format!("{stem} [{}].m4a", track.id);
            }
            let index = listing.tracks.len();
            listing.names.insert(track.filename.clone(), index);
            listing.tracks.push(track);
        }
        listing
    }

    pub fn track(&self, name: &str) -> Option<&Track> {
        self.names.get(name).map(|&index| &self.tracks[index])
    }

    pub fn time(&self) -> SystemTime {
        system_time(self.time)
    }

    fn is_current(&self) -> bool {
        is_within(unix_now() - self.time, MAX_AGE_SECONDS)
    }
}

impl Library {
    pub fn new(store: Arc<Store>, api: Arc<Api>, ytdlp: Arc<YtDlp>, pause: Duration) -> Self {
        let library = Self {
            store,
            api,
            ytdlp,
            pause,
            state: Mutex::default(),
            fetched: Condvar::new(),
            changing: Mutex::default(),
        };
        library.clear();
        library
    }

    /// Reads the saved folders. Returns false when none were ever fetched.
    pub fn load_saved(&self) -> bool {
        let _changing = lock(&self.changing);
        self.adopt_saved()
    }

    /// Like [`Self::load_saved`], for whoever is changing something.
    fn adopt_saved(&self) -> bool {
        let (folders, time) = self.saved_folders();
        if self.is_unsaved(time) {
            return !folders.is_empty();
        }
        if folders.iter().all(|folder| folder.kind == Kind::LikedSongs) {
            return false;
        }
        self.set_folders(folders);
        true
    }

    /// Whether the folders here are newer than those that were saved at this time.
    fn is_unsaved(&self, time: f64) -> bool {
        let unsaved = lock(&self.state).unsaved;
        unsaved.is_some_and(|unsaved| time <= unsaved)
    }

    /// The folders on disk, and when they were saved. Every mount fetches them again, so old ones
    /// are better than none.
    fn saved_folders(&self) -> (Vec<Folder>, f64) {
        let saved = self.store.get_old(REGISTRY_KEY);
        let time = saved.as_ref().map_or(0., |saved| saved.time);
        (values(saved.map(|saved| saved.value)), time)
    }

    /// Uses these folders from now on. A path can belong to another one than before.
    fn set_folders(&self, folders: Vec<Folder>) {
        let mut state = lock(&self.state);
        for folder in &folders {
            let earlier = state.by_path.get(&folder.path);
            let earlier = earlier.and_then(|index| state.folders.get(*index));
            if earlier.is_none_or(|earlier| earlier.id != folder.id) {
                state.listings.remove(&folder.path);
                state.paused.remove(&folder.path);
            }
        }
        state.version += 1;
        state.by_path = folders
            .iter()
            .enumerate()
            .map(|(index, folder)| (folder.path.clone(), index))
            .collect();
        state.folders = folders;
        state.changed = unix_now();
    }

    /// Whether the folders on disk should be fetched again.
    pub fn has_old_folders(&self) -> bool {
        let saved = self.store.get_old(REGISTRY_KEY);
        saved.is_some_and(|saved| saved.is_old())
    }

    /// Fetches the lists of playlists and albums.
    pub fn refresh_folders(&self) -> Result<()> {
        let start = unix_now();
        let known = self.folders();
        let mut folders = self.fetch_folders()?;
        // YouTube sometimes sends a part of the library, so a big loss must show up twice.
        let is_unclear = lost_too_many(&known, &folders) && self.fetch_folders()? != folders;
        if is_unclear {
            warn!(
                "YouTube Music returned {} folders and {} are saved; keeping the saved ones",
                folders.len(),
                known.len()
            );
        }
        // Whoever asks for the folders again also wants the songs that failed a moment ago.
        lock(&self.state).paused.clear();
        // Whoever saves songs now would save them for the wrong folder.
        let _changing = lock(&self.changing);
        // Another process can have changed them since.
        let (saved, time) = self.saved_folders();
        if is_unclear {
            if !saved.is_empty() && !self.is_unsaved(time) {
                // They do not get newer, so the next one who needs them can ask again.
                return Ok(());
            }
            folders = self.folders();
        }
        info!("The library has {} folders", folders.len());
        // Tracks are saved by path, and another folder can have had this one until now.
        let is_new = |folder: &&Folder| folder.kind != Kind::LikedSongs && !is_only(folder, &saved);
        // Someone can have saved its tracks after everything was deleted, also the folders.
        let is_other = |folder: &&Folder| {
            let tracks = self.store.get_old(&tracks_key(&folder.path));
            let source = tracks.and_then(|saved| saved.source);
            source.is_none_or(|source| source.id != folder.id)
        };
        let old = folders.iter().filter(is_new).filter(is_other);
        let old: Vec<_> = old.map(|folder| tracks_key(&folder.path)).collect();
        let is_saved = self.store.replace(REGISTRY_KEY, &folders, &old);
        self.set_folders(folders);
        lock(&self.state).unsaved = (!is_saved).then_some(start);
        Ok(())
    }

    fn fetch_folders(&self) -> Result<Vec<Folder>> {
        let mut folders = vec![Folder::liked_songs()];
        let playlists = self.api.playlists()?;
        let playlists = playlists.into_iter().filter(|item| item.id != PODCASTS_ID);
        folders.extend(name_folders(Kind::Playlist, playlists.collect()));
        folders.extend(name_folders(Kind::Album, self.api.albums()?));
        Ok(folders)
    }

    pub fn folders(&self) -> Vec<Folder> {
        lock(&self.state).folders.clone()
    }

    pub fn folder(&self, path: &str) -> Option<Folder> {
        let state = lock(&self.state);
        let &index = state.by_path.get(path)?;
        state.folders.get(index).cloned()
    }

    /// The tracks of a folder if they are known, without using the network.
    pub fn peek(&self, path: &str) -> Option<Arc<Listing>> {
        let known = lock(&self.state).listings.get(path).cloned();
        let known = known.filter(|listing| listing.is_current());
        known.or_else(|| self.read(path, 0.))
    }

    /// Reads the saved tracks of a folder if they were fetched since then, and remembers them.
    fn read(&self, path: &str, since: f64) -> Option<Arc<Listing>> {
        let version = lock(&self.state).version;
        let (tracks, saved) = self.saved(path)?;
        let fetched = fetch_time(&saved);
        if fetched < since {
            return None;
        }
        // Another process can have found a replacement while this one saved the list.
        let tracks = self.with_replacements(tracks);
        let listing = Arc::new(Listing::new(tracks, saved.time, fetched));
        let mut state = lock(&self.state);
        if state.version == version {
            state.listings.insert(path.to_owned(), Arc::clone(&listing));
        }
        Some(listing)
    }

    /// The saved tracks of a folder, and what they were read from.
    fn saved(&self, path: &str) -> Option<(Vec<Track>, Saved)> {
        let key = tracks_key(path);
        let mut saved = self.store.get(&key)?;
        let folder = self.folder(path);
        let is_right = match &saved.source {
            // Another process can have saved it for the folder that has this path there.
            Some(source) => folder.is_none_or(|folder| source.id == folder.id),
            None if path == LIKED_SONGS => true,
            // Earlier versions did not save it. It is the folder on disk.
            None => folder.is_some_and(|folder| is_only(&folder, &self.saved_folders().0)),
        };
        if !is_right {
            return None;
        }
        if saved.source.is_none() {
            // It is gone if another folder got this path just before that.
            saved = self.store.get(&key).filter(|now| *now == saved)?;
        }
        let tracks: Vec<Track> = values(Some(saved.value.clone()));
        (!tracks.is_empty()).then_some((tracks, saved))
    }

    fn remember(&self, path: &str, listing: &Arc<Listing>) {
        lock(&self.state)
            .listings
            .insert(path.to_owned(), Arc::clone(listing));
    }

    /// Like [`Self::peek`], and also answers for a folder that was just empty or failed.
    pub fn peek_recent(&self, path: &str) -> Option<Result<Arc<Listing>>> {
        self.peek(path).map(Ok).or_else(|| self.paused(path))
    }

    /// What a folder said that was just empty or failed.
    fn paused(&self, path: &str) -> Option<Result<Arc<Listing>>> {
        let state = lock(&self.state);
        let pause = state.paused.get(path)?;
        is_within(pause.since.elapsed(), self.pause)
            .then(|| pause.outcome.clone().map_err(|error| anyhow!(error)))
    }

    /// The tracks of a folder, fetched if they are not known.
    pub fn listing(&self, folder: &Folder) -> Result<Arc<Listing>> {
        self.one_at_a_time(folder, || {
            let known = self.peek_recent(&folder.path).or_else(|| {
                // Another process can know another folder with this path, and its tracks.
                self.load_saved();
                self.peek_recent(&folder.path)
            });
            known.unwrap_or_else(|| Ok(self.fetch(folder)?.0))
        })
    }

    /// The tracks of a folder, fetched again if that was last done before this time. Also
    /// returns whether they are new. Old ones are better than none.
    pub fn listing_since(&self, folder: &Folder, time: f64) -> Result<(Arc<Listing>, bool)> {
        self.one_at_a_time(folder, || {
            let is_paused = self.paused(&folder.path).is_some();
            let is_enough = |known: &Arc<Listing>| is_paused || known.fetched >= time;
            match self.peek_recent(&folder.path) {
                Some(known) if known.as_ref().map_or(true, is_enough) => Ok((known?, false)),
                _ => {
                    // Another process can have fetched them since.
                    self.load_saved();
                    if let Some(known) = self.read(&folder.path, time) {
                        return Ok((known, false));
                    }
                    let new = self.fetch(folder).map(|new| (new.0, true));
                    // Another folder can have this path now.
                    new.or_else(|error| Ok((self.peek(&folder.path).ok_or(error)?, false)))
                }
            }
        })
    }

    /// Fetches a folder even if its tracks are known.
    pub fn refresh(&self, folder: &Folder) -> Result<Arc<Listing>> {
        Ok(self.one_at_a_time(folder, || self.fetch(folder))?.0)
    }

    /// Fetches the liked songs, and returns the IDs that are in the answer. The list of tracks
    /// also keeps older ones when the answer is not complete.
    pub fn current_likes(&self) -> Result<HashSet<String>> {
        let folder = Folder::liked_songs();
        Ok(self.one_at_a_time(&folder, || self.fetch(&folder))?.1)
    }

    /// Runs `action` once no other thread is fetching the folder.
    fn one_at_a_time<T>(&self, folder: &Folder, action: impl FnOnce() -> T) -> T {
        let state = lock(&self.state);
        let mut state = self
            .fetched
            .wait_while(state, |state| state.fetching.contains(&folder.path))
            .unwrap_or_else(PoisonError::into_inner);
        state.fetching.insert(folder.path.clone());
        drop(state);
        let result = action();
        lock(&self.state).fetching.remove(&folder.path);
        self.fetched.notify_all();
        result
    }

    /// Fetches the folder that has this path now. Returns its tracks and the IDs that are in the
    /// answer.
    fn fetch(&self, folder: &Folder) -> Result<(Arc<Listing>, HashSet<String>)> {
        self.load_saved();
        let asked = unix_now();
        let mut folder = self.folder(&folder.path).unwrap_or_else(|| folder.clone());
        let (listing, mut ids) = loop {
            info!("Fetching {}", folder.path);
            let playlist = match folder.kind {
                Kind::Album => self.api.album(&folder.id),
                Kind::Playlist | Kind::LikedSongs => self.ytdlp.playlist(&folder.id),
            };
            let _changing = lock(&self.changing);
            // Someone can have found another folder with this path in the meantime.
            self.adopt_saved();
            match self.folder(&folder.path) {
                Some(now) if now.id != folder.id => folder = now,
                _ => break self.take(&folder, playlist)?,
            }
        };
        if folder.kind != Kind::LikedSongs {
            return Ok((listing, ids));
        }
        // The answer can be from before these.
        for like in self.new_likes(asked - SETTLING_SECONDS) {
            if like.track.is_some() {
                ids.insert(like.id.clone());
            } else {
                ids.remove(&like.id);
            }
            self.change_like(like);
        }
        Ok((self.peek(&folder.path).unwrap_or(listing), ids))
    }

    /// Saves what YouTube answered.
    fn take(
        &self,
        folder: &Folder,
        playlist: Result<Playlist>,
    ) -> Result<(Arc<Listing>, HashSet<String>)> {
        let playlist = match playlist {
            Ok(playlist) => playlist,
            Err(error) => {
                warn!("Failed to fetch {}: {error:#}", folder.path);
                // Nothing was sent for this one, and the next try can work.
                if !error.is::<Refused>() {
                    self.hold(folder, Err(format!("{error:#}")));
                }
                return Err(error);
            }
        };
        let ids = playlist.entries.iter().map(|entry| entry.id.clone());
        let ids: HashSet<_> = ids.collect();
        let known = self.peek(&folder.path).unwrap_or_default();
        let Some(mut tracks) = merge(&playlist, &known.tracks) else {
            warn!(
                "{} returned {} tracks; keeping {} known ones",
                folder.path,
                playlist.entries.len(),
                known.tracks.len()
            );
            self.hold(folder, Ok(Arc::clone(&known)));
            return Ok((known, ids));
        };
        if folder.kind == Kind::LikedSongs {
            let count = playlist.entries.len();
            let is_complete = playlist.total.is_none_or(|total| count >= total);
            self.update_likes(&ids, is_complete);
        }
        self.keep_names(&folder.path, &mut tracks);
        let tracks = self.with_replacements(tracks);
        let listing = self.save(folder, tracks, unix_now());
        info!("{} has {} tracks", folder.path, listing.tracks.len());
        Ok((listing, ids))
    }

    /// Uses the names that were saved for tracks whose name YouTube does not tell anymore. A
    /// name from this folder comes first, because it is the name of the file.
    fn keep_names(&self, path: &str, tracks: &mut [Track]) {
        let mut nameless: Vec<_> = tracks
            .iter_mut()
            .filter(|track| track.is_nameless())
            .collect();
        let folders = self.folders().into_iter().map(|folder| folder.path);
        for path in [path.to_owned(), LIKED_SONGS.into()]
            .into_iter()
            .chain(folders)
        {
            if nameless.is_empty() {
                return;
            }
            // Old lists are not shown anymore, but the names in them are still right.
            let saved = self.store.get_old(&tracks_key(&path));
            let mut saved: Vec<Track> = values(saved.map(|saved| saved.value));
            saved.retain(|track| !track.is_nameless());
            let saved: HashMap<_, _> = saved.iter().map(|track| (&track.id, track)).collect();
            nameless.retain_mut(|track| {
                let song = self.replacement(&track.id).map(|song| song.id);
                let known = saved.get(&track.id);
                let known = known.or_else(|| saved.get(song.as_ref()?));
                let Some(known) = known else {
                    return true;
                };
                track.clone_from(known);
                false
            });
        }
    }

    /// Puts replacements where YouTube still lists the dead tracks.
    fn with_replacements(&self, mut tracks: Vec<Track>) -> Vec<Track> {
        let state = lock(&self.state);
        for track in &mut tracks {
            if let Some(replaced) = state.replaced.get(&track.id) {
                track.play(&replaced.song);
            }
        }
        tracks
    }

    /// Notices likes that were removed or added somewhere else.
    fn update_likes(&self, ids: &HashSet<String>, is_complete: bool) {
        for mut track in self.replaced() {
            let listed = ids.contains(&track.id);
            // Only a complete answer can tell that a like is gone.
            if listed != track.liked && (listed || is_complete) {
                track.liked = listed;
                self.save_replaced(track);
            }
        }
    }

    fn replaced(&self) -> Vec<Replaced> {
        lock(&self.state).replaced.values().cloned().collect()
    }

    fn save_replaced(&self, track: Replaced) {
        self.store.set(&replaced_key(&track.id), &track);
        lock(&self.state).replaced.insert(track.id.clone(), track);
    }

    fn hold(&self, folder: &Folder, outcome: Result<Arc<Listing>, String>) {
        let pause = Pause {
            since: Instant::now(),
            outcome,
        };
        lock(&self.state).paused.insert(folder.path.clone(), pause);
    }

    fn save(&self, folder: &Folder, tracks: Vec<Track>, fetched: f64) -> Arc<Listing> {
        let listing = Arc::new(Listing::new(tracks, unix_now(), fetched));
        let key = tracks_key(&folder.path);
        let id = folder.id.clone();
        self.store
            .set_from(&key, &listing.tracks, Some(Source { id, fetched }));
        self.remember(&folder.path, &listing);
        listing
    }

    /// Forgets what was read from the database, after another process changed it. When it has the
    /// library of another browser now, this process only has what it remembers.
    pub fn reload(&self) {
        if self.store.is_mine() {
            self.clear();
        }
    }

    /// Forgets what was read from the database.
    pub fn clear(&self) {
        let _changing = lock(&self.changing);
        let unavailable = self.saved_marks::<Unavailable>("unavailable:").into_iter();
        let replaced = self.saved_marks::<Replaced>("replaced:").into_iter();
        let mut state = lock(&self.state);
        state.version += 1;
        state.listings.clear();
        state.paused.clear();
        state.unavailable = unavailable
            .filter(|(_, is_old)| !is_old)
            .map(|(track, _)| (track.id.clone(), track))
            .collect();
        state.replaced = replaced
            .map(|(track, _)| (track.id.clone(), track))
            .collect();
        state.changed = unix_now();
    }

    /// When a folder can have got other entries without a new list of its tracks.
    pub fn changed(&self) -> SystemTime {
        system_time(lock(&self.state).changed)
    }

    /// What is saved about dead tracks, and whether it is old.
    fn saved_marks<T: DeserializeOwned>(&self, prefix: &str) -> Vec<(T, bool)> {
        let rows = self.store.scan(prefix).into_iter();
        let read = |saved: Saved| {
            let is_old = saved.is_old();
            Some((serde_json::from_value(saved.value).ok()?, is_old))
        };
        rows.filter_map(|(_, saved)| read(saved)).collect()
    }

    /// Dead tracks whose replacement was found a long time ago.
    pub fn old_replacements(&self) -> Vec<String> {
        let replaced = self.saved_marks::<Replaced>("replaced:").into_iter();
        let old = replaced.filter(|(_, is_old)| *is_old);
        old.map(|(track, _)| track.id).collect()
    }

    /// Notes that a dead track is still dead. Another process can have changed what is saved.
    pub fn keep_replacement(&self, id: &str) {
        let key = replaced_key(id);
        if let Some(saved) = self.store.get_old(&key) {
            self.store.set(&key, saved.value);
        }
    }

    pub fn unavailable(&self, id: &str) -> Option<Unavailable> {
        lock(&self.state).unavailable.get(id).cloned()
    }

    /// Dead tracks of a folder, as IDs and paths.
    pub fn unavailable_in(&self, folder: &str) -> Vec<(String, String)> {
        let listing = self.peek(folder).unwrap_or_default();
        let state = lock(&self.state);
        let tracks = listing.tracks.iter();
        let tracks = tracks.filter(|track| state.unavailable.contains_key(&track.id));
        tracks
            .map(|track| (track.id.clone(), format!("{folder}/{}", track.filename)))
            .collect()
    }

    /// Dead tracks that the account likes, whether or not another song plays instead of them.
    pub fn dead_likes(&self) -> Vec<DeadLike> {
        let mut replaced = self.replaced();
        replaced.retain(|track| track.liked);
        replaced.sort_by(|a, b| a.id.cmp(&b.id));
        // A replacement can be dead too, but the account does not know that one.
        let mut dead = self.unavailable_in(LIKED_SONGS);
        dead.retain(|(id, _)| replaced.iter().all(|track| track.song.id != *id));
        let dead = dead.into_iter().map(|(id, path)| DeadLike {
            id,
            path,
            song: None,
        });

        let listing = self.peek(LIKED_SONGS).unwrap_or_default();
        let replaced = replaced.into_iter().filter_map(|track| {
            let mut tracks = listing.tracks.iter();
            let file = tracks.find(|file| file.id == track.song.id)?;
            Some(DeadLike {
                id: track.id,
                path: format!("{LIKED_SONGS}/{}", file.filename),
                song: Some(track.song),
            })
        });
        dead.chain(replaced).collect()
    }

    /// Remembers that the account no longer likes a dead track.
    pub fn remove_like(&self, id: &str) {
        let replaced = lock(&self.state).replaced.get(id).cloned();
        if let Some(mut track) = replaced {
            track.liked = false;
            self.save_replaced(track);
        }
    }

    /// Hides a track that YouTube no longer plays.
    pub fn mark_unavailable(&self, id: &str, path: &str, reason: &str) {
        let track = Unavailable {
            id: id.to_owned(),
            path: Some(path.to_owned()),
            reason: Some(reason.to_owned()),
        };
        self.store.set(&unavailable_key(id), &track);
        let mut state = lock(&self.state);
        state.unavailable.insert(id.to_owned(), track);
        state.changed = unix_now();
    }

    /// Forgets that a track was dead.
    pub fn forget(&self, id: &str) {
        for key in [unavailable_key, no_replacement_key, replaced_key] {
            self.store.delete(&key(id));
        }
        let mut state = lock(&self.state);
        state.unavailable.remove(id);
        state.replaced.remove(id);
        state.changed = unix_now();
    }

    /// Remembers for a day that no replacement was found.
    pub fn mark_no_replacement(&self, id: &str, path: &str) {
        let row = json!({
            "videoId": id,
            "path": path,
            "timestamp": unix_now(),
            "ttl": NO_REPLACEMENT_SECONDS,
        });
        self.store.set(&no_replacement_key(id), row);
    }

    pub fn has_no_replacement(&self, id: &str) -> bool {
        self.store
            .get(&no_replacement_key(id))
            .is_some_and(|saved| is_within(unix_now() - saved.time, NO_REPLACEMENT_SECONDS))
    }

    /// The track saved for a path, found by ID or by name.
    pub fn find_track(&self, id: &str, path: &str) -> Option<Track> {
        let (parent, name) = parent_and_name(path);
        let listing = self.peek(parent)?;
        let same_id = listing.tracks.iter().find(|track| track.id == id);
        let mut track = same_id.or_else(|| listing.track(name))?.clone();
        self.keep_names(parent, std::slice::from_mut(&mut track));
        Some(track)
    }

    /// The song that plays instead of a dead track.
    pub fn replacement(&self, id: &str) -> Option<Song> {
        let state = lock(&self.state);
        state.replaced.get(id).map(|track| track.song.clone())
    }

    /// Plays another song for a dead track in every folder, now and after they are refreshed.
    pub fn replace_track(&self, old_id: &str, song: &Song) {
        let known = self.replaced();
        let listing = self.peek(LIKED_SONGS).unwrap_or_default();
        // A track can also be in the list because it plays instead of a liked one.
        let is_stand_in = known
            .iter()
            .any(|track| track.liked && track.song.id == old_id);
        let is_listed = listing.tracks.iter().any(|track| track.id == old_id);
        let mut replaced = vec![Replaced {
            id: old_id.to_owned(),
            song: song.clone(),
            liked: is_listed && !is_stand_in,
        }];
        // Whatever led to it leads to the new song. What is known about likes stays.
        let same = known
            .iter()
            .filter(|track| track.id == old_id || track.song.id == old_id);
        replaced.extend(same.map(|track| Replaced {
            song: song.clone(),
            ..track.clone()
        }));
        self.forget(old_id);
        for track in replaced {
            self.save_replaced(track);
        }
        // It plays, whatever was said about it earlier.
        self.forget(&song.id);

        let folders = self.folders().into_iter().map(|folder| folder.path);
        let mut paths: HashSet<_> = folders.collect();
        paths.insert(LIKED_SONGS.into());
        for path in paths {
            self.update_tracks(&path, |_| ());
        }
    }

    /// Puts a song that the account likes from now on into the list, as YouTube does.
    pub fn add_liked_song(&self, song: &Entry) {
        self.note_like(&song.id, Some(track(song)));
    }

    /// The likes of an account that make the library list this song: the one of the song, and
    /// those of dead tracks that it plays instead of.
    pub fn likes_behind(&self, id: &str) -> Vec<String> {
        let mut replaced = self.replaced();
        replaced.retain(|track| track.liked && track.song.id == id);
        let mut likes: Vec<_> = replaced.into_iter().map(|track| track.id).collect();
        likes.sort();
        likes.insert(0, id.to_owned());
        likes
    }

    /// Removes a track from the liked songs, and the song that plays instead.
    pub fn remove_liked_song(&self, id: &str) {
        self.note_like(id, None);
    }

    /// Changes a like in the list, and lets whoever is fetching that know. It can be a mount.
    fn note_like(&self, id: &str, track: Option<Track>) {
        let like = Like {
            id: id.to_owned(),
            track,
        };
        self.store.set(&like_key(id), &like);
        self.change_like(like);
    }

    fn change_like(&self, Like { id, track }: Like) {
        let Some(track) = track else {
            let song = self.replacement(&id).map(|song| song.id);
            self.update_tracks(LIKED_SONGS, |tracks| {
                tracks.retain(|track| track.id != id && Some(&track.id) != song.as_ref());
            });
            return self.remove_like(&id);
        };
        self.update_tracks(LIKED_SONGS, |tracks| {
            if tracks.iter().all(|known| known.id != id) {
                tracks.insert(0, track.clone());
            }
        });
    }

    /// Whether someone has liked a song a moment ago.
    pub fn has_new_like(&self) -> bool {
        let likes = self.new_likes(unix_now() - SETTLING_SECONDS);
        likes.iter().any(|like| like.track.is_some())
    }

    /// The likes that were changed here since then, in this order. Forgets very old ones.
    fn new_likes(&self, since: f64) -> Vec<Like> {
        let mut likes = self.store.scan("like:");
        likes.sort_by(|one, other| one.1.time.total_cmp(&other.1.time));
        let old = likes
            .iter()
            .filter(|(_, saved)| saved.time < since - LIKE_SECONDS);
        for (id, _) in old {
            self.store
                .delete(&like_key(id.as_deref().unwrap_or_default()));
        }
        likes.retain(|(_, saved)| saved.time >= since);
        let likes = likes.into_iter().map(|(_, saved)| saved.value);
        values(Some(likes.collect()))
    }

    /// Puts replacements into a list that is known, and changes it.
    fn update_tracks(&self, path: &str, change: impl Fn(&mut Vec<Track>)) {
        let _changing = lock(&self.changing);
        // Also when it was empty a moment ago.
        while let Some(Ok(mut known)) = self.peek_recent(path) {
            // Another process can have changed the list, or saved a newer one. Without a saved
            // list, someone has just deleted it because it is old, or saved the one of another
            // folder.
            let saved = self.saved(path).map(|(tracks, saved)| {
                let fetched = fetch_time(&saved);
                if fetched >= known.fetched {
                    known = Arc::new(Listing::new(tracks, saved.time, fetched));
                }
                saved
            });
            let mut tracks = self.with_replacements(known.tracks.clone());
            change(&mut tracks);
            if tracks != known.tracks {
                known = Arc::new(Listing::new(tracks, unix_now(), known.fetched));
                if let Some(saved) = saved {
                    let (key, fetched) = (tracks_key(path), known.fetched);
                    let source = saved.source.clone();
                    let source = source.map(|source| Source { fetched, ..source });
                    if self.store.update(&key, &saved, &known.tracks, source) {
                        // Another process was faster, and that change has to stay too.
                        continue;
                    }
                }
            }
            return self.remember(path, &known);
        }
    }
}

pub fn parent_and_name(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

/// Whether this is the one of these folders that has its path. The Python version could give one
/// path to two of them.
fn is_only(folder: &Folder, folders: &[Folder]) -> bool {
    let same = folders.iter().filter(|other| other.path == folder.path);
    same.map(|other| &other.id).eq([&folder.id])
}

fn tracks_key(path: &str) -> String {
    format!("{path}_processed")
}

/// When YouTube sent a saved list. Nobody knows that about the lists of earlier versions.
fn fetch_time(saved: &Saved) -> f64 {
    let source = saved.source.as_ref();
    source.map_or(0., |source| source.fetched)
}

fn unavailable_key(id: &str) -> String {
    format!("unavailable:{id}")
}

fn like_key(id: &str) -> String {
    format!("like:{id}")
}

fn no_replacement_key(id: &str) -> String {
    format!("no_replacement:{id}")
}

fn replaced_key(id: &str) -> String {
    format!("replaced:{id}")
}

/// Reads a saved list, skipping entries of another shape.
fn values<T: DeserializeOwned>(list: Option<Value>) -> Vec<T> {
    let Some(Value::Array(list)) = list else {
        return Vec::new();
    };
    list.into_iter()
        .filter_map(|value| serde_json::from_value(value).ok())
        .collect()
}

/// Combines a fetched list with the known tracks. `None` means the known ones are better.
fn merge(fetched: &Playlist, known: &[Track]) -> Option<Vec<Track>> {
    let mut tracks: Vec<_> = fetched.entries.iter().map(track).collect();
    if tracks.is_empty() {
        return None;
    }
    if is_partial(tracks.len(), fetched.total) {
        if tracks.len() < known.len() {
            return None;
        }
        // `Listing::new` drops the ones that are in both.
        tracks.extend_from_slice(known);
    }
    Some(tracks)
}

fn track(entry: &Entry) -> Track {
    let named = |name: &Option<String>| name.clone().filter(|name| !name.is_empty());
    let title = named(&entry.title).unwrap_or_else(|| "Unknown Title".into());
    let artist = named(&entry.artist).unwrap_or_else(|| "Unknown Artist".into());
    let artist = without_topic(&artist).to_owned();
    Track {
        id: entry.id.clone(),
        filename: sanitize(&format!("{artist} - {title}.m4a")),
        title: Some(title),
        artist: Some(artist),
        duration_seconds: entry.duration,
    }
}

/// Whether so much of the library disappeared that the answer is probably incomplete.
fn lost_too_many(known: &[Folder], fetched: &[Folder]) -> bool {
    let named = |folders: &[Folder]| -> HashSet<String> {
        let folders = folders
            .iter()
            .filter(|folder| folder.kind != Kind::LikedSongs);
        folders.map(|folder| folder.path.clone()).collect()
    };
    let (known, fetched) = (named(known), named(fetched));
    known.intersection(&fetched).count() * 100 < known.len() * 80
}

fn name_folders(kind: Kind, items: Vec<LibraryItem>) -> Vec<Folder> {
    let (parent, fallback) = match kind {
        Kind::Album => (ALBUMS, "album"),
        Kind::Playlist | Kind::LikedSongs => (PLAYLISTS, "playlist"),
    };
    let mut ids = HashSet::new();
    let mut names = HashSet::new();
    let mut folders = Vec::new();
    for item in items {
        if !ids.insert(item.id.clone()) {
            continue;
        }
        let mut name = sanitize(&item.title);
        if name.is_empty() {
            name = sanitize(&format!("{fallback}_{}", item.id));
        }
        while !names.insert(name.clone()) {
            name = format!("{name} [{}]", item.id);
        }
        folders.push(Folder {
            path: format!("{parent}/{name}"),
            name,
            id: item.id,
            kind,
        });
    }
    folders
}

/// Makes a title usable as a file name.
fn sanitize(title: &str) -> String {
    let mut name = String::with_capacity(title.len());
    for letter in title.trim().chars() {
        let letter = match letter {
            '/' | '\\' | ':' | '*' | '?' | '<' | '>' | '|' | '\0' => '-',
            letter => letter,
        };
        name.push(letter);
    }
    let mut clean = String::with_capacity(name.len());
    for letter in name.trim_matches('.').chars() {
        if letter != '-' || !clean.ends_with('-') {
            clean.push(letter);
        }
    }
    clean
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::browsers::Guard;
    use crate::store::tests::{DAY, age};
    use crate::system::{Platform, Privacy};
    use fake_youtube::{Answer, YouTube, eventually, playlist};
    use proptest::prelude::*;
    use tempfile::TempDir;

    struct Setup {
        youtube: YouTube,
        folder: TempDir,
        library: Library,
    }

    const PAUSE: Duration = Duration::from_secs(60);
    const ONE: fake_youtube::Track = ("aaaaaaaaaa1", "One", "Artist - Topic", 61);
    const TWO: fake_youtube::Track = ("aaaaaaaaaa2", "Two", "Artist", 62);
    const THREE: fake_youtube::Track = ("aaaaaaaaaa3", "Three", "Artist", 63);

    fn open(youtube: &YouTube, folder: &TempDir, pause: Duration) -> Library {
        let store = Store::open(&folder.path().join("cache.db")).unwrap();
        let ytdlp = Arc::new(YtDlp::new(youtube.ytdlp(), "brave").unwrap());
        let api = Api::new(&youtube.origin, Arc::clone(&ytdlp), Duration::ZERO);
        Library::new(Arc::new(store), Arc::new(api), ytdlp, pause)
    }

    fn setup() -> Setup {
        let youtube = YouTube::new();
        let folder = tempfile::tempdir().unwrap();
        let library = open(&youtube, &folder, PAUSE);
        Setup {
            youtube,
            folder,
            library,
        }
    }

    fn folder(kind: Kind, id: &str, path: &str) -> Folder {
        Folder {
            name: parent_and_name(path).1.into(),
            id: id.into(),
            kind,
            path: path.into(),
        }
    }

    const MIX: &str = "/playlists/Mix";

    fn mix() -> Folder {
        folder(Kind::Playlist, "PL1", MIX)
    }

    fn new_song(id: &str, title: &str) -> Song {
        Song {
            id: id.into(),
            title: title.into(),
            artists: vec!["Artist".into()],
            duration: Some(61),
        }
    }

    #[test]
    fn a_folder_loads_as_soon_as_macos_allows_it() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE]);
        let home = tempfile::tempdir().unwrap();
        let profiles = "Library/Application Support/BraveSoftware/Brave-Browser";
        let refused = home.path().join(profiles).join("refused");
        std::fs::create_dir_all(&refused).unwrap();
        let privacy = Privacy {
            has_app: |_| true,
            refuses: |folder| folder.join("refused").exists(),
            in_terminal: false,
        };
        let guard = Guard::new(Platform::Mac, home.path(), privacy, "brave");
        let ytdlp = YtDlp::new(setup.youtube.ytdlp(), "brave").unwrap();
        let library = Library {
            ytdlp: Arc::new(ytdlp.with_guard(guard)),
            ..setup.library
        };
        let error = library.listing(&mix()).unwrap_err().to_string();
        assert!(error.starts_with("macOS does not let YTMusicFS read"));
        std::fs::remove_dir(refused).unwrap();
        assert_eq!(library.listing(&mix()).unwrap().tracks.len(), 1);
    }

    #[test]
    fn a_library_knows_when_it_changed() {
        let setup = setup();
        let library = &setup.library;
        // The clock of a Mac can stand still between two looks at it.
        let wait = || std::thread::sleep(Duration::from_millis(2));
        let changes = |change: &dyn Fn()| {
            wait();
            let before = SystemTime::now();
            assert!(library.changed() < before);
            wait();
            change();
            library.changed() > before
        };
        assert!(changes(&|| library.reload()));
        assert!(changes(&|| library.set_folders(vec![mix()])));
        assert!(changes(&|| library.mark_unavailable("a1", "/x", "gone")));
        assert!(changes(&|| library.forget("a1")));
        assert!(!changes(&|| drop(library.folders())));
    }

    #[test]
    fn a_list_knows_when_it_was_fetched() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.set_folders(vec![mix()]);
        let before = unix_now();
        setup.library.listing(&mix()).unwrap();
        let after = unix_now();
        // This saves the list again.
        setup.library.replace_track(ONE.0, &new_song("b1", "One"));
        let since = |time| {
            let another = open(&setup.youtube, &setup.folder, PAUSE);
            another.listing_since(&mix(), time).unwrap().1
        };
        assert!(!since(before));
        assert!(since(after));
        assert!(!since(after));
    }

    #[test]
    fn every_list_has_its_own_age() {
        let setup = setup();
        let library = &setup.library;
        setup
            .youtube
            .set_library(&[("PL1", "Mix"), ("PL2", "Two")], &[]);
        library.refresh_folders().unwrap();
        for id in ["PL1", "PL2"] {
            setup.youtube.set_playlist(id, &[ONE]);
        }
        library.refresh(&mix()).unwrap();
        age(&setup.folder, DAY);
        let two = library.folder("/playlists/Two").unwrap();
        library.refresh(&two).unwrap();
        let ages = ["/playlists/Mix", "/playlists/Two"].map(|path| {
            let (_, saved) = library.saved(path).unwrap();
            ((unix_now() - fetch_time(&saved)) / DAY).round()
        });
        assert_eq!(ages, [1., 0.]);
    }

    #[test]
    fn a_change_keeps_what_another_process_saved() {
        let setup = setup();
        let another = open(&setup.youtube, &setup.folder, PAUSE);
        for library in [&setup.library, &another] {
            library.set_folders(vec![mix()]);
        }
        let titles = |tracks: &[Track]| {
            let ids = tracks.iter().map(|track| track.id.clone());
            ids.collect::<Vec<_>>()
        };
        let saved = || {
            let saved = setup.library.store.get(&tracks_key("/playlists/Mix"));
            titles(&values::<Track>(saved.map(|saved| saved.value)))
        };
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.refresh(&mix()).unwrap();
        setup.library.reload();
        // Both read the same list, and each changes something else.
        for library in [&setup.library, &another] {
            library.listing(&mix()).unwrap();
        }
        another.replace_track(ONE.0, &new_song("b1", "One"));
        setup.library.replace_track(TWO.0, &new_song("b2", "Two"));
        assert_eq!(saved(), ["b1", "b2"]);

        // One of them has a newer list.
        setup.youtube.set_playlist("PL1", &[ONE, TWO, THREE]);
        another.refresh(&mix()).unwrap();
        setup.library.replace_track("b2", &new_song("b3", "Two"));
        assert_eq!(saved(), ["b1", "b3", THREE.0]);
        let known = setup.library.peek("/playlists/Mix").unwrap();
        assert_eq!(titles(&known.tracks), saved());

        // The new list does not have the dead track anymore.
        setup.youtube.set_playlist("PL1", &[THREE]);
        another.refresh(&mix()).unwrap();
        setup.library.replace_track("b3", &new_song("b4", "Two"));
        let known = setup.library.peek("/playlists/Mix").unwrap();
        assert_eq!(titles(&known.tracks), [THREE.0]);
    }

    #[test]
    fn a_change_does_not_bring_back_a_list_that_was_deleted() {
        let setup = setup();
        setup.library.set_folders(vec![mix()]);
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.refresh(&mix()).unwrap();
        setup.library.store.clear();
        setup.library.replace_track(ONE.0, &new_song("b1", "One"));
        assert_eq!(setup.library.store.get(&tracks_key("/playlists/Mix")), None);
        // This process still shows it.
        let known = setup.library.peek("/playlists/Mix").unwrap();
        assert_eq!((known.tracks[0].id.as_str(), known.tracks.len()), ("b1", 2));
    }

    #[test]
    fn a_change_keeps_a_list_that_is_newer_than_the_saved_one() {
        let setup = setup();
        setup.library.set_folders(vec![mix()]);
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        let new = setup.library.refresh(&mix()).unwrap();
        let store = &setup.library.store;
        let key = tracks_key("/playlists/Mix");
        // For example because the disk was full.
        store.set_from(&key, &new.tracks[..1], source("PL1"));
        let later = unix_now() + 60.;
        let new = Arc::new(Listing::new(new.tracks.clone(), later, later));
        setup.library.remember("/playlists/Mix", &new);
        setup.library.replace_track(ONE.0, &new_song("b1", "One"));
        let saved = store.get(&key).unwrap();
        assert_eq!(saved.source.unwrap().fetched, later);
        let saved: Vec<Track> = values(Some(saved.value));
        assert_eq!((saved[0].id.as_str(), saved.len()), ("b1", 2));
    }

    #[test]
    fn changes_of_a_list_wait_for_each_other() {
        let setup = setup();
        let library = &setup.library;
        library.set_folders(vec![mix()]);
        setup.youtube.set_playlist("PL1", &[ONE]);
        library.refresh(&mix()).unwrap();
        let late = format!("WAIT\n{}", fake_youtube::playlist(&[ONE, TWO], 2));
        setup.youtube.set_ytdlp("PL1", &[late]);
        std::thread::scope(|scope| {
            let refresh = scope.spawn(|| drop(library.refresh(&mix())));
            eventually("the question", || setup.youtube.calls_about("PL1") == 2);
            let changing = lock(&library.changing);
            let changes = [
                refresh,
                scope.spawn(|| library.replace_track(ONE.0, &new_song("b1", "One"))),
                scope.spawn(|| library.reload()),
                scope.spawn(|| assert!(!library.load_saved())),
            ];
            setup.youtube.go_on();
            eventually("a replacement", || library.replacement(ONE.0).is_some());
            std::thread::sleep(Duration::from_millis(100));
            assert!(changes.iter().all(|change| !change.is_finished()));
            let known = library.peek("/playlists/Mix").unwrap();
            assert_eq!(
                (known.tracks[0].id.as_str(), known.tracks.len()),
                (ONE.0, 1)
            );
            drop(changing);
        });
        let known = library.peek("/playlists/Mix").unwrap();
        assert_eq!((known.tracks[0].id.as_str(), known.tracks.len()), ("b1", 2));
    }

    #[test]
    fn songs_that_were_read_before_they_were_deleted_are_not_remembered() {
        let setup = setup();
        let library = &setup.library;
        let path = "/playlists/Mix";
        library.set_folders(vec![mix()]);
        let tracks = (0..3000).map(|number| track(&entry(&number.to_string(), "One", "A")));
        let tracks: Vec<_> = tracks.collect();
        for number in 0..20 {
            let now = library.folder(path).unwrap();
            library.save(&now, tracks.clone(), 0.);
            lock(&library.state).listings.clear();
            // Later each time, while the list is read.
            let pause = Duration::from_millis(number);
            std::thread::scope(|scope| {
                let reader = scope.spawn(|| library.peek(path));
                std::thread::sleep(pause);
                if number % 2 == 0 {
                    let id = format!("PL{number}");
                    setup.youtube.set_library(&[(&id, "Mix")], &[]);
                    library.refresh_folders().unwrap();
                } else {
                    library.store.clear();
                    library.reload();
                }
                reader.join().unwrap();
            });
            assert!(library.peek(path).is_none(), "{number}");
        }
    }

    #[test]
    fn songs_are_not_saved_for_a_folder_that_is_another_one_now() {
        let setup = setup();
        let library = &setup.library;
        library.set_folders(vec![mix()]);
        setup.youtube.set_library(&[("PL2", "Mix")], &[]);
        std::thread::scope(|scope| {
            // As while someone else saves songs.
            let changing = lock(&library.changing);
            let refresh = scope.spawn(|| library.refresh_folders().unwrap());
            eventually("the new folders", || {
                setup.youtube.requests("FEmusic_liked_albums").len() == 1
            });
            std::thread::sleep(Duration::from_millis(100));
            assert!(!refresh.is_finished());
            assert_eq!(library.folder("/playlists/Mix").unwrap().id, "PL1");
            library.save(&mix(), vec![], 0.);
            drop(changing);
        });
        assert_eq!(library.folder("/playlists/Mix").unwrap().id, "PL2");
        assert_eq!(library.store.get(&tracks_key("/playlists/Mix")), None);
    }

    #[test]
    fn a_path_can_belong_to_another_folder_in_another_process() {
        let setup = setup();
        let library = &setup.library;
        let other = open(&setup.youtube, &setup.folder, PAUSE);
        let path = "/playlists/Mix";
        let songs = |library: &Library| {
            let listing = library.peek(path);
            listing.map(|listing| names(&listing).join(" "))
        };
        setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        setup.youtube.set_playlist("PL1", &[ONE]);
        library.refresh_folders().unwrap();
        library.refresh(&mix()).unwrap();
        setup.youtube.set_ytdlp("LM", &["ERROR: Offline".into()]);
        assert!(library.listing(&liked()).is_err());

        setup.youtube.set_library(&[("PL2", "Mix")], &[]);
        setup.youtube.set_playlist("PL2", &[TWO]);
        other.refresh_folders().unwrap();
        // This one does not know that yet, and finds it out before it asks for songs.
        assert_eq!(songs(library).unwrap(), "Artist - One.m4a");
        let asked = setup.youtube.calls_about("PL1");
        library.refresh(&mix()).unwrap();
        assert_eq!(setup.youtube.calls_about("PL1"), asked);
        let now = library.folder(path).unwrap();
        assert_eq!(now.id, "PL2");
        for library in [library, &other] {
            assert_eq!(songs(library).unwrap(), "Artist - Two.m4a");
        }
        // What was said about others is still right.
        assert!(library.paused(LIKED_SONGS).is_some());

        // Whoever loads the folders forgets what is wrong now, and nothing else.
        setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        library.refresh_folders().unwrap();
        library.refresh(&mix()).unwrap();
        assert!(other.load_saved());
        assert_eq!(songs(&other).unwrap(), "Artist - One.m4a");
        // The songs of the folder that is saved stay, whatever this process knew.
        setup.youtube.set_library(&[("PL2", "Mix")], &[]);
        library.refresh_folders().unwrap();
        library.refresh(&now).unwrap();
        other.refresh_folders().unwrap();
        assert_eq!(songs(&other).unwrap(), "Artist - Two.m4a");

        // What was said about the earlier folder is not about this one.
        library.hold(&now, Err("Offline".into()));
        assert!(library.paused(path).is_some());
        setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        other.refresh_folders().unwrap();
        assert!(library.load_saved());
        assert!(library.paused(path).is_none());
        // Not even when there was none in between.
        library.refresh(&mix()).unwrap();
        for list in [&[("PL3", "Other")], &[("PL2", "Mix")]] {
            setup.youtube.set_library(list, &[]);
            other.refresh_folders().unwrap();
            assert!(library.load_saved());
        }
        assert_eq!(songs(library), None);
    }

    #[test]
    fn a_folder_that_changes_during_a_fetch_is_fetched_again() {
        let setup = setup();
        let library = &setup.library;
        library.set_folders(vec![mix()]);
        let late = format!("WAIT\n{}", fake_youtube::playlist(&[ONE], 1));
        setup.youtube.set_ytdlp("PL1", &[late]);
        setup.youtube.set_playlist("PL2", &[TWO]);
        std::thread::scope(|scope| {
            let fetch = scope.spawn(|| library.fetch(&mix()).unwrap());
            eventually("the question", || setup.youtube.calls_about("PL1") == 1);
            let folders = [liked(), folder(Kind::Playlist, "PL2", MIX)];
            library.store.set(REGISTRY_KEY, folders);
            setup.youtube.go_on();
            let (listing, ids) = fetch.join().unwrap();
            assert_eq!(names(&listing), ["Artist - Two.m4a"]);
            assert!(ids.contains(TWO.0) && !ids.contains(ONE.0));
        });
    }

    #[test]
    fn a_failed_fetch_never_returns_the_songs_of_another_folder() {
        let setup = setup();
        let library = &setup.library;
        library.set_folders(vec![mix()]);
        setup.youtube.set_playlist("PL1", &[ONE]);
        library.refresh(&mix()).unwrap();
        let late = format!("WAIT\n{}", fake_youtube::playlist(&[ONE], 1));
        setup.youtube.set_ytdlp("PL1", &[late]);
        setup.youtube.set_ytdlp("PL2", &["ERROR: Offline".into()]);
        std::thread::scope(|scope| {
            let fetch = scope.spawn(|| library.listing_since(&mix(), unix_now()));
            eventually("the question", || setup.youtube.calls_about("PL1") == 2);
            let folders = [liked(), folder(Kind::Playlist, "PL2", MIX)];
            library.store.set(REGISTRY_KEY, folders);
            setup.youtube.go_on();
            let error = fetch.join().unwrap().unwrap_err();
            assert!(format!("{error:#}").contains("Offline"), "{error:#}");
        });
    }

    #[test]
    fn songs_that_another_process_saved_are_not_fetched() {
        let setup = setup();
        let library = &setup.library;
        library.set_folders(vec![mix()]);
        let other = open(&setup.youtube, &setup.folder, PAUSE);
        setup.youtube.set_library(&[("PL2", "Mix")], &[]);
        setup.youtube.set_playlist("PL2", &[TWO]);
        other.refresh_folders().unwrap();
        let now = other.folder(MIX).unwrap();
        other.refresh(&now).unwrap();
        let listing = library.listing(&mix()).unwrap();
        assert_eq!(names(&listing), ["Artist - Two.m4a"]);
        assert_eq!(setup.youtube.calls_about("PL2"), 1);
    }

    #[test]
    fn newer_songs_that_another_process_saved_are_used() {
        let setup = setup();
        let library = &setup.library;
        library.set_folders(vec![mix()]);
        library.store.set(REGISTRY_KEY, [mix()]);
        setup.youtube.set_playlist("PL1", &[ONE]);
        library.refresh(&mix()).unwrap();
        let time = unix_now();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        open(&setup.youtube, &setup.folder, PAUSE)
            .refresh(&mix())
            .unwrap();
        for _ in 0..2 {
            let (listing, is_new) = library.listing_since(&mix(), time).unwrap();
            assert_eq!((listing.tracks.len(), is_new), (2, false));
        }
        assert_eq!(setup.youtube.calls_about("PL1"), 2);
        assert!(library.listing_since(&mix(), unix_now()).unwrap().1);
        assert_eq!(setup.youtube.calls_about("PL1"), 3);

        // Also when the other process knows another folder with this path.
        let time = unix_now();
        let other = open(&setup.youtube, &setup.folder, PAUSE);
        setup.youtube.set_library(&[("PL2", "Mix")], &[]);
        setup.youtube.set_playlist("PL2", &[TWO]);
        other.refresh_folders().unwrap();
        other.refresh(&other.folder(MIX).unwrap()).unwrap();
        let (listing, is_new) = library.listing_since(&mix(), time).unwrap();
        assert_eq!((names(&listing), is_new), (vec!["Artist - Two.m4a"], false));
        assert_eq!(setup.youtube.calls_about("PL2"), 1);
    }

    #[test]
    fn songs_that_are_deleted_while_they_are_read_are_not_used() {
        let setup = setup();
        let library = &setup.library;
        let now = folder(Kind::Playlist, "PL2", MIX);
        library.set_folders(vec![now.clone()]);
        let tracks = (0..3000).map(|number| track(&entry(&number.to_string(), "One", "A")));
        let tracks: Vec<_> = tracks.collect();
        let key = tracks_key(MIX);
        for number in 0..40 {
            // As an earlier version left it.
            library.store.set(&key, &tracks);
            library.store.set(REGISTRY_KEY, [mix()]);
            std::thread::scope(|scope| {
                let reader = scope.spawn(|| library.peek(MIX));
                std::thread::sleep(Duration::from_millis(number));
                let others = [key.clone()];
                assert!(library.store.replace(REGISTRY_KEY, [&now], &others));
                assert!(reader.join().unwrap().is_none(), "{number}");
            });
        }
    }

    #[test]
    fn songs_that_belong_to_another_folder_are_ignored() {
        let setup = setup();
        let library = &setup.library;
        library.set_folders(vec![mix()]);
        library.store.set(REGISTRY_KEY, [mix()]);
        let key = tracks_key(MIX);
        let tracks = [track(&entry("a", "A", "B"))];
        let cases = [(None, true), (source("PL1"), true), (source("PL2"), false)];
        for (source, is_known) in cases {
            library.store.set_from(&key, &tracks, source.clone());
            library.reload();
            assert_eq!(library.peek(MIX).is_some(), is_known, "{source:?}");
        }
        // Nor does a change of the known songs replace them.
        library.store.set_from(&key, &tracks, source("PL1"));
        library.peek(MIX).unwrap();
        library.store.set_from(&key, &tracks, source("PL2"));
        library.replace_track("a", &new_song("b", "B"));
        let saved = library.store.get(&key).unwrap();
        assert_eq!(saved.source, source("PL2"));
        assert_eq!(values::<Track>(Some(saved.value))[0].id, "a");
        assert_eq!(library.peek(MIX).unwrap().tracks[0].id, "b");
    }

    #[test]
    fn songs_that_an_earlier_version_saved_stay() {
        let setup = setup();
        let library = &setup.library;
        setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        library.refresh_folders().unwrap();
        let tracks = [track(&entry("a", "A", "B"))];
        library.store.set(&tracks_key(MIX), &tracks);
        library.refresh_folders().unwrap();
        assert_eq!(library.peek(MIX).unwrap().tracks[0].id, "a");
        // It did not save from which browser they are either.
        library.store.use_browser("brave");
        assert!(!library.store.take());
        library.reload();
        assert!(library.load_saved());
        library.refresh_folders().unwrap();
        // YouTube has forgotten this name.
        let gone = [("a", "[Deleted video]", "", 0)];
        setup.youtube.set_playlist("PL1", &gone);
        let listing = library.refresh(&mix()).unwrap();
        assert_eq!(names(&listing), ["B - A.m4a"]);
    }

    #[test]
    fn the_likes_of_an_earlier_version_need_no_saved_folders() {
        let setup = setup();
        let library = &setup.library;
        let tracks = [track(&entry("a", "A", "B"))];
        library.store.set(&tracks_key(LIKED_SONGS), &tracks);
        for _ in 0..2 {
            library.reload();
            assert_eq!(library.peek(LIKED_SONGS).unwrap().tracks[0].id, "a");
            library.refresh_folders().unwrap();
        }
    }

    #[test]
    fn songs_that_were_saved_after_a_clear_stay() {
        let setup = setup();
        let library = &setup.library;
        setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        setup.youtube.set_playlist("PL1", &[ONE]);
        library.refresh_folders().unwrap();
        library.store.clear();
        library.reload();
        library.listing(&mix()).unwrap();
        library.refresh_folders().unwrap();
        for reload in [false, true] {
            if reload {
                library.reload();
            }
            assert!(library.peek(MIX).is_some());
        }
    }

    /// Makes the changes of the database that match fail.
    fn break_database(setup: &Setup, change: &str) -> rusqlite::Connection {
        let path = setup.folder.path().join("cache.db");
        let database = rusqlite::Connection::open(path).unwrap();
        let trigger = format!(
            "CREATE TRIGGER broken BEFORE {change} BEGIN SELECT RAISE(FAIL, 'broken'); END"
        );
        database.execute_batch(&trigger).unwrap();
        database
    }

    fn repair_database(database: &rusqlite::Connection) {
        database.execute_batch("DROP TRIGGER broken").unwrap();
    }

    #[test]
    fn a_full_disk_does_not_hide_new_folders() {
        let setup = setup();
        let library = &setup.library;
        let other = open(&setup.youtube, &setup.folder, PAUSE);
        let use_id = |library: &Library, id: &str| {
            setup.youtube.set_library(&[(id, "Mix")], &[]);
            library.refresh_folders().unwrap();
        };
        let id = || {
            assert!(library.load_saved());
            library.folder(MIX).unwrap().id
        };
        use_id(library, "PL1");
        let database = break_database(&setup, "INSERT ON cache_entries");
        use_id(library, "PL2");
        assert_eq!(id(), "PL2");
        // With space again, others can change them too.
        repair_database(&database);
        for new in ["PL3", "PL4"] {
            use_id(&other, new);
            assert_eq!(id(), new);
        }

        // Someone else can save newer ones while this process waits to save its own.
        std::thread::scope(|scope| {
            let changing = lock(&library.changing);
            setup.youtube.set_library(&[("PL5", "Mix")], &[]);
            let asked = setup.youtube.requests("FEmusic_liked_albums").len();
            let refresh = scope.spawn(|| library.refresh_folders().unwrap());
            eventually("the new folders", || {
                setup.youtube.requests("FEmusic_liked_albums").len() > asked
            });
            use_id(&other, "PL6");
            let database = break_database(&setup, "INSERT ON cache_entries");
            drop(changing);
            refresh.join().unwrap();
            assert_eq!(library.folder(MIX).unwrap().id, "PL5");
            assert_eq!(id(), "PL6");
            use_id(library, "PL7");
            repair_database(&database);
        });

        // Whoever deletes everything wants everything again.
        library.store.clear();
        assert!(!library.load_saved());
        assert_eq!(library.folder(MIX).unwrap().id, "PL7");
    }

    #[test]
    fn songs_that_could_not_be_saved_are_not_new_for_others() {
        let setup = setup();
        let library = &setup.library;
        library.set_folders(vec![mix()]);
        library.store.set(REGISTRY_KEY, [mix()]);
        setup.youtube.set_playlist("PL1", &[ONE]);
        library.refresh(&mix()).unwrap();
        let change = "INSERT ON cache_entries WHEN new.key GLOB '*_processed'";
        let database = break_database(&setup, change);
        let time = unix_now();
        library.refresh(&mix()).unwrap();
        repair_database(&database);
        let other = open(&setup.youtube, &setup.folder, PAUSE);
        assert!(other.listing_since(&mix(), time).unwrap().1);
    }

    #[test]
    fn songs_of_an_earlier_version_never_become_those_of_another_folder() {
        for broken in ["INSERT", "DELETE"] {
            let setup = setup();
            let library = &setup.library;
            let first = |library: &Library, path: &str| {
                let listing = library.peek(path)?;
                Some(listing.tracks[0].id.clone())
            };
            let old = [("PL1", "Mix"), ("PL3", "Other")];
            setup.youtube.set_library(&old, &[]);
            library.refresh_folders().unwrap();
            let paths = [MIX, "/playlists/Other", LIKED_SONGS];
            for path in paths {
                let tracks = [track(&entry("a", "A", "B"))];
                library.store.set(&tracks_key(path), &tracks);
                assert_eq!(first(library, path).unwrap(), "a");
            }
            let database = break_database(&setup, &format!("{broken} ON cache_entries"));
            let new = [("PL2", "Mix"), ("PL3", "Other")];
            setup.youtube.set_library(&new, &[]);
            library.refresh_folders().unwrap();
            let now = library.folder(MIX).unwrap();
            assert_eq!(now.id, "PL2");
            library.reload();
            let known = paths.map(|path| first(library, path).is_some());
            assert_eq!(known, [false, true, true], "{broken}");

            if broken == "INSERT" {
                setup.youtube.set_playlist("PL2", &[TWO]);
                library.refresh(&now).unwrap();
                repair_database(&database);
                library.replace_track(TWO.0, &new_song("b", "B"));
                assert_eq!(first(library, MIX).unwrap(), "b");
            } else {
                repair_database(&database);
            }
            // Whoever comes later knows the earlier folder with its songs.
            let other = open(&setup.youtube, &setup.folder, PAUSE);
            assert!(other.load_saved());
            assert_eq!(other.folder(MIX).unwrap().id, "PL1");
            assert_eq!(first(&other, MIX).unwrap(), "a");
            other.refresh_folders().unwrap();
            let known = paths.map(|path| first(&other, path).is_some());
            assert_eq!(known, [false, true, true], "{broken}");
        }
    }

    fn source(id: &str) -> Option<Source> {
        let id = id.to_owned();
        Some(Source { id, fetched: 1. })
    }

    fn liked() -> Folder {
        Folder::liked_songs()
    }

    fn names(listing: &Listing) -> Vec<&str> {
        let tracks = listing.tracks.iter();
        tracks.map(|track| track.filename.as_str()).collect()
    }

    fn paths(library: &Library) -> Vec<String> {
        let folders = library.folders().into_iter();
        folders.map(|folder| folder.path).collect()
    }

    fn entry(id: &str, title: &str, artist: &str) -> Entry {
        Entry {
            id: id.into(),
            title: Some(title.into()),
            artist: Some(artist.into()),
            duration: None,
        }
    }

    #[test]
    fn folders_are_fetched_saved_and_loaded() {
        let setup = setup();
        assert!(!setup.library.load_saved());
        setup.youtube.set_library(
            &[
                ("LM", "Liked Music"),
                ("SE", "Episodes"),
                ("PL1", "Rock/Metal"),
            ],
            &[("MPREb_1", "First Album")],
        );
        setup.library.refresh_folders().unwrap();
        let expected = [
            liked(),
            folder(Kind::Playlist, "LM", "/playlists/Liked Music"),
            folder(Kind::Playlist, "PL1", "/playlists/Rock-Metal"),
            folder(Kind::Album, "MPREb_1", "/albums/First Album"),
        ];
        assert_eq!(setup.library.folders(), expected);
        let again = open(&setup.youtube, &setup.folder, PAUSE);
        assert!(again.folders().is_empty());
        assert!(again.load_saved());
        assert_eq!(again.folders(), expected);
        assert_eq!(
            again.folder("/albums/First Album"),
            Some(expected[3].clone())
        );
        assert_eq!(again.folder("/albums/Other"), None);
    }

    #[test]
    fn a_library_without_folders_is_not_worth_loading() {
        let setup = setup();
        setup.library.refresh_folders().unwrap();
        assert_eq!(setup.library.folders(), [liked()]);
        assert!(!open(&setup.youtube, &setup.folder, PAUSE).load_saved());
    }

    #[test]
    fn a_failed_refresh_keeps_the_folders() {
        let setup = setup();
        setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        setup.library.refresh_folders().unwrap();
        let refused = Answer::Error(400, String::new());
        setup
            .youtube
            .set_answers("FEmusic_liked_albums", vec![refused]);
        assert!(setup.library.refresh_folders().is_err());
        assert_eq!(paths(&setup.library), ["/liked_songs", "/playlists/Mix"]);
    }

    #[test]
    fn a_big_loss_must_show_up_twice() {
        let setup = setup();
        let youtube = &setup.youtube;
        let five = [
            ("P1", "1"),
            ("P2", "2"),
            ("P3", "3"),
            ("P4", "4"),
            ("P5", "5"),
        ];
        youtube.set_library(&five, &[]);
        setup.library.refresh_folders().unwrap();
        let page = |count: usize| {
            let items: Vec<_> = (1..=count)
                .map(|number| (format!("VLP{number}"), number.to_string()))
                .collect();
            let items: Vec<_> = items
                .iter()
                .map(|(id, title)| (id.as_str(), title.as_str()))
                .collect();
            Answer::Json(fake_youtube::library(&items, None, None))
        };
        let refresh = |pages: Vec<Answer>| {
            let asked = youtube.requests("FEmusic_liked_playlists").len();
            youtube.set_answers("FEmusic_liked_playlists", pages);
            setup.library.refresh_folders().unwrap();
            let folders = setup.library.folders().len() - 1;
            (
                folders,
                youtube.requests("FEmusic_liked_playlists").len() - asked,
            )
        };
        assert_eq!(refresh(vec![page(3), page(5)]), (5, 2));
        // Nobody can say whether these are right, so they do not get newer.
        let library = &setup.library;
        age(&setup.folder, 31. * DAY);
        assert_eq!(refresh(vec![page(3), page(5)]), (5, 2));
        assert!(library.has_old_folders());
        assert_eq!(refresh(vec![page(4)]), (4, 1));
        assert!(!library.has_old_folders());
        // Another command has deleted them meanwhile.
        library.store.clear();
        assert_eq!(refresh(vec![page(1), page(4)]), (4, 2));
        assert_eq!(library.saved_folders().0.len(), 5);
        assert_eq!(refresh(vec![page(2), page(2)]), (2, 2));
        // The next clear answer did not fit on the disk, and now there is space.
        let database = break_database(&setup, "INSERT ON cache_entries");
        assert_eq!(refresh(vec![page(5)]), (5, 1));
        assert_eq!(library.saved_folders().0.len(), 3);
        repair_database(&database);
        assert_eq!(refresh(vec![page(1), page(4)]), (5, 2));
        assert_eq!(library.saved_folders().0.len(), 6);
        // The next one did not fit either, and then another process has saved a newer one.
        let database = break_database(&setup, "INSERT ON cache_entries");
        assert_eq!(refresh(vec![page(4)]), (4, 1));
        repair_database(&database);
        let other = open(youtube, &setup.folder, PAUSE);
        youtube.set_answers("FEmusic_liked_playlists", vec![page(6)]);
        other.refresh_folders().unwrap();
        assert_eq!(refresh(vec![page(1), page(5)]), (4, 2));
        assert_eq!(library.saved_folders().0.len(), 7);

        // Another part of this process can find newer ones meanwhile, that do not fit either.
        let newer = [liked(), folder(Kind::Playlist, "P9", "/playlists/9")];
        std::thread::scope(|scope| {
            let changing = lock(&library.changing);
            let asked = youtube.requests("FEmusic_liked_albums").len();
            youtube.set_answers("FEmusic_liked_playlists", vec![page(1), page(2)]);
            let refresh = scope.spawn(|| library.refresh_folders().unwrap());
            eventually("two answers", || {
                youtube.requests("FEmusic_liked_albums").len() == asked + 2
            });
            library.set_folders(newer.to_vec());
            lock(&library.state).unsaved = Some(unix_now());
            drop(changing);
            refresh.join().unwrap();
        });
        assert_eq!(library.folders(), newer);
        assert_eq!(library.saved_folders().0, newer);
    }

    #[test]
    fn losing_a_fifth_of_the_folders_is_normal() {
        let folders = |range: std::ops::Range<u32>| -> Vec<Folder> {
            let folders =
                range.map(|number| folder(Kind::Playlist, "P", &format!("/playlists/{number}")));
            folders.chain([liked()]).collect()
        };
        assert!(!lost_too_many(&folders(0..5), &folders(1..5)));
        assert!(lost_too_many(&folders(0..5), &folders(2..5)));
        assert!(lost_too_many(&folders(0..5), &folders(5..10)));
        assert!(!lost_too_many(&folders(0..0), &folders(0..0)));
        assert!(!lost_too_many(&[], &folders(0..3)));
        assert!(lost_too_many(&folders(0..1), &[]));
    }

    #[test]
    fn a_playlist_is_fetched_once_and_saved() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        assert!(setup.library.peek("/playlists/Mix").is_none());
        assert!(setup.library.peek_recent("/playlists/Mix").is_none());
        let listing = setup.library.listing(&mix()).unwrap();
        assert_eq!(names(&listing), ["Artist - One.m4a", "Artist - Two.m4a"]);
        assert_eq!(
            listing.track("Artist - One.m4a"),
            Some(&Track {
                id: "aaaaaaaaaa1".into(),
                filename: "Artist - One.m4a".into(),
                title: Some("One".into()),
                artist: Some("Artist".into()),
                duration_seconds: Some(61),
            })
        );
        let age = SystemTime::now().duration_since(listing.time()).unwrap();
        assert!(age < Duration::from_secs(60));
        setup.library.listing(&mix()).unwrap();
        assert_eq!(setup.youtube.calls_about("PL1"), 1);

        let again = open(&setup.youtube, &setup.folder, PAUSE);
        let saved = again.peek("/playlists/Mix").unwrap();
        assert_eq!(saved.tracks, listing.tracks);
        // The database notes its own time, a moment later.
        assert!(saved.time - listing.time < 5.0);
    }

    #[test]
    fn an_album_comes_from_the_web_api() {
        let setup = setup();
        let album = fake_youtube::album(&["Artist"], &[ONE]);
        let answer = vec![Answer::Json(album)];
        setup.youtube.set_answers("MPREb_1", answer);
        let folder = folder(Kind::Album, "MPREb_1", "/albums/First");
        let listing = setup.library.listing(&folder).unwrap();
        assert_eq!(names(&listing), ["Artist - One.m4a"]);
        assert!(setup.youtube.calls_about("MPREb_1") == 0);
    }

    #[test]
    fn an_old_list_is_fetched_again() {
        let listing = |time| Listing::new(Vec::new(), time, 0.0);
        assert!(listing(unix_now() - MAX_AGE_SECONDS + 60.0).is_current());
        assert!(!listing(unix_now() - MAX_AGE_SECONDS - 1.0).is_current());
        let setup = setup();
        let old = Arc::new(Listing::new(vec![track(&entry("a", "A", "B"))], 0.0, 0.0));
        setup.library.remember("/playlists/Mix", &old);
        assert!(setup.library.peek("/playlists/Mix").is_none());
    }

    #[test]
    fn a_failure_is_remembered_for_a_while() {
        let mut setup = setup();
        setup.youtube.set_ytdlp("PL1", &["ERROR: no".into()]);
        let error = setup.library.listing(&mix()).unwrap_err();
        assert_eq!(error.to_string(), "no");
        let error = setup.library.listing(&mix()).unwrap_err();
        assert_eq!(error.to_string(), "no");
        assert_eq!(setup.youtube.calls_about("PL1"), 1);
        setup.library.pause = Duration::ZERO;
        setup.youtube.set_playlist("PL1", &[ONE]);
        assert_eq!(setup.library.listing(&mix()).unwrap().tracks.len(), 1);
    }

    #[test]
    fn an_empty_playlist_is_not_fetched_every_time() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[]);
        for _ in 0..2 {
            assert!(setup.library.listing(&mix()).unwrap().tracks.is_empty());
        }
        assert_eq!(setup.youtube.calls_about("PL1"), 1);
        // An answer from elsewhere is used as soon as it is there.
        setup.youtube.set_playlist("PL1", &[ONE]);
        assert_eq!(setup.library.refresh(&mix()).unwrap().tracks.len(), 1);
        assert_eq!(setup.library.listing(&mix()).unwrap().tracks.len(), 1);
    }

    #[test]
    fn partial_answers_never_lose_tracks() {
        let ids = |total, fetched: &[&str], known: &[&str]| {
            let fetched = Playlist {
                entries: fetched.iter().map(|id| entry(id, id, "A")).collect(),
                total,
            };
            let known: Vec<_> = known.iter().map(|id| track(&entry(id, id, "A"))).collect();
            let tracks = Listing::new(merge(&fetched, &known)?, 0.0, 0.0).tracks;
            Some(tracks.into_iter().map(|track| track.id).collect::<Vec<_>>())
        };
        let list = |ids: &[&str]| Some(ids.iter().map(|&id| id.to_owned()).collect::<Vec<_>>());
        assert_eq!(
            ids(Some(2), &["a", "b"], &["b", "c", "d"]),
            list(&["a", "b"])
        );
        assert_eq!(ids(None, &["a"], &["b", "c"]), list(&["a"]));
        assert_eq!(
            ids(Some(9), &["a", "b"], &["b", "c"]),
            list(&["a", "b", "c"])
        );
        assert_eq!(ids(Some(9), &["a"], &["b", "c"]), None);
        assert_eq!(ids(Some(0), &[], &["b"]), None);
    }

    #[test]
    fn a_small_partial_answer_keeps_the_known_tracks() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.listing(&mix()).unwrap();
        setup.youtube.set_ytdlp("PL1", &[playlist(&[THREE], 9)]);
        let listing = setup.library.refresh(&mix()).unwrap();
        assert_eq!(names(&listing), ["Artist - One.m4a", "Artist - Two.m4a"]);
    }

    #[test]
    fn one_fetch_serves_everyone_who_waits() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE]);
        let library = Arc::new(setup.library);
        lock(&library.state)
            .fetching
            .insert("/playlists/Mix".into());
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let library = Arc::clone(&library);
                std::thread::spawn(move || library.listing(&mix()).unwrap().tracks.len())
            })
            .collect();
        // Another folder does not wait for this one.
        setup.youtube.set_playlist("LM", &[ONE, TWO]);
        assert_eq!(library.listing(&liked()).unwrap().tracks.len(), 2);
        assert_eq!(setup.youtube.calls_about("PL1"), 0);
        lock(&library.state).fetching.clear();
        library.fetched.notify_all();
        for thread in threads {
            assert_eq!(thread.join().unwrap(), 1);
        }
        assert_eq!(setup.youtube.calls_about("PL1"), 1);
        eventually("the end of the fetches", || {
            lock(&library.state).fetching.is_empty()
        });
    }

    #[test]
    fn unavailable_tracks_survive_a_restart() {
        let setup = setup();
        let path = "/liked_songs/Artist - One.m4a";
        setup.library.mark_unavailable("a1", path, "gone");
        for library in [&setup.library, &open(&setup.youtube, &setup.folder, PAUSE)] {
            let track = library.unavailable("a1").unwrap();
            assert_eq!(track.path.as_deref(), Some(path));
            assert_eq!(track.reason.as_deref(), Some("gone"));
            assert!(library.unavailable("other").is_none());
        }
    }

    #[test]
    fn a_vain_search_is_remembered_for_a_day() {
        let setup = setup();
        setup
            .library
            .mark_no_replacement("a1", "/liked_songs/A.m4a");
        assert!(setup.library.has_no_replacement("a1"));
        assert!(!setup.library.has_no_replacement("a2"));
        age(&setup.folder, 23.0 * 3600.0);
        assert!(setup.library.has_no_replacement("a1"));
        age(&setup.folder, 25.0 * 3600.0);
        assert!(!setup.library.has_no_replacement("a1"));
    }

    fn song(id: &str, artists: &[&str], duration: Option<u64>) -> Song {
        Song {
            id: id.into(),
            title: "New title".into(),
            artists: artists.iter().map(|&name| name.to_owned()).collect(),
            duration,
        }
    }

    #[test]
    fn a_replacement_keeps_the_file_name() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.set_folders(vec![liked(), mix()]);
        setup.library.listing(&mix()).unwrap();
        let path = "/playlists/Mix/Artist - One.m4a";
        setup.library.mark_unavailable("aaaaaaaaaa1", path, "gone");
        setup.library.mark_no_replacement("aaaaaaaaaa1", path);
        let new = song("new1", &["B - Topic", "C"], None);
        setup.library.replace_track("aaaaaaaaaa1", &new);
        let library = open(&setup.youtube, &setup.folder, PAUSE);
        let listing = library.peek("/playlists/Mix").unwrap();
        assert_eq!(
            listing.tracks[0],
            Track {
                id: "new1".into(),
                filename: "Artist - One.m4a".into(),
                title: Some("New title".into()),
                artist: Some("B, C".into()),
                duration_seconds: Some(61),
            }
        );
        assert_eq!(listing.tracks[1].id, "aaaaaaaaaa2");
        assert!(library.unavailable("aaaaaaaaaa1").is_none());
        assert!(setup.library.unavailable("aaaaaaaaaa1").is_none());
        assert!(!library.has_no_replacement("aaaaaaaaaa1"));
        assert_eq!(library.replacement("aaaaaaaaaa1"), Some(new));
        assert_eq!(library.replacement("new1"), None);
    }

    /// The ID in the account, the file name and the song of every dead like.
    fn dead_likes(library: &Library) -> Vec<(String, String, Option<String>)> {
        let dead = library.dead_likes().into_iter();
        dead.map(|dead| (dead.id, dead.path, dead.song.map(|song| song.id)))
            .collect()
    }

    fn dead(id: &str, path: &str, song: Option<&str>) -> (String, String, Option<String>) {
        (id.into(), path.into(), song.map(str::to_owned))
    }

    #[test]
    fn a_replacement_is_used_everywhere_and_after_a_refresh() {
        let setup = setup();
        let library = &setup.library;
        setup
            .youtube
            .set_library(&[("PL1", "Mix"), ("PL2", "Two")], &[]);
        library.refresh_folders().unwrap();
        for id in ["LM", "PL1", "PL2"] {
            setup.youtube.set_playlist(id, &[ONE, TWO]);
        }
        for folder in library.folders().iter().take(2) {
            library.listing(folder).unwrap();
        }
        library.replace_track("aaaaaaaaaa1", &song("new1", &["B"], None));
        // The first one died as well.
        library.replace_track("new1", &song("new2", &["C"], None));
        library.replace_track("other", &song("new3", &["D"], None));
        let first = |library: &Library, path: &str| {
            library
                .peek(path)
                .map(|listing| listing.tracks[0].id.clone())
        };
        assert_eq!(first(library, "/liked_songs").as_deref(), Some("new2"));
        assert_eq!(first(library, "/playlists/Mix").as_deref(), Some("new2"));
        assert_eq!(first(library, "/playlists/Two"), None);
        // YouTube goes on listing the dead track.
        let library = &open(&setup.youtube, &setup.folder, PAUSE);
        library.load_saved();
        for folder in library.folders() {
            let listing = library.refresh(&folder).unwrap();
            assert_eq!(listing.tracks[0].id, "new2", "{}", folder.path);
            assert_eq!(names(&listing)[0], "Artist - One.m4a");
        }

        // The first one plays again.
        library.replace_track("new2", &song("aaaaaaaaaa1", &["Artist"], None));
        assert_eq!(
            first(library, "/liked_songs").as_deref(),
            Some("aaaaaaaaaa1")
        );
        let listing = library.refresh(&mix()).unwrap();
        assert_eq!(listing.tracks[0].id, "aaaaaaaaaa1");
        assert_eq!(library.replacement("aaaaaaaaaa1"), None);
    }

    #[test]
    fn dead_likes_are_those_of_the_account() {
        let setup = setup();
        let library = &setup.library;
        let (one, two) = (
            "/liked_songs/Artist - One.m4a",
            "/liked_songs/Artist - Two.m4a",
        );
        assert_eq!(dead_likes(library), []);
        // Replaced in a playlist, before anyone knows what is liked.
        library.replace_track("aaaaaaaaaa2", &song("new8", &["B"], None));
        setup.youtube.set_playlist("LM", &[ONE, TWO]);
        library.listing(&liked()).unwrap();
        assert_eq!(
            dead_likes(library),
            [dead("aaaaaaaaaa2", two, Some("new8"))]
        );
        library.forget("aaaaaaaaaa2");
        library.refresh(&liked()).unwrap();
        assert_eq!(dead_likes(library), []);
        // Where it was found dead does not matter, only whether it is liked.
        library.mark_unavailable("aaaaaaaaaa1", "/playlists/Mix/Other name.m4a", "gone");
        library.mark_unavailable("other", "/liked_songs/Artist - Two.m4a", "gone");
        assert_eq!(dead_likes(library), [dead("aaaaaaaaaa1", one, None)]);
        library.replace_track("aaaaaaaaaa1", &song("new1", &["B"], None));
        library.replace_track("other", &song("new9", &["B"], None));
        assert_eq!(
            dead_likes(library),
            [dead("aaaaaaaaaa1", one, Some("new1"))]
        );
        library.mark_unavailable("aaaaaaaaaa2", two, "gone");
        // The account knows nothing of a replacement that died.
        library.mark_unavailable("new1", one, "gone");
        let expected = [
            dead("aaaaaaaaaa2", two, None),
            dead("aaaaaaaaaa1", one, Some("new1")),
        ];
        assert_eq!(dead_likes(library), expected);
        library.replace_track("new1", &song("new2", &["C"], None));
        let expected = [
            dead("aaaaaaaaaa2", two, None),
            dead("aaaaaaaaaa1", one, Some("new2")),
        ];
        assert_eq!(dead_likes(library), expected);

        // Someone removed the like elsewhere. A partial answer cannot tell that.
        let partial = playlist(&[TWO, ("aaaaaaaaaa3", "Three", "Artist", 63)], 3);
        setup.youtube.set_ytdlp("LM", &[partial]);
        library.refresh(&liked()).unwrap();
        assert_eq!(dead_likes(library), expected);
        setup.youtube.set_playlist("LM", &[TWO]);
        library.refresh(&liked()).unwrap();
        assert_eq!(dead_likes(library), [dead("aaaaaaaaaa2", two, None)]);
        // Or did all that `repair` does.
        let new = ("new2", "One", "Artist", 61);
        setup.youtube.set_playlist("LM", &[new, TWO]);
        library.refresh(&liked()).unwrap();
        assert_eq!(dead_likes(library), [dead("aaaaaaaaaa2", two, None)]);
        // It is back, and a partial answer is enough to know that.
        let partial = playlist(&[ONE, TWO], 3);
        setup.youtube.set_ytdlp("LM", &[partial]);
        library.refresh(&liked()).unwrap();
        assert_eq!(dead_likes(library), expected);
        library.reload();
        assert_eq!(dead_likes(library), expected);

        library.replace_track("new2", &song("new3", &["C"], None));
        assert_eq!(
            dead_likes(library)[1],
            dead("aaaaaaaaaa1", one, Some("new3"))
        );
        library.remove_like("aaaaaaaaaa1");
        library.remove_like("nothing");
        assert_eq!(dead_likes(library), [dead("aaaaaaaaaa2", two, None)]);
        // Other folders still need the replacement.
        assert_eq!(library.replacement("aaaaaaaaaa1").unwrap().id, "new3");
    }

    #[test]
    fn a_dead_replacement_that_the_account_likes_is_a_dead_like() {
        let setup = setup();
        let library = &setup.library;
        let one = "/liked_songs/Artist - One.m4a";
        setup.youtube.set_playlist("LM", &[ONE, TWO]);
        library.listing(&liked()).unwrap();
        library.replace_track("aaaaaaaaaa1", &song("new1", &["B"], None));
        // `repair` moved the like, and then that one died too.
        library.remove_like("aaaaaaaaaa1");
        library.replace_track("new1", &song("new2", &["B"], None));
        assert_eq!(dead_likes(library), [dead("new1", one, Some("new2"))]);
        assert_eq!(library.replacement("aaaaaaaaaa1").unwrap().id, "new2");
        library.remove_like("new1");
        assert_eq!(dead_likes(library), []);

        // One song stands for two likes, dies, and only one of them is repaired.
        setup.youtube.set_playlist("LM", &[ONE, TWO]);
        library.refresh(&liked()).unwrap();
        library.replace_track("aaaaaaaaaa2", &song("new2", &["B"], None));
        library.replace_track("new2", &song("new3", &["B"], None));
        let expected = [
            dead("aaaaaaaaaa1", one, Some("new3")),
            dead("aaaaaaaaaa2", one, Some("new3")),
        ];
        assert_eq!(dead_likes(library), expected);
        library.remove_like("aaaaaaaaaa1");
        assert_eq!(dead_likes(library), expected[1..]);
    }

    #[test]
    fn a_like_that_an_answer_lacks_is_not_gone() {
        let setup = setup();
        let library = &setup.library;
        let ids: Vec<_> = (0..40).map(|number| format!("id{number}")).collect();
        let songs = ids.iter().map(|id| (id.as_str(), "Song", "Artist", 61));
        let songs: Vec<_> = songs.collect();
        let likes = |songs: &[fake_youtube::Track], total: usize| {
            setup.youtube.set_ytdlp("LM", &[playlist(songs, total)]);
            library.current_likes().unwrap().len()
        };
        assert_eq!(likes(&songs, 40), 40);
        library.replace_track("id0", &song("new", &["B"], None));
        // YouTube says that there is one more.
        assert_eq!(likes(&songs[1..], 40), 39);
        assert!(library.replaced()[0].liked);
        assert_eq!(likes(&songs[1..], 39), 39);
        assert!(!library.replaced()[0].liked);
        // The known tracks stay, but nobody knows whether the account still likes them.
        assert_eq!(likes(&[], 0), 0);
        assert_eq!(library.peek(LIKED_SONGS).unwrap().tracks.len(), 39);
    }

    #[test]
    fn tracks_keep_the_names_that_youtube_forgets() {
        let setup = setup();
        setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        setup.library.refresh_folders().unwrap();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.listing(&mix()).unwrap();
        let gone = [
            ("aaaaaaaaaa1", "[Deleted video]", "", 0),
            ("aaaaaaaaaa2", "[Private video]", "", 0),
            ("aaaaaaaaaa3", "[Private video]", "", 0),
        ];
        setup.youtube.set_playlist("PL1", &gone);
        // A playlist is fetched again when the saved list is too old, by a program that
        // started since.
        let names = || {
            age(&setup.folder, 31.0 * DAY);
            let library = open(&setup.youtube, &setup.folder, PAUSE);
            assert!(library.load_saved());
            library.refresh_folders().unwrap();
            let listing = library.listing(&mix()).unwrap();
            let tracks = listing.tracks.iter();
            tracks
                .map(|track| (track.id.clone(), track.filename.clone()))
                .collect::<Vec<_>>()
        };
        let expected = |first: &str| {
            [
                (first.to_owned(), "Artist - One.m4a".to_owned()),
                ("aaaaaaaaaa2".to_owned(), "Artist - Two.m4a".to_owned()),
                (
                    "aaaaaaaaaa3".to_owned(),
                    "Unknown Artist - [Private video].m4a".to_owned(),
                ),
            ]
        };
        assert_eq!(names(), expected("aaaaaaaaaa1"));
        let new = song("new1", &["B"], None);
        // A program that does not know this folder leaves its saved list alone.
        open(&setup.youtube, &setup.folder, PAUSE).replace_track("aaaaaaaaaa1", &new);
        // The saved list has the dead track the first time, and its replacement the second time.
        assert_eq!(names(), expected("new1"));
        assert_eq!(names(), expected("new1"));
    }

    #[test]
    fn a_name_can_come_from_another_folder() {
        let setup = setup();
        let library = &setup.library;
        let lists = [("PL1", "Mix"), ("PL2", "Hits"), ("PL3", "Rock")];
        setup.youtube.set_library(&lists, &[]);
        library.refresh_folders().unwrap();
        let gone = [
            ("aaaaaaaaaa1", "[Deleted video]", "", 0),
            ("aaaaaaaaaa2", "[Private video]", "", 0),
        ];
        let show = |path: &str| {
            let listing = library.listing(&library.folder(path).unwrap()).unwrap();
            let tracks = listing.tracks.iter();
            tracks
                .map(|track| track.filename.clone())
                .collect::<Vec<_>>()
        };
        for id in ["PL1", "PL2"] {
            setup.youtube.set_playlist(id, &gone);
        }
        let unknown = [
            "Unknown Artist - [Deleted video].m4a",
            "Unknown Artist - [Private video].m4a",
        ];
        assert_eq!(show("/playlists/Mix"), unknown);
        setup.youtube.set_playlist("LM", &[ONE]);
        setup.youtube.set_playlist("PL3", &[TWO]);
        show(LIKED_SONGS);
        show("/playlists/Rock");
        let known = ["Artist - One.m4a", "Artist - Two.m4a"];
        assert_eq!(show("/playlists/Hits"), known);

        // A file keeps its name until the next refresh, but its song can be searched.
        assert_eq!(show("/playlists/Mix"), unknown);
        let path = format!("/playlists/Mix/{}", unknown[0]);
        let track = library.find_track("aaaaaaaaaa1", &path).unwrap();
        assert_eq!(track.title.as_deref(), Some("One"));
        library.replace_track("aaaaaaaaaa1", &song("new1", &["B"], None));
        assert_eq!(show("/playlists/Mix"), unknown);
        let listing = library.refresh(&mix()).unwrap();
        assert_eq!(names(&listing), known);
        assert_eq!(listing.tracks[0].id, "new1");
    }

    #[test]
    fn only_replacements_are_remembered_for_long() {
        let setup = setup();
        setup.library.mark_unavailable("dead", "/a", "gone");
        let new = song("new", &["B"], None);
        setup.library.replace_track("replaced", &new);
        age(&setup.folder, 29.0 * DAY);
        let library = open(&setup.youtube, &setup.folder, PAUSE);
        assert!(library.unavailable("dead").is_some());
        assert!(library.old_replacements().is_empty());
        age(&setup.folder, 31.0 * DAY);
        library.reload();
        assert!(library.unavailable("dead").is_none());
        assert_eq!(library.replacement("replaced"), Some(new));
        assert_eq!(library.old_replacements(), ["replaced"]);
        // Another process found a better one meanwhile.
        let newer = song("newer", &["B"], None);
        setup.library.replace_track("replaced", &newer);
        age(&setup.folder, 31.0 * DAY);
        library.keep_replacement("replaced");
        library.keep_replacement("unknown");
        assert!(library.old_replacements().is_empty());
        library.reload();
        assert_eq!(library.replacement("replaced"), Some(newer));
        assert_eq!(library.replacement("unknown"), None);
    }

    #[test]
    fn a_saved_list_uses_the_replacements_of_another_process() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        let other = open(&setup.youtube, &setup.folder, PAUSE);
        other.replace_track("aaaaaaaaaa1", &song("new1", &["B"], None));
        // This one does not know that yet when it saves the list.
        setup.library.listing(&mix()).unwrap();
        setup.library.reload();
        let listing = setup.library.peek("/playlists/Mix").unwrap();
        assert_eq!(listing.tracks[0].id, "new1");
    }

    #[test]
    fn a_folder_never_shows_the_tracks_of_another_one() {
        let setup = setup();
        let library = &setup.library;
        let tracks_of = |path: &str| {
            let folder = library.folder(path).unwrap();
            let listing = library.listing(&folder).unwrap();
            listing
                .tracks
                .iter()
                .map(|track| track.id.clone())
                .collect::<Vec<_>>()
        };
        setup.youtube.set_playlist("PL1", &[ONE]);
        setup.youtube.set_playlist("PL2", &[TWO]);
        setup
            .youtube
            .set_library(&[("PL1", "Hits"), ("PL3", "Other")], &[]);
        setup.youtube.set_playlist("PL3", &[TWO]);
        library.refresh_folders().unwrap();
        assert_eq!(tracks_of("/playlists/Hits"), ["aaaaaaaaaa1"]);
        assert_eq!(tracks_of("/playlists/Other"), ["aaaaaaaaaa2"]);

        // A new playlist takes the name.
        setup
            .youtube
            .set_library(&[("PL2", "Hits"), ("PL1", "Hits"), ("PL3", "Other")], &[]);
        library.refresh_folders().unwrap();
        assert!(library.peek("/playlists/Other").is_some());
        assert_eq!(tracks_of("/playlists/Hits"), ["aaaaaaaaaa2"]);
        assert_eq!(tracks_of("/playlists/Hits [PL1]"), ["aaaaaaaaaa1"]);

        // The Python version saved the tracks of one of them for both.
        let hits = |id: &str| folder(Kind::Playlist, id, "/playlists/Hits");
        let folders = [
            liked(),
            hits("PL2"),
            hits("PL1"),
            folder(Kind::Playlist, "PL3", "/playlists/Other"),
        ];
        let save_like_python = || {
            let key = tracks_key("/playlists/Hits");
            library.store.set(&key, [track(&entry(TWO.0, "Two", "A"))]);
            library.store.set(REGISTRY_KEY, &folders);
            assert!(library.load_saved());
            library.reload();
            // Nobody knows which of them it is about.
            assert!(library.peek("/playlists/Hits").is_none());
        };
        save_like_python();
        library.refresh_folders().unwrap();
        assert!(library.peek("/playlists/Hits").is_none());
        // Even if one of them is the only one now.
        save_like_python();
        let left = [("PL1", "Hits"), ("PL3", "Other")];
        setup.youtube.set_library(&left, &[]);
        library.refresh_folders().unwrap();
        assert!(library.peek("/playlists/Hits").is_none());

        // Whoever asks for the earlier folder gets the one that has this path now.
        let listing = library.refresh(&hits("PL2")).unwrap();
        assert_eq!(listing.tracks[0].id, ONE.0);
    }

    #[test]
    fn a_dead_like_can_be_removed() {
        let setup = setup();
        let library = &setup.library;
        // Nothing to change where nothing is known.
        library.remove_liked_song("aaaaaaaaaa1");
        assert!(library.peek("/liked_songs").is_none());
        for (id, folder) in [("PL1", mix()), ("LM", liked())] {
            setup.youtube.set_playlist(id, &[ONE, TWO]);
            library.listing(&folder).unwrap();
        }
        let path = "/liked_songs/Artist - One.m4a";
        library.mark_unavailable("aaaaaaaaaa1", path, "gone");
        library.remove_liked_song("aaaaaaaaaa1");
        let names_in = |path: &str| {
            let listing = library.peek(path).unwrap();
            listing
                .tracks
                .iter()
                .map(|track| track.filename.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(names_in("/liked_songs"), ["Artist - Two.m4a"]);
        // It is as dead as before in the other folders.
        assert_eq!(names_in("/playlists/Mix").len(), 2);
        assert!(library.unavailable("aaaaaaaaaa1").is_some());

        // So is what played instead of it.
        library.replace_track("aaaaaaaaaa2", &song("new2", &["C"], None));
        assert_eq!(dead_likes(library).len(), 1);
        library.remove_liked_song("aaaaaaaaaa2");
        assert_eq!(dead_likes(library), []);
        // A list without tracks is as good as none.
        library.reload();
        assert!(library.peek("/liked_songs").is_none());
    }

    fn listed(listing: &Listing) -> Vec<String> {
        let ids = listing.tracks.iter().map(|track| track.id.clone());
        ids.collect()
    }

    /// The cache can have them in another order.
    #[test]
    fn the_newest_like_is_the_first_one() {
        let setup = setup();
        let library = &setup.library;
        setup.youtube.set_playlist("LM", &[ONE]);
        library.refresh(&liked()).unwrap();
        for id in ["n1", "n2"] {
            library.add_liked_song(&entry(id, id, "A"));
        }
        let key = like_key("n1");
        let first = library.store.get(&key).unwrap();
        // This keeps its place in the cache.
        library.store.update(&key, &first, &first.value, None);
        let listing = library.refresh(&liked()).unwrap();
        assert_eq!(listed(&listing), ["n1", "n2", ONE.0]);
    }

    /// YouTube can say for a moment that there are none.
    #[test]
    fn the_first_like_shows_up() {
        let setup = setup();
        let library = &setup.library;
        setup.youtube.set_playlist("LM", &[]);
        assert_eq!(listed(&library.refresh(&liked()).unwrap()), [""; 0]);
        let player = open(&setup.youtube, &setup.folder, PAUSE);
        for (is_liked, expected) in [(true, vec!["n1"]), (false, vec![]), (true, vec!["n1"])] {
            if is_liked {
                player.add_liked_song(&entry("n1", "n1", "A"));
            } else {
                player.remove_liked_song("n1");
            }
            library.reload();
            assert_eq!(library.has_new_like(), is_liked);
            assert_eq!(listed(&library.refresh(&liked()).unwrap()), expected);
            let known = library.peek_recent(LIKED_SONGS).unwrap();
            assert_eq!(listed(&known.unwrap()), expected);
        }
        // After a minute, YouTube has it in its list.
        for (seconds, is_new) in [(30., true), (60., false)] {
            age(&setup.folder, seconds);
            assert_eq!(library.has_new_like(), is_new);
        }
    }

    #[test]
    fn a_like_is_noted_for_a_day() {
        let setup = setup();
        let library = &setup.library;
        library.add_liked_song(&entry("n1", "n1", "A"));
        let liked = library.store.scan("like:")[0].1.time;
        for (hours, notes) in [(2., 1), (24., 1), (24.1, 0)] {
            let known = library.new_likes(liked + hours * 3600.);
            assert_eq!((known.len(), library.store.scan("like:").len()), (0, notes));
        }
    }

    /// Someone likes many songs while a mount changes the list.
    #[test]
    fn many_can_change_the_likes_at_once() {
        let setup = setup();
        setup.youtube.set_playlist("LM", &[ONE]);
        setup.library.refresh(&liked()).unwrap();
        let other = open(&setup.youtube, &setup.folder, PAUSE);
        std::thread::scope(|scope| {
            for (library, name) in [(&setup.library, "x"), (&other, "y")] {
                scope.spawn(move || {
                    for number in 0..50 {
                        let id = format!("{name}{number}");
                        library.add_liked_song(&entry(&id, &id, "A"));
                    }
                });
            }
        });
        setup.library.reload();
        let listing = setup.library.peek(LIKED_SONGS).unwrap();
        assert_eq!(listing.tracks.len(), 101);
    }

    /// The answer of YouTube can be from before that. With thousands of songs it takes a while.
    #[test]
    fn a_like_during_a_fetch_is_kept() {
        let setup = setup();
        let library = &setup.library;
        let player = open(&setup.youtube, &setup.folder, PAUSE);
        setup.youtube.set_playlist("LM", &[ONE, TWO, THREE]);
        library.refresh(&liked()).unwrap();
        library.replace_track(THREE.0, &new_song("b3", "Three"));
        player.reload();
        assert_eq!(player.likes_behind("b3"), ["b3", THREE.0]);
        assert_eq!(player.likes_behind(TWO.0), [TWO.0]);
        let answer = fake_youtube::playlist(&[ONE, TWO, THREE], 3);
        let answers = [format!("WAIT\n{answer}"), answer];
        setup.youtube.set_ytdlp("LM", &answers);
        std::thread::scope(|scope| {
            let fetch = scope.spawn(|| library.current_likes().unwrap());
            eventually("the question", || setup.youtube.calls_about("LM") == 2);
            for id in ["n1", "n2", "n3"] {
                player.add_liked_song(&entry(id, id, "A"));
            }
            for id in ["n1", "n2", ONE.0, THREE.0] {
                player.remove_liked_song(id);
            }
            // Someone changes their mind, and then this is the newest one.
            player.add_liked_song(&entry("n1", "n1", "A"));
            setup.youtube.go_on();
            let mut ids: Vec<_> = fetch.join().unwrap().into_iter().collect();
            ids.sort();
            assert_eq!(ids, [TWO.0, "n1", "n3"]);
        });
        let ids = |library: &Library| listed(&library.peek(LIKED_SONGS).unwrap());
        for library in [library, &player] {
            assert_eq!(ids(library), ["n1", "n3", TWO.0]);
            library.reload();
            assert_eq!(ids(library), ["n1", "n3", TWO.0]);
            assert_eq!(dead_likes(library), []);
        }
        // YouTube needs a moment for its list. This is about no other playlist.
        age(&setup.folder, 30.);
        let listing = library.refresh(&liked()).unwrap();
        assert_eq!(listed(&listing), ids(library));
        assert_eq!(ids(library), ["n1", "n3", TWO.0]);
        setup.youtube.set_playlist("PL1", &[ONE]);
        assert!(library.fetch(&mix()).unwrap().1.contains(ONE.0));
        // After some time, YouTube knows better.
        let notes = || library.store.scan("like:").len();
        assert_eq!(notes(), 5);
        age(&setup.folder, 120.);
        library.refresh(&liked()).unwrap();
        assert_eq!(ids(library), [ONE.0, TWO.0, "b3"]);
        assert_eq!(notes(), 5);
        age(&setup.folder, 2. * DAY);
        library.refresh(&liked()).unwrap();
        assert_eq!(notes(), 0);
    }

    #[test]
    fn a_track_is_found_by_id_and_then_by_name() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.listing(&mix()).unwrap();
        let find = |id: &str, name: &str| {
            let track = setup
                .library
                .find_track(id, &format!("/playlists/Mix/{name}"));
            track.map(|track| track.id)
        };
        assert_eq!(
            find("aaaaaaaaaa2", "Artist - One.m4a").as_deref(),
            Some("aaaaaaaaaa2")
        );
        assert_eq!(
            find("other", "Artist - One.m4a").as_deref(),
            Some("aaaaaaaaaa1")
        );
        assert_eq!(find("other", "Other.m4a"), None);
    }

    #[test]
    fn reload_reads_what_another_process_changed() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.listing(&mix()).unwrap();
        setup.youtube.set_playlist("LM", &[]);
        setup.library.listing(&liked()).unwrap();
        let other = open(&setup.youtube, &setup.folder, PAUSE);
        other.update_tracks("/playlists/Mix", |tracks| tracks.truncate(1));
        other.mark_unavailable("a", "/liked_songs/A.m4a", "gone");
        assert_eq!(
            setup.library.peek("/playlists/Mix").unwrap().tracks.len(),
            2
        );
        setup.library.reload();
        assert_eq!(
            setup.library.peek("/playlists/Mix").unwrap().tracks.len(),
            1
        );
        assert!(setup.library.unavailable("a").is_some());
        assert!(setup.library.peek_recent(LIKED_SONGS).is_none());
    }

    #[test]
    fn tracks_and_folders_with_the_same_name_all_show_up() {
        let tracks = [
            entry("a", "Same", "B"),
            entry("b", "Same [c]", "B"),
            entry("c", "Same", "B"),
            entry("a", "Again", "B"),
        ];
        let tracks = tracks.iter().map(track).collect();
        assert_eq!(
            names(&Listing::new(tracks, 0.0, 0.0)),
            ["B - Same.m4a", "B - Same [c].m4a", "B - Same [c] [c].m4a"]
        );
        let items = [
            ("a", "Same"),
            ("b", "Same [c]"),
            ("c", "Same"),
            ("a", "Again"),
            ("d", ".."),
        ];
        let items = items.map(|(id, title)| LibraryItem {
            id: id.into(),
            title: title.into(),
        });
        let folders = name_folders(Kind::Album, items.to_vec());
        let paths: Vec<_> = folders.iter().map(|folder| folder.path.as_str()).collect();
        assert_eq!(
            paths,
            [
                "/albums/Same",
                "/albums/Same [c]",
                "/albums/Same [c] [c]",
                "/albums/album_d"
            ]
        );
        let nameless = LibraryItem {
            id: "PL1".into(),
            title: String::new(),
        };
        let folders = name_folders(Kind::Playlist, vec![nameless]);
        assert_eq!(folders[0].path, "/playlists/playlist_PL1");
    }

    #[test]
    fn unknown_names_have_a_text() {
        let unknown = Entry {
            id: "a".into(),
            title: Some(String::new()),
            artist: None,
            duration: None,
        };
        assert_eq!(
            track(&unknown).filename,
            "Unknown Artist - Unknown Title.m4a"
        );
    }

    #[test]
    fn sanitize_matches_the_python_version() {
        for (title, name) in [
            (" AC/DC: Live? ", "AC-DC- Live-"),
            ("a//b", "a-b"),
            ("a - / - b", "a - - - b"),
            ("...And Justice...", "And Justice"),
            ("What\\ever*<|>", "What-ever-"),
            ("naïve \"quotes\"", "naïve \"quotes\""),
            ("..", ""),
        ] {
            assert_eq!(sanitize(title), name);
        }
    }

    #[test]
    fn values_skips_what_it_cannot_read() {
        let list = json!([{"videoId": "a", "filename": "A.m4a"}, {"videoId": 5}, null]);
        assert_eq!(values::<Track>(Some(list)).len(), 1);
        assert!(values::<Track>(Some(json!({}))).is_empty());
        assert!(values::<Track>(None).is_empty());
    }

    #[test]
    fn parent_and_name_split_at_the_last_slash() {
        assert_eq!(parent_and_name("/a/b/c.m4a"), ("/a/b", "c.m4a"));
        assert_eq!(parent_and_name("/a"), ("", "a"));
        assert_eq!(parent_and_name("a"), ("", "a"));
    }

    proptest! {
        #[test]
        fn names_are_always_usable(title in any::<String>()) {
            let name = sanitize(&title);
            prop_assert!(!name.contains(['/', '\0']));
            prop_assert!(name != "." && name != "..");
            prop_assert!(!name.contains("--"));
        }

        #[test]
        fn every_track_has_its_own_name(titles in prop::collection::vec("[ab]( \\[[0-3]\\])?", 0..8)) {
            let entries = titles.iter().enumerate();
            let tracks: Vec<_> = entries
                .map(|(index, title)| track(&entry(&index.to_string(), title, "A")))
                .collect();
            let listing = Listing::new(tracks, 0.0, 0.0);
            prop_assert_eq!(listing.tracks.len(), titles.len());
            for (index, track) in listing.tracks.iter().enumerate() {
                prop_assert_eq!(listing.names[&track.filename], index);
            }
            // Saving and loading a list does not change the names.
            let again = Listing::new(listing.tracks.clone(), 0.0, 0.0);
            prop_assert_eq!(again.tracks, listing.tracks);
        }
    }
}
