//! The library: which folders exist, which tracks they hold, and which tracks are gone.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Result, anyhow, bail};
use log::{info, warn};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::api::{Api, LibraryItem, Song, join_artists, without_topic};
use crate::store::{MAX_AGE_SECONDS, Store};
use crate::util::{lock, system_time, unix_now};
use crate::ytdlp::{self, Playlist, YtDlp, is_partial};

pub const PLAYLISTS: &str = "/playlists";
pub const ALBUMS: &str = "/albums";
pub const LIKED_SONGS: &str = "/liked_songs";

const REGISTRY_KEY: &str = "playlist_registry_entries";
/// The podcast playlist. Its episodes are not songs.
const PODCASTS_ID: &str = "SE";
const NO_REPLACEMENT_SECONDS: f64 = 24.0 * 3600.0;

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
    /// When the tracks were fetched, in seconds since 1970.
    time: f64,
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

/// A dead track that this library plays as another song. YouTube goes on listing the dead one
/// until the account changes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Replaced {
    #[serde(rename = "videoId")]
    pub id: String,
    pub path: String,
    pub song: Song,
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
}

pub struct Library {
    store: Arc<Store>,
    api: Arc<Api>,
    ytdlp: Arc<YtDlp>,
    /// How long an empty or failed folder is not fetched again.
    pause: Duration,
    state: Mutex<State>,
    fetched: Condvar,
}

impl Listing {
    /// Gives every track its own name: one that is taken gets the video ID added. `time` is
    /// when the tracks were fetched.
    pub fn new(tracks: Vec<Track>, time: f64) -> Self {
        let mut listing = Self {
            tracks: Vec::with_capacity(tracks.len()),
            names: HashMap::with_capacity(tracks.len()),
            time,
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
        unix_now() - self.time < MAX_AGE_SECONDS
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
        };
        library.reload();
        library
    }

    /// Reads the saved folders. Returns false when none were ever fetched.
    pub fn load_saved(&self) -> bool {
        let folders = self.saved_folders();
        if folders.iter().all(|folder| folder.kind == Kind::LikedSongs) {
            return false;
        }
        info!("Loaded {} saved folders", folders.len());
        self.set_folders(folders);
        true
    }

    fn saved_folders(&self) -> Vec<Folder> {
        let saved = self.store.get(REGISTRY_KEY);
        values(saved.map(|saved| saved.value))
    }

    fn set_folders(&self, folders: Vec<Folder>) {
        let mut state = lock(&self.state);
        state.by_path = folders
            .iter()
            .enumerate()
            .map(|(index, folder)| (folder.path.clone(), index))
            .collect();
        state.folders = folders;
    }

    /// Fetches the lists of playlists and albums.
    pub fn refresh_folders(&self) -> Result<()> {
        let known = self.folders();
        let mut folders = self.fetch_folders()?;
        // YouTube sometimes sends a part of the library, so a big loss must show up twice.
        if lost_too_many(&known, &folders) && self.fetch_folders()? != folders {
            warn!(
                "YouTube Music returned {} folders and {} are saved; keeping the saved ones",
                folders.len(),
                known.len()
            );
            folders.clone_from(&known);
        }
        self.store.set(REGISTRY_KEY, &folders);
        info!("The library has {} folders", folders.len());
        // Tracks are saved by path, and another folder can have had this one until now. The
        // Python version could even give one path to two folders.
        let is_new = |folder: &&Folder| {
            let earlier = known.iter().filter(|known| known.path == folder.path);
            !earlier.map(|known| &known.id).eq([&folder.id])
        };
        let new = folders.iter().filter(is_new);
        let new: Vec<_> = new.map(|folder| folder.path.clone()).collect();
        self.set_folders(folders);
        for path in new {
            self.store.delete(&tracks_key(&path));
            lock(&self.state).listings.remove(&path);
        }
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
        if let Some(listing) = known.filter(|listing| listing.is_current()) {
            return Some(listing);
        }
        let saved = self.store.get(&tracks_key(path))?;
        let tracks: Vec<Track> = values(Some(saved.value));
        if tracks.is_empty() {
            return None;
        }
        let listing = Arc::new(Listing::new(tracks, saved.time));
        self.remember(path, &listing);
        Some(listing)
    }

    fn remember(&self, path: &str, listing: &Arc<Listing>) {
        lock(&self.state)
            .listings
            .insert(path.to_owned(), Arc::clone(listing));
    }

    /// Like [`Self::peek`], and also answers for a folder that was just empty or failed.
    pub fn peek_recent(&self, path: &str) -> Option<Result<Arc<Listing>>> {
        if let Some(listing) = self.peek(path) {
            return Some(Ok(listing));
        }
        let state = lock(&self.state);
        let pause = state.paused.get(path)?;
        (pause.since.elapsed() < self.pause)
            .then(|| pause.outcome.clone().map_err(|error| anyhow!(error)))
    }

    /// The tracks of a folder, fetched if they are not known.
    pub fn listing(&self, folder: &Folder) -> Result<Arc<Listing>> {
        self.one_at_a_time(folder, || {
            self.peek_recent(&folder.path)
                .unwrap_or_else(|| self.fetch(folder))
        })
    }

    /// Fetches a folder even if its tracks are known.
    pub fn refresh(&self, folder: &Folder) -> Result<Arc<Listing>> {
        self.one_at_a_time(folder, || self.fetch(folder))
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

    fn fetch(&self, folder: &Folder) -> Result<Arc<Listing>> {
        info!("Fetching {}", folder.path);
        let result = match folder.kind {
            Kind::Album => self.api.album(&folder.id),
            Kind::Playlist | Kind::LikedSongs => self.ytdlp.playlist(&folder.id),
        };
        let playlist = match result {
            Ok(playlist) => playlist,
            Err(error) => {
                warn!("Failed to fetch {}: {error:#}", folder.path);
                self.hold(folder, Err(format!("{error:#}")));
                return Err(error);
            }
        };
        let known = self.peek(&folder.path).unwrap_or_default();
        let Some(tracks) = merge(&playlist, &known.tracks) else {
            warn!(
                "{} returned {} tracks; keeping {} known ones",
                folder.path,
                playlist.entries.len(),
                known.tracks.len()
            );
            self.hold(folder, Ok(Arc::clone(&known)));
            return Ok(known);
        };
        if self
            .folder(&folder.path)
            .is_some_and(|now| now.id != folder.id)
        {
            bail!("{} is another folder now", folder.path);
        }
        let listing = self.save(&folder.path, self.with_replacements(tracks));
        info!("{} has {} tracks", folder.path, listing.tracks.len());
        Ok(listing)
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

    fn hold(&self, folder: &Folder, outcome: Result<Arc<Listing>, String>) {
        let pause = Pause {
            since: Instant::now(),
            outcome,
        };
        lock(&self.state).paused.insert(folder.path.clone(), pause);
    }

    fn save(&self, path: &str, tracks: Vec<Track>) -> Arc<Listing> {
        let listing = Arc::new(Listing::new(tracks, unix_now()));
        self.store.set(&tracks_key(path), &listing.tracks);
        self.remember(path, &listing);
        listing
    }

    /// Forgets what was read from the database, after another process changed it.
    pub fn reload(&self) {
        let unavailable: Vec<Unavailable> = self.saved_marks("unavailable:");
        let replaced: Vec<Replaced> = self.saved_marks("replaced:");
        let mut state = lock(&self.state);
        state.listings.clear();
        state.paused.clear();
        state.unavailable = unavailable
            .into_iter()
            .map(|track| (track.id.clone(), track))
            .collect();
        state.replaced = replaced
            .into_iter()
            .map(|track| (track.id.clone(), track))
            .collect();
    }

    fn saved_marks<T: DeserializeOwned>(&self, prefix: &str) -> Vec<T> {
        let rows = self.store.scan(prefix).into_iter();
        values(Some(rows.map(|(_, value)| value).collect()))
    }

    pub fn unavailable(&self, id: &str) -> Option<Unavailable> {
        lock(&self.state).unavailable.get(id).cloned()
    }

    /// Unavailable tracks among the liked songs.
    pub fn unavailable_liked_songs(&self) -> Vec<Unavailable> {
        let state = lock(&self.state);
        let mut tracks: Vec<_> = state.unavailable.values().cloned().collect();
        tracks.retain(|track| {
            let path = track.path.as_deref();
            path.is_some_and(|path| parent_and_name(path).0 == LIKED_SONGS)
        });
        tracks.sort_by(|a, b| a.path.cmp(&b.path));
        tracks
    }

    /// Liked songs that only this library plays as another song.
    pub fn replaced_liked_songs(&self) -> Vec<Replaced> {
        let state = lock(&self.state);
        let mut tracks: Vec<_> = state.replaced.values().cloned().collect();
        tracks.retain(|track| parent_and_name(&track.path).0 == LIKED_SONGS);
        tracks.sort_by(|a, b| a.path.cmp(&b.path));
        tracks
    }

    /// Hides a track that YouTube no longer plays.
    pub fn mark_unavailable(&self, id: &str, path: &str, reason: &str) {
        let track = Unavailable {
            id: id.to_owned(),
            path: Some(path.to_owned()),
            reason: Some(reason.to_owned()),
        };
        self.store.set(&unavailable_key(id), &track);
        lock(&self.state).unavailable.insert(id.to_owned(), track);
    }

    /// Forgets that a track was dead.
    pub fn forget(&self, id: &str) {
        for key in [unavailable_key, no_replacement_key, replaced_key] {
            self.store.delete(&key(id));
        }
        let mut state = lock(&self.state);
        state.unavailable.remove(id);
        state.replaced.remove(id);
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
            .is_some_and(|saved| unix_now() - saved.time <= NO_REPLACEMENT_SECONDS)
    }

    /// The track saved for a path, found by ID or by name.
    pub fn find_track(&self, id: &str, path: &str) -> Option<Track> {
        let (parent, name) = parent_and_name(path);
        let listing = self.peek(parent)?;
        let same_id = listing.tracks.iter().find(|track| track.id == id);
        same_id.or_else(|| listing.track(name)).cloned()
    }

    /// Plays another song for a dead track in every folder, now and after they are refreshed.
    pub fn replace_track(&self, old_id: &str, path: &str, song: &Song) {
        // What dies can be a replacement itself. YouTube only knows the track before that one.
        let mut replaced: Vec<_> = lock(&self.state).replaced.values().cloned().collect();
        replaced.retain(|track| track.song.id == old_id);
        if replaced.is_empty() {
            replaced.push(Replaced {
                id: old_id.to_owned(),
                path: path.to_owned(),
                song: song.clone(),
            });
        }
        self.forget(old_id);
        for mut track in replaced {
            track.song = song.clone();
            self.store.set(&replaced_key(&track.id), &track);
            lock(&self.state).replaced.insert(track.id.clone(), track);
        }
        // It plays, whatever was said about it earlier.
        self.forget(&song.id);

        let (parent, name) = parent_and_name(path);
        let folders = self.folders().into_iter().map(|folder| folder.path);
        let mut paths: HashSet<_> = folders.collect();
        paths.insert(parent.to_owned());
        for folder in paths {
            self.change_tracks(&folder, |tracks| {
                for track in tracks {
                    let is_file = folder == parent && track.filename == name;
                    if is_file || track.id == old_id {
                        track.play(song);
                    }
                }
            });
        }
    }

    /// Removes a dead track from a folder.
    pub fn remove_track(&self, id: &str, path: &str) {
        let (parent, _) = parent_and_name(path);
        self.change_tracks(parent, |tracks| tracks.retain(|track| track.id != id));
        self.forget(id);
    }

    fn change_tracks(&self, path: &str, change: impl FnOnce(&mut Vec<Track>)) {
        if let Some(listing) = self.peek(path) {
            let mut tracks = listing.tracks.clone();
            change(&mut tracks);
            if tracks != listing.tracks {
                let _listing = self.save(path, tracks);
            }
        }
    }
}

pub fn parent_and_name(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

fn tracks_key(path: &str) -> String {
    format!("{path}_processed")
}

fn unavailable_key(id: &str) -> String {
    format!("unavailable:{id}")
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

fn track(entry: &ytdlp::Entry) -> Track {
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

    fn mix() -> Folder {
        folder(Kind::Playlist, "PL1", "/playlists/Mix")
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

    fn entry(id: &str, title: &str, artist: &str) -> ytdlp::Entry {
        ytdlp::Entry {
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
        assert_eq!(refresh(vec![page(4)]), (4, 1));
        assert_eq!(refresh(vec![page(2), page(2)]), (2, 2));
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
        let listing = |time| Listing::new(Vec::new(), time);
        assert!(listing(unix_now() - MAX_AGE_SECONDS + 60.0).is_current());
        assert!(!listing(unix_now() - MAX_AGE_SECONDS - 1.0).is_current());
        let setup = setup();
        let old = Arc::new(Listing::new(vec![track(&entry("a", "A", "B"))], 0.0));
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
            let tracks = Listing::new(merge(&fetched, &known)?, 0.0).tracks;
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
        setup
            .library
            .mark_unavailable("a2", "/playlists/Mix/Artist - Two.m4a", "gone");
        setup
            .library
            .mark_unavailable("a0", "/liked_songs/Artist - Zero.m4a", "gone");
        for library in [&setup.library, &open(&setup.youtube, &setup.folder, PAUSE)] {
            let track = library.unavailable("a1").unwrap();
            assert_eq!(track.path.as_deref(), Some(path));
            assert_eq!(track.reason.as_deref(), Some("gone"));
            let liked = library.unavailable_liked_songs().into_iter();
            assert_eq!(
                liked.map(|track| track.id).collect::<Vec<_>>(),
                ["a1", "a0"]
            );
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
        let database = setup.folder.path().join("cache.db");
        let database = rusqlite::Connection::open(database).unwrap();
        let age = |seconds: f64| {
            let time = unix_now() - seconds;
            let changed = database.execute(
                "UPDATE cache_entries SET entry = json_set(entry, '$.time', ?1)",
                [time],
            );
            assert_eq!(changed, Ok(1));
            setup.library.has_no_replacement("a1")
        };
        assert!(age(NO_REPLACEMENT_SECONDS - 60.0));
        assert!(!age(NO_REPLACEMENT_SECONDS + 1.0));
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
        setup.library.listing(&mix()).unwrap();
        let path = "/playlists/Mix/Artist - One.m4a";
        setup.library.mark_unavailable("aaaaaaaaaa1", path, "gone");
        setup.library.mark_no_replacement("aaaaaaaaaa1", path);
        let new = song("new1", &["B - Topic", "C"], None);
        setup.library.replace_track("aaaaaaaaaa1", path, &new);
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
        // By name, when the ID in the list is another one.
        let newer = song("new2", &["C"], Some(9));
        library.replace_track("aaaaaaaaaa1", path, &newer);
        let listing = library.peek("/playlists/Mix").unwrap();
        assert_eq!(listing.tracks[0].id, "new2");
        assert_eq!(listing.tracks[0].duration_seconds, Some(9));
        assert_eq!(listing.tracks[1].id, "aaaaaaaaaa2");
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
        let path = "/liked_songs/Artist - One.m4a";
        library.replace_track("aaaaaaaaaa1", path, &song("new1", &["B"], None));
        // The first one died as well.
        library.replace_track("new1", path, &song("new2", &["C"], None));
        library.replace_track(
            "other",
            "/playlists/Mix/Other.m4a",
            &song("new3", &["D"], None),
        );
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
        let replaced = || {
            let tracks = library.replaced_liked_songs().into_iter();
            tracks
                .map(|track| (track.id, track.song.id))
                .collect::<Vec<_>>()
        };
        let pair = |old: &str, new: &str| (old.to_owned(), new.to_owned());
        assert_eq!(replaced(), [pair("aaaaaaaaaa1", "new2")]);

        // The first one plays again.
        library.replace_track("new2", path, &song("aaaaaaaaaa1", &["Artist"], None));
        assert_eq!(
            first(library, "/liked_songs").as_deref(),
            Some("aaaaaaaaaa1")
        );
        assert_eq!(replaced(), []);
        let listing = library.refresh(&mix()).unwrap();
        assert_eq!(listing.tracks[0].id, "aaaaaaaaaa1");

        let two = "/liked_songs/Artist - Two.m4a";
        library.replace_track("aaaaaaaaaa2", two, &song("new4", &["D"], None));
        assert_eq!(replaced(), [pair("aaaaaaaaaa2", "new4")]);
        library.forget("aaaaaaaaaa2");
        assert_eq!(replaced(), []);
        let library = open(&setup.youtube, &setup.folder, PAUSE);
        assert_eq!(library.replaced_liked_songs().len(), 0);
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
        library.set_folders(vec![
            liked(),
            hits("PL2"),
            hits("PL1"),
            folder(Kind::Playlist, "PL3", "/playlists/Other"),
        ]);
        library.refresh_folders().unwrap();
        assert!(library.peek("/playlists/Hits").is_none());

        // A fetch that ends after the change is about the wrong folder.
        let error = library.refresh(&hits("PL1")).unwrap_err();
        assert_eq!(error.to_string(), "/playlists/Hits is another folder now");
        assert!(library.peek("/playlists/Hits").is_none());
    }

    #[test]
    fn a_dead_track_can_be_removed() {
        let setup = setup();
        setup.youtube.set_playlist("PL1", &[ONE, TWO]);
        setup.library.listing(&mix()).unwrap();
        let path = "/playlists/Mix/Artist - One.m4a";
        setup.library.mark_unavailable("aaaaaaaaaa1", path, "gone");
        setup.library.remove_track("aaaaaaaaaa1", path);
        let listing = setup.library.peek("/playlists/Mix").unwrap();
        assert_eq!(names(&listing), ["Artist - Two.m4a"]);
        assert!(setup.library.unavailable("aaaaaaaaaa1").is_none());
        // A list without tracks is as good as none.
        setup.library.remove_track("aaaaaaaaaa2", path);
        setup.library.reload();
        assert!(setup.library.peek("/playlists/Mix").is_none());
        // Nothing to change where nothing is known.
        setup
            .library
            .remove_track("aaaaaaaaaa1", "/playlists/Other/A.m4a");
        assert!(setup.library.peek("/playlists/Other").is_none());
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
        other.remove_track("aaaaaaaaaa1", "/playlists/Mix/Artist - One.m4a");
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
            names(&Listing::new(tracks, 0.0)),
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
        let unknown = ytdlp::Entry {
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
            let listing = Listing::new(tracks, 0.0);
            prop_assert_eq!(listing.tracks.len(), titles.len());
            for (index, track) in listing.tracks.iter().enumerate() {
                prop_assert_eq!(listing.names[&track.filename], index);
            }
            // Saving and loading a list does not change the names.
            let again = Listing::new(listing.tracks.clone(), 0.0);
            prop_assert_eq!(again.tracks, listing.tracks);
        }
    }
}
