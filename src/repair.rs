//! Finds playable replacements for tracks that YouTube no longer has.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use log::{debug, info, warn};
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

use crate::api::{Api, Song};
use crate::library::{DeadLike, Library, NAMELESS, Track, parent_and_name};
use crate::streams::Streams;
use crate::ytdlp::StreamError;

/// The score of the same title. The same artist adds 3 more.
const SAME_TITLE: usize = 5;
const SAME_ARTIST: usize = 3;
const MAX_WORDS: usize = 4;

/// A dead track and the song that can take its place.
#[derive(Clone, Debug, PartialEq)]
pub struct Repair {
    pub old_id: String,
    pub path: String,
    pub old_title: String,
    pub song: Song,
    /// What played instead until now, when that is dead too.
    pub dead_song: Option<String>,
}

/// What to do about the unavailable liked songs.
#[derive(Debug, Default, PartialEq)]
pub struct Plan {
    pub repairs: Vec<Repair>,
    /// Tracks for which two searches found nothing, as ID and path.
    pub dead: Vec<(String, String)>,
    pub checked: usize,
    pub skipped: usize,
    pub failed: usize,
    /// The skipped ones that play again.
    pub alive: Vec<String>,
}

pub struct Repairer {
    api: Arc<Api>,
    library: Arc<Library>,
    streams: Arc<Streams>,
}

impl Repairer {
    pub fn new(api: Arc<Api>, library: Arc<Library>, streams: Arc<Streams>) -> Self {
        Self {
            api,
            library,
            streams,
        }
    }

    /// Looks for replacements of the dead songs among the current likes of the account.
    pub fn plan(&self, likes: &HashSet<String>) -> Plan {
        let mut plan = Plan::default();
        for DeadLike { id, path, song } in self.library.dead_likes() {
            plan.checked += 1;
            if !likes.contains(&id) {
                info!("Skipping {path}: the list from YouTube is not complete");
                plan.skipped += 1;
                continue;
            }
            let searched_before = self.library.has_no_replacement(&id);
            let found = match self.plays(&id) {
                Ok(true) => {
                    plan.skipped += 1;
                    plan.alive.push(id);
                    continue;
                }
                Ok(false) => self.plan_one(&id, &path, song),
                Err(error) => Err(error),
            };
            match found {
                Ok(Some(repair)) => plan.repairs.push(repair),
                Ok(None) if searched_before => plan.dead.push((id, path)),
                Ok(None) => plan.skipped += 1,
                Err(error) => {
                    warn!("Failed to repair {path}: {error:#}");
                    plan.failed += 1;
                }
            }
        }
        // What plays instead of one track is not dead, whatever YouTube said a moment ago.
        let repairs = &plan.repairs;
        let is_new = |id: &str| repairs.iter().any(|repair| repair.song.id == id);
        plan.dead.retain(|(id, _)| !is_new(id));
        plan
    }

    /// Undoes what was changed for a dead track that plays again: YouTube can say for a while
    /// that a video is unavailable.
    pub fn revive(&self, id: &str) {
        info!("{id} plays again");
        let song = self.library.replacement(id);
        let dead = song.filter(|song| self.library.unavailable(&song.id).is_some());
        if let Some(dead) = dead {
            // The folders have that one now, and this one can take its place.
            let song = Song {
                id: id.to_owned(),
                ..dead.clone()
            };
            self.library.replace_track(&dead.id, &song);
        } else {
            self.library.forget(id);
        }
    }

    /// Looks whether a track that was replaced a long time ago plays again.
    fn check_replaced(&self, id: &str) -> Result<()> {
        let plays = self.plays(id);
        if plays.context("Failed to check a replaced track")? {
            self.revive(id);
        } else {
            self.library.keep_replacement(id);
        }
        Ok(())
    }

    /// Checks a dead track, or a replaced one, which has no path. Returns false when YouTube says
    /// nothing about it.
    pub fn check(&self, id: &str, path: Option<&str>) -> bool {
        let checked = match path {
            Some(path) => self.check_again(id, path),
            None => self.check_replaced(id),
        };
        if let Err(error) = &checked {
            warn!("{error:#}");
        }
        checked.is_ok()
    }

    /// Looks once a day whether a dead track plays again, and for a replacement if it does not.
    fn check_again(&self, id: &str, path: &str) -> Result<()> {
        if self.library.has_no_replacement(id) {
            return Ok(());
        }
        let plays = self.plays(id);
        if plays.with_context(|| format!("Failed to check {path}"))? {
            self.revive(id);
        } else {
            self.replace(id, path)?;
        }
        Ok(())
    }

    /// `known` is the song that this library plays already.
    fn plan_one(&self, id: &str, path: &str, known: Option<Song>) -> Result<Option<Repair>> {
        let track = self.library.find_track(id, path);
        let Some((artist, title)) = artist_and_title(track.as_ref(), path) else {
            info!("Skipping {path}: its artist and title are unknown");
            return Ok(None);
        };
        let mut dead_song = None;
        let song = match known {
            Some(song) if self.plays(&song.id)? => Some(song),
            known => {
                dead_song = known.map(|song| song.id);
                self.find_replacement(id, &artist, &title)?
            }
        };
        let Some(song) = song else {
            info!("No replacement found for {path}");
            self.library.mark_no_replacement(id, path);
            return Ok(None);
        };
        Ok(Some(Repair {
            old_id: id.to_owned(),
            path: path.to_owned(),
            old_title: title,
            song,
            dead_song,
        }))
    }

    /// An error means that nobody knows, for example without a network.
    fn plays(&self, id: &str) -> Result<bool> {
        if self.library.unavailable(id).is_some() || self.library.replacement(id).is_some() {
            // This mount can know a stream from before another process found it dead.
            self.streams.forget(id);
        }
        match self.streams.get(id) {
            Ok(_) => Ok(true),
            Err(StreamError::Unavailable(reason)) => {
                debug!("{id} does not play: {reason}");
                Ok(false)
            }
            Err(StreamError::Failed(reason) | StreamError::Here(reason)) => {
                Err(anyhow!("{id}: {reason}"))
            }
        }
    }

    /// The best match that really plays.
    fn find_replacement(&self, old_id: &str, artist: &str, title: &str) -> Result<Option<Song>> {
        if NAMELESS.contains(&title) {
            return Ok(None);
        }
        let songs = self.api.search(&format!("{artist} {title}"))?;
        let mut scored: Vec<_> = songs
            .into_iter()
            .filter(|song| song.id != old_id)
            .map(|song| (score(&song, artist, title), song))
            .filter(|(score, _)| *score >= SAME_TITLE)
            .collect();
        // A stable sort keeps the search's order among equals.
        scored.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
        let mut unknown = None;
        for (_, song) in scored {
            match self.plays(&song.id) {
                Ok(true) => return Ok(Some(song)),
                Ok(false) => {}
                Err(error) => unknown = Some(error),
            }
        }
        unknown.map_or(Ok(None), Err)
    }

    /// Uses a replacement in the local library only.
    pub fn apply_locally(&self, repair: &Repair) {
        for id in repair.dead_song.iter().chain([&repair.old_id]) {
            self.library.replace_track(id, &repair.song);
        }
        info!(
            "Replaced {} with {} for {}",
            repair.old_id, repair.song.id, repair.path
        );
    }

    /// Finds and uses a replacement for a dead track, without changing the YouTube account.
    pub fn repair_track(&self, id: &str, path: &str) -> Option<String> {
        self.replace(id, path).unwrap_or_else(|error| {
            warn!("{error:#}");
            None
        })
    }

    fn replace(&self, id: &str, path: &str) -> Result<Option<String>> {
        // Someone else can have needed it a moment ago.
        if let Some(song) = self.library.replacement(id) {
            return Ok(Some(song.id));
        }
        if self.library.has_no_replacement(id) {
            debug!("Not looking for a replacement of {id} again today");
            return Ok(None);
        }
        let repair = self.plan_one(id, path, None);
        let repair = repair.with_context(|| format!("Failed to repair {path}"))?;
        Ok(repair.map(|repair| {
            self.apply_locally(&repair);
            repair.song.id
        }))
    }

    /// Likes the replacement and removes the like of the dead track.
    pub fn apply_to_account(&self, repair: &Repair) -> Result<()> {
        let new = &repair.song.id;
        self.api.like(new).with_context(|| unchanged(new))?;
        self.take_like_back(&repair.old_id)?;
        self.apply_locally(repair);
        self.library.remove_like(&repair.old_id);
        Ok(())
    }

    pub fn remove_from_account(&self, id: &str, path: &str) -> Result<()> {
        self.take_like_back(id)?;
        self.library.remove_liked_song(id);
        info!("Removed the dead track {path}");
        Ok(())
    }

    fn take_like_back(&self, id: &str) -> Result<()> {
        let result = self.api.remove_like(id);
        result.with_context(|| unchanged(id))
    }
}

/// What to say when the account does not change.
fn unchanged(id: &str) -> String {
    format!("Failed to update the like of {id}")
}

/// From the saved track, or from a file name such as "Artist - Title.m4a".
fn artist_and_title(track: Option<&Track>, path: &str) -> Option<(String, String)> {
    let saved = track.and_then(|track| Some((track.artist.clone()?, track.title.clone()?)));
    let (artist, title) = saved.or_else(|| {
        let name = parent_and_name(path).1;
        let (artist, title) = name.strip_suffix(".m4a")?.split_once(" - ")?;
        Some((artist.to_owned(), title.to_owned()))
    })?;
    (!artist.is_empty() && !title.is_empty()).then_some((artist, title))
}

fn score(song: &Song, artist: &str, title: &str) -> usize {
    let (artist, title) = (normalize(artist), normalize(title));
    let song_artist = normalize(&song.artists.join(" "));
    let song_title = normalize(&song.title);
    let same_artist = !artist.is_empty()
        && !song_artist.is_empty()
        && (song_artist.contains(&artist) || artist.contains(&song_artist));
    let title_score = if !title.is_empty() && title == song_title {
        SAME_TITLE
    } else {
        let shared = long_words(&title)
            .intersection(&long_words(&song_title))
            .count();
        shared.min(MAX_WORDS)
    };
    title_score + if same_artist { SAME_ARTIST } else { 0 }
}

fn long_words(text: &str) -> HashSet<&str> {
    text.split(' ')
        .filter(|word| word.chars().count() >= 4)
        .collect()
}

/// Lowercase letters and digits of any script, without accents, separated by single spaces.
fn normalize(text: &str) -> String {
    let plain: String = text
        .nfkd()
        .filter(|letter| !is_combining_mark(*letter))
        .flat_map(char::to_lowercase)
        .map(|letter| {
            if letter.is_alphanumeric() {
                letter
            } else {
                ' '
            }
        })
        .collect();
    let plain = plain.replace('ß', "ss");
    plain.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::library::{Folder, Kind, LIKED_SONGS};
    use crate::store::Store;
    use crate::store::tests::{DAY, age};
    use crate::ytdlp::YtDlp;
    use fake_youtube::{Answer, YouTube, search};
    use proptest::prelude::*;
    use serde_json::json;
    use std::time::Duration;
    use tempfile::TempDir;

    const DEAD: &str = "aaaaaaaaaa1";
    const PATH: &str = "/liked_songs/Artist - One.m4a";

    struct Setup {
        youtube: YouTube,
        library: Arc<Library>,
        repairer: Repairer,
        folder: TempDir,
    }

    impl Setup {
        fn dead_likes(&self) -> HashSet<String> {
            let likes = self.library.dead_likes().into_iter();
            likes.map(|like| like.id).collect()
        }

        /// A plan for when YouTube lists every like, with what needs no question done.
        fn plan(&self) -> Plan {
            let plan = self.repairer.plan(&self.dead_likes());
            plan.alive.iter().for_each(|id| self.repairer.revive(id));
            plan
        }
    }

    /// Starts with one liked song, "Artist - One", that YouTube no longer has.
    fn setup() -> Setup {
        let youtube = YouTube::new();
        let folder = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&folder.path().join("cache.db")).unwrap());
        let ytdlp = Arc::new(YtDlp::new(youtube.ytdlp(), "brave").unwrap());
        let api = Api::new(&youtube.origin, Arc::clone(&ytdlp), Duration::ZERO);
        let api = Arc::new(api);
        let library = Library::new(store, Arc::clone(&api), Arc::clone(&ytdlp), Duration::ZERO);
        let library = Arc::new(library);
        youtube.set_playlist("LM", &[(DEAD, "One", "Artist", 61)]);
        library.listing(&Folder::liked_songs()).unwrap();
        library.mark_unavailable(DEAD, PATH, "gone");
        let patience = Duration::from_secs(20);
        let streams = Streams::new(ytdlp, Arc::default(), Arc::default(), patience);
        for key in ["like/like", "like/removelike"] {
            youtube.set_answers(key, vec![Answer::Json(json!({}))]);
        }
        Setup {
            youtube,
            repairer: Repairer::new(api, Arc::clone(&library), Arc::new(streams)),
            library,
            folder,
        }
    }

    fn song(title: &str, artists: &[&str]) -> Song {
        Song {
            id: "new".into(),
            title: title.into(),
            artists: artists.iter().map(|&name| name.to_owned()).collect(),
            duration: None,
        }
    }

    fn ids(library: &Library) -> Vec<String> {
        let listing = library.peek(LIKED_SONGS).unwrap();
        listing
            .tracks
            .iter()
            .map(|track| track.id.clone())
            .collect()
    }

    #[test]
    fn the_best_match_that_plays_is_used() {
        let setup = setup();
        let results = search(&[
            (DEAD, "One", "Artist", 61),
            ("other-song", "Something", "Artist", 61),
            ("same-title", "One", "Cover Band", 61),
            ("dead-too", "One", "Artist", 61),
            ("good", "One", "The Artist", 62),
        ]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        for id in [DEAD, "other-song", "same-title", "good"] {
            setup.youtube.set_track(id, "141", b"");
        }
        assert_eq!(
            setup.repairer.repair_track(DEAD, PATH).as_deref(),
            Some("good")
        );
        let body = &setup.youtube.requests("search")[0].body;
        assert_eq!(body["query"], "Artist One");
        assert_eq!(setup.youtube.calls_about(DEAD), 0);
        assert_eq!(setup.youtube.calls_about("same-title"), 0);
        assert_eq!(ids(&setup.library), ["good"]);
        assert!(setup.library.unavailable(DEAD).is_none());
        // Only the local library changed.
        assert!(setup.youtube.requests("like/like").is_empty());
    }

    #[test]
    fn a_vain_search_is_not_repeated_the_same_day() {
        let setup = setup();
        let results = search(&[("other", "Something", "Artist", 61)]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        assert_eq!(setup.repairer.repair_track(DEAD, PATH), None);
        assert_eq!(setup.repairer.repair_track(DEAD, PATH), None);
        assert_eq!(setup.youtube.requests("search").len(), 1);
        assert_eq!(ids(&setup.library), [DEAD]);
    }

    #[test]
    fn a_failed_search_is_repeated() {
        let setup = setup();
        setup
            .youtube
            .set_answers("search", vec![Answer::Error(400, String::new())]);
        assert_eq!(setup.repairer.repair_track(DEAD, PATH), None);
        assert!(!setup.library.has_no_replacement(DEAD));
        let results = search(&[("good", "One", "Artist", 61)]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        // Nobody knows whether this one plays, so it is not "no replacement" either.
        setup.youtube.set_ytdlp(
            "good",
            &["ERROR: Sign in to confirm you’re not a bot".into()],
        );
        assert_eq!(setup.repairer.repair_track(DEAD, PATH), None);
        assert!(!setup.library.has_no_replacement(DEAD));
        let plan = setup.plan();
        assert_eq!((plan.checked, plan.failed, plan.skipped), (1, 1, 0));
        setup.youtube.set_track("good", "141", b"");
        let repaired = setup.repairer.repair_track(DEAD, PATH);
        assert_eq!(repaired.as_deref(), Some("good"));
        assert_eq!(ids(&setup.library), ["good"]);
    }

    #[test]
    fn a_local_repair_can_still_reach_the_account() {
        let setup = setup();
        let find = |id: &str| {
            let results = search(&[(id, "One", "Artist", 61)]);
            setup
                .youtube
                .set_answers("search", vec![Answer::Json(results)]);
        };
        find("good");
        setup.youtube.set_track("good", "141", b"");
        setup.repairer.repair_track(DEAD, PATH).unwrap();
        let plan = setup.plan();
        assert_eq!(plan.checked, 1);
        assert_eq!(plan.repairs[0].old_id, DEAD);
        assert_eq!(plan.repairs[0].song.id, "good");
        assert_eq!(setup.youtube.requests("search").len(), 1);

        // That one is gone by now.
        find("better");
        setup.youtube.set_track("better", "141", b"");
        setup
            .youtube
            .set_ytdlp("good", &["ERROR: Video unavailable".into()]);
        setup.repairer.streams.forget("good");
        let plan = setup.plan();
        assert_eq!(plan.repairs[0].old_id, DEAD);
        assert_eq!(plan.repairs[0].song.id, "better");
        setup.repairer.apply_to_account(&plan.repairs[0]).unwrap();
        assert_eq!(ids(&setup.library), ["better"]);
        assert_eq!(setup.plan(), Plan::default());
        // Everyone who still has the dead track goes on with that one.
        let searches = setup.youtube.requests("search").len();
        let repaired = setup.repairer.repair_track(DEAD, PATH);
        assert_eq!(repaired.as_deref(), Some("better"));
        assert_eq!(setup.youtube.requests("search").len(), searches);
    }

    #[test]
    fn the_account_only_loses_likes_that_it_has() {
        let setup = setup();
        setup.library.replace_track(DEAD, &song("One", &["Artist"]));
        setup.library.mark_unavailable("new", PATH, "gone");
        let nothing = vec![Answer::Json(search(&[]))];
        setup.youtube.set_answers("search", nothing);
        let plan = setup.plan();
        assert_eq!((plan.checked, plan.skipped), (1, 1));
        let plan = setup.plan();
        assert_eq!(plan.dead, [(DEAD.to_owned(), PATH.to_owned())]);
        setup.repairer.remove_from_account(DEAD, PATH).unwrap();
        let requests = setup.youtube.requests("like/removelike");
        assert_eq!(requests[0].body["target"], json!({"videoId": DEAD}));
        assert_eq!(setup.plan(), Plan::default());
    }

    #[test]
    fn a_plan_sorts_the_dead_tracks() {
        let setup = setup();
        let songs = [
            (DEAD, "One", "Artist", 61),
            ("other", "Other", "Artist", 61),
            ("refused", "Song", "Refused", 61),
        ];
        setup.youtube.set_playlist("LM", &songs);
        setup.library.refresh(&Folder::liked_songs()).unwrap();
        setup.library.mark_unavailable("other", "", "gone");
        setup.library.mark_unavailable("refused", "", "gone");
        let good = search(&[("good", "One", "Artist", 61)]);
        let refused = Answer::Error(400, String::new());
        let nothing = Answer::Json(search(&[]));
        let answers = vec![Answer::Json(good.clone()), nothing.clone(), refused];
        setup.youtube.set_answers("search", answers);
        setup.youtube.set_track("good", "141", b"");
        let plan = setup.plan();
        let repair = Repair {
            old_id: DEAD.into(),
            path: PATH.into(),
            old_title: "One".into(),
            song: Song {
                id: "good".into(),
                title: "One".into(),
                artists: vec!["Artist".into()],
                duration: Some(61),
            },
            dead_song: None,
        };
        let expected = Plan {
            repairs: vec![repair],
            dead: Vec::new(),
            checked: 3,
            skipped: 1,
            failed: 1,
            alive: Vec::new(),
        };
        assert_eq!(plan, expected);
        // Nothing changed yet.
        assert_eq!(ids(&setup.library), [DEAD, "other", "refused"]);

        // A track is only given up after a second search.
        setup.youtube.set_answers("search", vec![nothing]);
        let file = |id: &str, name: &str| (id.to_owned(), format!("{LIKED_SONGS}/{name}"));
        let other = file("other", "Artist - Other.m4a");
        let plan = setup.plan();
        assert_eq!((plan.checked, plan.skipped, plan.failed), (3, 2, 0));
        assert_eq!(plan.dead, std::slice::from_ref(&other));
        let plan = setup.plan();
        assert_eq!((plan.checked, plan.skipped, plan.failed), (3, 0, 0));
        let refused = file("refused", "Refused - Song.m4a");
        assert_eq!(plan.dead, [file(DEAD, "Artist - One.m4a"), other, refused]);
    }

    #[test]
    fn a_track_that_plays_again_keeps_its_like() {
        let setup = setup();
        let nothing = vec![Answer::Json(search(&[]))];
        setup.youtube.set_answers("search", nothing);
        assert_eq!(setup.plan().skipped, 1);
        // The second time in vain would remove the like.
        setup.youtube.set_track(DEAD, "141", b"");
        let skipped = Plan {
            checked: 1,
            skipped: 1,
            alive: vec![DEAD.into()],
            ..Plan::default()
        };
        assert_eq!(setup.plan(), skipped);
        assert!(setup.library.unavailable(DEAD).is_none());
        assert_eq!(setup.plan(), Plan::default());
    }

    #[test]
    fn a_like_that_youtube_does_not_list_is_left_alone() {
        let setup = setup();
        setup.library.mark_no_replacement(DEAD, PATH);
        let skipped = Plan {
            checked: 1,
            skipped: 1,
            ..Plan::default()
        };
        assert_eq!(setup.repairer.plan(&HashSet::new()), skipped);
        assert_eq!(setup.youtube.calls_about(DEAD), 0);
    }

    #[test]
    fn a_failed_check_changes_nothing() {
        let setup = setup();
        setup.library.mark_no_replacement(DEAD, PATH);
        setup
            .youtube
            .set_ytdlp(DEAD, &["ERROR: Try again later".into()]);
        let failed = Plan {
            checked: 1,
            failed: 1,
            ..Plan::default()
        };
        assert_eq!(setup.plan(), failed);
        assert!(setup.library.unavailable(DEAD).is_some());
        assert!(setup.youtube.requests("search").is_empty());
    }

    #[test]
    fn a_dead_replacement_gives_way_to_a_track_that_plays_again() {
        let setup = setup();
        let library = &setup.library;
        setup
            .youtube
            .set_playlist("PL1", &[(DEAD, "One", "Artist", 61)]);
        let mix = Folder {
            name: "Mix".into(),
            id: "PL1".into(),
            kind: Kind::Playlist,
            path: "/playlists/Mix".into(),
        };
        setup.youtube.set_library(&[("PL1", "Mix")], &[]);
        library.refresh_folders().unwrap();
        library.listing(&mix).unwrap();
        let replacement = Song {
            id: "new".into(),
            ..song("One", &["B"])
        };
        library.replace_track(DEAD, &replacement);
        let tracks = |path: &str| {
            let tracks = library.peek(path).unwrap().tracks.clone();
            let tracks = tracks.into_iter();
            tracks
                .map(|track| (track.id, track.filename))
                .collect::<Vec<_>>()
        };
        let one = |id: &str| [(id.to_owned(), "Artist - One.m4a".to_owned())];

        // Nothing is wrong with the replacement: it stays until the next refresh.
        setup.youtube.set_track(DEAD, "141", b"");
        assert_eq!(setup.plan().skipped, 1);
        assert_eq!(tracks("/playlists/Mix"), one("new"));
        assert_eq!(library.replacement(DEAD), None);

        library.replace_track(DEAD, &replacement);
        library.refresh(&Folder::liked_songs()).unwrap();
        library.mark_unavailable("new", PATH, "gone");
        assert_eq!(setup.plan().skipped, 1);
        for path in ["/playlists/Mix", "/liked_songs"] {
            assert_eq!(tracks(path), one(DEAD));
            assert!(library.unavailable_in(path).is_empty());
        }
        assert_eq!(library.replacement(DEAD), None);
        assert_eq!(library.dead_likes(), []);
    }

    #[test]
    fn a_plan_can_be_interrupted() {
        let setup = setup();
        setup.youtube.set_track(DEAD, "141", b"");
        let plan = setup.repairer.plan(&setup.dead_likes());
        assert_eq!(plan.alive, [DEAD]);
        // The next one must find it again.
        assert_eq!(setup.repairer.plan(&setup.dead_likes()), plan);
    }

    #[test]
    fn a_repair_leaves_a_track_alone_that_plays_again() {
        let setup = setup();
        let library = &setup.library;
        let songs = [(DEAD, "One", "Artist", 61), ("two", "Two", "Artist", 62)];
        setup.youtube.set_playlist("LM", &songs);
        library.refresh(&Folder::liked_songs()).unwrap();
        // One video played instead of both, and died.
        let replacement = song("One", &["Artist"]);
        library.replace_track(DEAD, &replacement);
        library.replace_track("two", &replacement);
        library.mark_unavailable("new", PATH, "gone");
        setup.youtube.set_track(DEAD, "141", b"");
        setup.youtube.set_track("other", "141", b"");
        let results = search(&[("other", "One", "Artist", 61)]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        let plan = setup.plan();
        assert_eq!(plan.alive, [DEAD]);
        assert_eq!(plan.repairs.len(), 1);
        assert_eq!(plan.repairs[0].dead_song.as_deref(), Some("new"));
        setup.repairer.apply_to_account(&plan.repairs[0]).unwrap();
        assert_eq!(library.replacement(DEAD), None);
        for id in ["two", "new"] {
            assert_eq!(library.replacement(id).unwrap().id, "other");
        }
        library.refresh(&Folder::liked_songs()).unwrap();
        assert_eq!(ids(library), [DEAD, "other"]);
    }

    #[test]
    fn a_track_whose_name_is_gone_is_not_searched() {
        let setup = setup();
        let track = [(DEAD, "[Deleted video]", "", 61)];
        setup.youtube.set_playlist("LM", &track);
        setup.library.remove_liked_song(DEAD);
        // Someone likes it again later.
        age(&setup.folder, 120.0);
        setup.library.refresh(&Folder::liked_songs()).unwrap();
        assert_eq!(setup.plan().skipped, 1);
        // Nothing can be found the second time either.
        let path = "/liked_songs/Unknown Artist - [Deleted video].m4a";
        assert_eq!(setup.plan().dead, [(DEAD.to_owned(), path.to_owned())]);
        assert!(setup.youtube.requests("search").is_empty());
    }

    #[test]
    fn a_plan_never_removes_a_like_that_it_adds() {
        let setup = setup();
        let songs = [("both", "One", "Artist", 61), (DEAD, "One", "Artist", 61)];
        setup.youtube.set_playlist("LM", &songs);
        setup.library.refresh(&Folder::liked_songs()).unwrap();
        setup.library.mark_unavailable("both", PATH, "gone");
        setup.library.mark_no_replacement("both", PATH);
        // YouTube changes its mind between two questions.
        let results = search(&[("both", "One", "Artist", 61)]);
        setup
            .youtube
            .set_answers("search", vec![Answer::Json(results)]);
        let dead = "ERROR: Video unavailable".to_owned();
        let plays = setup.youtube.stream("both", "141");
        setup.youtube.set_ytdlp("both", &[dead, plays]);
        let plan = setup.plan();
        assert_eq!(plan.checked, 2);
        assert_eq!(plan.repairs[0].song.id, "both");
        assert_eq!(plan.dead, []);
    }

    #[test]
    fn a_replaced_track_can_play_again() {
        let setup = setup();
        let library = &setup.library;
        library.replace_track(DEAD, &song("One", &["Artist"]));
        let old = || {
            age(&setup.folder, 31.0 * DAY);
            library.reload();
            assert_eq!(library.old_replacements(), [DEAD]);
        };
        old();
        setup
            .youtube
            .set_ytdlp(DEAD, &["ERROR: Try again later".into()]);
        assert!(setup.repairer.check_replaced(DEAD).is_err());
        assert_eq!(library.old_replacements(), [DEAD]);
        setup
            .youtube
            .set_ytdlp(DEAD, &["ERROR: Video unavailable".into()]);
        setup.repairer.check_replaced(DEAD).unwrap();
        assert!(library.old_replacements().is_empty());
        assert!(library.replacement(DEAD).is_some());
        old();
        setup.youtube.set_track(DEAD, "141", b"");
        setup.repairer.check_replaced(DEAD).unwrap();
        assert_eq!(library.replacement(DEAD), None);
    }

    #[test]
    fn a_stream_from_before_a_track_died_proves_nothing() {
        // Another process finds a dead track while this one still knows its stream.
        let setup = setup();
        let library = &setup.library;
        let play_and_die = || {
            setup.youtube.set_track(DEAD, "141", b"");
            assert!(setup.repairer.streams.get(DEAD).is_ok());
            setup
                .youtube
                .set_ytdlp(DEAD, &["ERROR: Video unavailable".into()]);
        };
        let nothing = vec![Answer::Json(search(&[]))];
        setup.youtube.set_answers("search", nothing);
        play_and_die();
        setup.repairer.check_again(DEAD, PATH).unwrap();
        assert!(library.unavailable(DEAD).is_some());
        library.replace_track(DEAD, &song("One", &["Artist"]));
        play_and_die();
        setup.repairer.check_replaced(DEAD).unwrap();
        assert!(library.replacement(DEAD).is_some());
        // Nor does it make that track the replacement of another one.
        play_and_die();
        let found = vec![Answer::Json(search(&[(DEAD, "One", "Artist", 61)]))];
        setup.youtube.set_answers("search", found);
        assert_eq!(setup.repairer.repair_track("other", PATH), None);
        assert!(library.replacement(DEAD).is_some());
    }

    #[test]
    fn dead_tracks_are_checked_once_a_day() {
        let setup = setup();
        let nothing = vec![Answer::Json(search(&[]))];
        setup.youtube.set_answers("search", nothing);
        let searches = || setup.youtube.requests("search").len();
        setup
            .youtube
            .set_ytdlp(DEAD, &["ERROR: Try again later".into()]);
        assert!(setup.repairer.check_again(DEAD, PATH).is_err());
        assert_eq!((setup.youtube.calls_about(DEAD), searches()), (1, 0));
        assert!(setup.library.unavailable(DEAD).is_some());
        setup
            .youtube
            .set_ytdlp(DEAD, &["ERROR: Video unavailable".into()]);
        setup.repairer.check_again(DEAD, PATH).unwrap();
        assert_eq!((setup.youtube.calls_about(DEAD), searches()), (2, 1));
        setup.repairer.check_again(DEAD, PATH).unwrap();
        assert_eq!((setup.youtube.calls_about(DEAD), searches()), (2, 1));

        setup.library.forget(DEAD);
        setup.library.mark_unavailable(DEAD, PATH, "gone");
        setup.youtube.set_track(DEAD, "141", b"");
        setup.repairer.check_again(DEAD, PATH).unwrap();
        assert!(setup.library.unavailable(DEAD).is_none());
        assert_eq!(searches(), 1);
    }

    #[test]
    fn a_track_without_a_name_cannot_be_searched() {
        let setup = setup();
        let path = "/playlists/Mix/Nameless.m4a";
        assert_eq!(setup.repairer.repair_track("other", path), None);
        assert!(setup.youtube.requests("search").is_empty());
    }

    #[test]
    fn a_repair_moves_the_like() {
        let setup = setup();
        let repair = Repair {
            old_id: DEAD.into(),
            path: PATH.into(),
            old_title: "One".into(),
            song: song("One", &["Artist"]),
            dead_song: None,
        };
        setup.repairer.apply_to_account(&repair).unwrap();
        let target = |key: &str| {
            let requests = setup.youtube.requests(key);
            let targets = requests
                .iter()
                .map(|request| request.body["target"].clone());
            targets.collect::<Vec<_>>()
        };
        assert_eq!(target("like/like"), [json!({"videoId": "new"})]);
        assert_eq!(target("like/removelike"), [json!({"videoId": DEAD})]);
        assert_eq!(ids(&setup.library), ["new"]);
    }

    #[test]
    fn a_failed_account_change_leaves_the_library_alone() {
        let setup = setup();
        let refused = vec![Answer::Error(400, String::new())];
        setup.youtube.set_answers("like/like", refused.clone());
        let repair = Repair {
            old_id: DEAD.into(),
            path: PATH.into(),
            old_title: "One".into(),
            song: song("One", &["Artist"]),
            dead_song: None,
        };
        let failed = |result: Result<()>, id: &str| {
            let error = format!("{:#}", result.unwrap_err());
            let expected = format!("Failed to update the like of {id}: HTTP 400");
            assert!(error.starts_with(&expected), "{error}");
        };
        failed(setup.repairer.apply_to_account(&repair), &repair.song.id);
        // The old like stays as long as there is no new one.
        assert!(setup.youtube.requests("like/removelike").is_empty());
        setup.youtube.set_answers("like/removelike", refused);
        failed(setup.repairer.remove_from_account(DEAD, PATH), DEAD);
        assert_eq!(ids(&setup.library), [DEAD]);
    }

    #[test]
    fn a_dead_track_loses_its_like() {
        let setup = setup();
        setup.repairer.remove_from_account(DEAD, PATH).unwrap();
        let requests = setup.youtube.requests("like/removelike");
        assert_eq!(requests[0].body["target"], json!({"videoId": DEAD}));
        assert!(ids_or_none(&setup.library).is_empty());
    }

    fn ids_or_none(library: &Library) -> Vec<String> {
        library
            .peek(LIKED_SONGS)
            .map_or_else(Vec::new, |_| ids(library))
    }

    #[test]
    fn artist_and_title_come_from_the_track_or_the_name() {
        let track = |artist: Option<&str>, title: &str| Track {
            id: "a".into(),
            filename: "x".into(),
            title: Some(title.into()),
            artist: artist.map(str::to_owned),
            duration_seconds: None,
        };
        let read = |track: Option<Track>, path: &str| artist_and_title(track.as_ref(), path);
        let pair = |artist: &str, title: &str| Some((artist.to_owned(), title.to_owned()));
        let path = "/liked_songs/A - B - C.m4a";
        assert_eq!(read(Some(track(Some("X"), "Y")), path), pair("X", "Y"));
        assert_eq!(read(Some(track(None, "Y")), path), pair("A", "B - C"));
        assert_eq!(read(None, path), pair("A", "B - C"));
        assert_eq!(read(Some(track(Some(""), "Y")), path), None);
        assert_eq!(read(Some(track(Some("X"), "")), path), None);
        assert_eq!(read(None, "/liked_songs/A - B.mp3"), None);
        assert_eq!(read(None, "/liked_songs/AB.m4a"), None);
    }

    #[test]
    fn scores_match_the_python_version() {
        let check = |artists: &[&str], song_title: &str, artist: &str, title: &str| {
            score(&song(song_title, artists), artist, title)
        };
        assert_eq!(check(&["Artist"], "One", "Artist", "One"), 8);
        assert_eq!(check(&["Other"], "One", "Artist", "One"), 5);
        assert_eq!(check(&["The Artist", "B"], "Two", "artist", "One"), 3);
        assert_eq!(check(&["Artist"], "Two", "The Artist", "One"), 3);
        assert_eq!(check(&[], "One", "Artist", "One"), 5);
        assert_eq!(check(&["Artist"], "One", "", "One"), 5);
        assert_eq!(check(&["Other"], "", "Artist", ""), 0);
        assert_eq!(
            check(
                &["Other"],
                "Long words here",
                "Artist",
                "Words that are here"
            ),
            2
        );
        assert_eq!(check(&["Other"], "The one two", "Artist", "The two one"), 0);
        let (five, more) = (
            "alpha beta gamma delta five",
            "alpha beta gamma delta five more",
        );
        assert_eq!(check(&["Other"], five, "Artist", more), 4);
        // Python dropped every letter outside a to z.
        assert_eq!(check(&["Кино"], "Группа крови", "КИНО", "группа крови"), 8);
    }

    #[test]
    fn normalize_ignores_case_accents_and_punctuation() {
        assert_eq!(
            normalize("  Beyoncé — Déjà-Vu! (Remix) "),
            "beyonce deja vu remix"
        );
        assert_eq!(normalize("Straße"), "strasse");
        assert_eq!(normalize("ＦＵＬＬ"), "full");
        assert_eq!(normalize("!?"), "");
    }

    proptest! {
        #[test]
        fn normalize_is_stable(text in any::<String>()) {
            let once = normalize(&text);
            prop_assert_eq!(normalize(&once), once);
        }

        #[test]
        fn a_score_never_exceeds_a_perfect_match(title in ".*", artist in ".*", other in ".*") {
            let score = score(&song(&other, &[&artist]), &artist, &title);
            prop_assert!(score <= SAME_TITLE + SAME_ARTIST);
        }
    }
}
