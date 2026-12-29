//! Keeps MilkDrop or the video of a song running for the window that shows it. Another window can go
//! on with it.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use gpui::{Bounds, Context, Pixels, RenderImage, SharedString, Size, Window, prelude::*, size};
use image::{Frame, ImageBuffer};

use super::show::{self, Artist, Picture, Start, Step, Wish};
use crate::player::settings::Settings;
use crate::sound::Frame as Sound;
use crate::sound::deck::{Deck, State};
use crate::sound::music::Music;
use crate::video::Video;

/// The shortest time between two pictures. Most screens show 60 in a second.
pub const PAUSE: Duration = Duration::from_millis(11);
/// How often a video is asked for a new picture until the window looks whether it still wants one.
/// Slow videos have 12 in a second.
const TRIES: usize = 10;
/// How many videos are looked for at the same time. It takes some seconds, and someone can go
/// through many songs until then.
const SEARCHES: usize = 2;
/// How long the last picture of a song stays in the next one, until that has its own. On Linux, the
/// end of the song before is still heard for more than half of it.
const STAY: Duration = Duration::from_millis(400);
const BROKEN: &str = "The player cannot read this video";
const NONE: &str = "This song has no video";

/// The video of a song.
struct Reel {
    song: String,
    video: Found,
}

enum Found {
    Looking,
    /// Not here while it looks for its next picture.
    Here(Option<Box<Video>>),
    Missing {
        reason: SharedString,
        /// Whether someone knows the reason.
        is_known: bool,
        /// Whether this can be otherwise the next time that the song plays.
        can_change: bool,
    },
}

impl Found {
    fn failed(reason: String) -> Self {
        Self::Missing {
            reason: reason.into(),
            is_known: false,
            can_change: true,
        }
    }
}

/// Looks for the video of a song in its own thread, because that can wait for the network. It goes
/// on when nobody wants the video anymore.
pub struct Search {
    song: String,
    video: JoinHandle<Result<Option<Video>, String>>,
}

impl Search {
    pub fn is_over(&self) -> bool {
        self.video.is_finished()
    }
}

pub struct Film {
    music: Music,
    deck: Arc<Deck>,
    /// Not here before it has started and while it draws.
    artist: Option<Artist>,
    /// The current song, when someone wants to see its video.
    song: Option<String>,
    /// The turn of the deck with that song.
    turn: u64,
    /// Whether someone has just asked for the videos.
    is_asked: bool,
    /// The videos of this song and the next one.
    reels: Vec<Reel>,
    shot: Option<Shot>,
    /// The song whose video the last picture is from. Nothing when MilkDrop goes on.
    shown: Option<String>,
    /// The name of the preset.
    pub preset: &'static str,
    /// Why MilkDrop has no pictures.
    trouble: Option<SharedString>,
    /// What comes with the next picture.
    pub step: Option<Step>,
    /// What the last picture heard.
    sound: Vec<Sound>,
    /// When the last picture was drawn.
    drawn: Instant,
}

impl Film {
    /// Starts MilkDrop, which takes a moment.
    pub fn new(start: Arc<Start>, music: Music, deck: Arc<Deck>, cx: &Context<Self>) -> Self {
        let artist = cx.background_spawn(async move { start() });
        cx.spawn(async move |this, cx| {
            let artist = artist.await;
            this.update(cx, |this, cx| {
                match artist {
                    Ok(artist) => this.artist = Some(artist),
                    Err(error) => this.trouble = Some(format!("{error:#}").into()),
                }
                cx.notify();
            })
        })
        .detach();
        Self {
            music,
            deck,
            artist: None,
            song: None,
            turn: 0,
            is_asked: false,
            reels: Vec::new(),
            shot: None,
            shown: None,
            preset: "",
            trouble: None,
            step: None,
            sound: Vec::new(),
            drawn: cx.background_executor().now(),
        }
    }

    /// Gets the videos of these songs, of which the first one plays now, in this turn of the deck.
    pub fn watch(&mut self, turn: u64, songs: &[String], searches: &mut Vec<Search>) {
        let is_new = std::mem::take(&mut self.is_asked) || self.turn != turn;
        (self.turn, self.song) = (turn, songs.first().cloned());
        self.reels.retain_mut(|reel| {
            let mut stays = songs.contains(&reel.song);
            if is_new
                && let Found::Missing {
                    is_known,
                    can_change,
                    ..
                } = &mut reel.video
            {
                *is_known = false;
                stays &= !*can_change;
            }
            stays
        });
        self.take_found(searches);
        if self.deck.status().state == State::Stopped {
            return;
        }
        if let [now, next] = songs
            && now != next
            && let Some(Found::Here(Some(video))) = self.reel(next)
        {
            // It can have played before.
            video.prepare();
        }
        for song in songs {
            if self.reel(song).is_none() && self.look_for(song, searches) {
                self.reels.push(Reel {
                    song: song.clone(),
                    video: Found::Looking,
                });
            }
        }
    }

    /// Someone wants to see the videos. What failed before is looked for again.
    pub const fn ask(&mut self) {
        self.is_asked = true;
    }

    /// Why the current song has no video, once.
    pub fn reason(&mut self) -> Option<SharedString> {
        let is_stopped = self.deck.status().state == State::Stopped;
        let song = self.song.clone().filter(|_| !is_stopped)?;
        match self.reel(&song)? {
            Found::Missing {
                reason, is_known, ..
            } => (!std::mem::replace(is_known, true)).then(|| reason.clone()),
            Found::Looking | Found::Here(_) => None,
        }
    }

    /// Whether nobody knows yet if the current song has a video.
    #[must_use]
    pub fn is_looking(&self) -> bool {
        matches!(self.current(), None | Some(Found::Looking))
    }

    /// What was found for the current song.
    fn current(&self) -> Option<&Found> {
        let mut reels = self.reels.iter();
        let reel = reels.find(|reel| Some(&reel.song) == self.song.as_ref());
        reel.map(|reel| &reel.video)
    }

    /// Returns whether the video of this song is looked for now.
    fn look_for(&self, song: &str, searches: &mut Vec<Search>) -> bool {
        // Someone can come back to a song before that is over.
        if searches.iter().any(|search| search.song == song) {
            return true;
        }
        let has_place = searches.len() < SEARCHES;
        if has_place {
            let (music, wanted) = (self.music.clone(), song.to_owned());
            searches.push(Search {
                song: song.to_owned(),
                video: std::thread::spawn(move || music.video(&wanted)),
            });
        }
        has_place
    }

    /// Takes the videos that were found since the last time.
    fn take_found(&mut self, searches: &mut Vec<Search>) {
        let found: Vec<_> = searches.extract_if(.., |search| search.is_over()).collect();
        for Search { song, video } in found {
            // Another song can play by now.
            if let Some(reel) = self.reel(&song) {
                *reel = match video.join().unwrap_or_else(|_| Err(BROKEN.into())) {
                    Ok(Some(video)) => Found::Here(Some(Box::new(video))),
                    Ok(None) => Found::Missing {
                        reason: NONE.into(),
                        is_known: false,
                        can_change: false,
                    },
                    Err(reason) => Found::failed(reason),
                };
            }
        }
    }

    fn reel(&mut self, song: &str) -> Option<&mut Found> {
        let mut reels = self.reels.iter_mut();
        reels
            .find(|reel| reel.song == song)
            .map(|reel| &mut reel.video)
    }

    /// Whether this is a video now, and not MilkDrop. That goes on until the first picture is there.
    #[must_use]
    pub fn is_video(&self) -> bool {
        matches!(self.current(), Some(Found::Here(_)))
            && self.shown.is_some()
            && self.deck.status().state != State::Stopped
    }

    /// Why there are no pictures.
    #[must_use]
    pub fn trouble(&self) -> Option<SharedString> {
        self.trouble.clone().filter(|_| !self.is_video())
    }

    /// Shows the next picture of the video, if there is a video now. Until then, the last one of the
    /// same song stays.
    fn play(&mut self, cx: &Context<Self>) {
        let is_stopped = self.deck.status().state == State::Stopped;
        let Some(song) = self.song.clone().filter(|_| !is_stopped) else {
            return;
        };
        let Some(Found::Here(video)) = self.reel(&song) else {
            return;
        };
        let Some(mut video) = video.take() else {
            // The next picture is on its way already.
            return;
        };
        if self.shown.as_ref() != Some(&song) {
            video.forget();
            if self.shown.is_some() {
                self.stop_song_before(cx);
            }
        }
        let (deck, turn) = (Arc::clone(&self.deck), self.turn);
        let executor = cx.background_executor().clone();
        let picture = cx.background_spawn(async move {
            let mut picture = Ok(None);
            for _ in 0..TRIES {
                executor.timer(PAUSE).await;
                let now = executor.now();
                let (current, seconds) = deck.position(now);
                if current != turn {
                    // The next song has begun, and its video comes with the next look at the deck.
                    break;
                }
                picture = video.show(seconds, || executor.now());
                if !matches!(picture, Ok(None)) {
                    break;
                }
            }
            (video, picture)
        });
        cx.spawn(async move |this, cx| {
            let (video, picture) = picture.await;
            this.update(cx, |this, cx| {
                let is_current = this.song.as_ref() == Some(&song);
                // Another song can play by now.
                if let Some(reel) = this.reel(&song) {
                    match picture {
                        Err(reason) => *reel = Found::failed(reason),
                        Ok(picture) => {
                            *reel = Found::Here(Some(video));
                            if !is_current {
                                // The next one begins with its own picture.
                            } else if let Some(picture) = picture {
                                this.put(picture, Some(song));
                            }
                        }
                    }
                }
                cx.notify();
            })
        })
        .detach();
    }

    /// Takes the last picture of another song away soon, unless this one has its own until then.
    fn stop_song_before(&self, cx: &Context<Self>) {
        let pause = cx.background_executor().timer(STAY);
        cx.spawn(async move |this, cx| {
            pause.await;
            this.update(cx, |this, cx| {
                if this.shown != this.song {
                    this.shown = None;
                    cx.notify();
                }
            })
        })
        .detach();
    }

    /// Draws the next picture in the background, for a place with so many pixels. A window asks for
    /// it when it shows the last one, so nothing is drawn while nobody sees the window.
    pub fn draw(
        &mut self,
        place: Size<f32>,
        stay: Option<u16>,
        hidden: BTreeSet<String>,
        cx: &mut Context<Self>,
    ) {
        self.play(cx);
        if self.is_video() {
            // This was not about MilkDrop, which goes on later.
            self.step = None;
            return;
        }
        let Some(mut artist) = self.artist.take() else {
            if self.trouble.is_some() {
                // The last one can be from a video.
                (self.shot, self.shown) = (None, None);
            }
            return;
        };
        let now = cx.background_executor().now();
        let wish = Wish {
            size: (place.width, place.height),
            step: self.step.take(),
            stay: stay.map(|stay| Duration::from_secs(stay.into())),
            hidden,
            sound: self.listen(now),
            now,
        };
        let pause = PAUSE.saturating_sub(now - self.drawn);
        let pause = cx.background_executor().timer(pause);
        let picture = cx.background_spawn(async move {
            pause.await;
            let picture = artist(&wish);
            (artist, picture)
        });
        cx.spawn(async move |this, cx| {
            let (artist, picture) = picture.await;
            this.update(cx, |this, cx| {
                this.drawn = cx.background_executor().now();
                match picture {
                    Ok(picture) => {
                        this.artist = Some(artist);
                        // A video can have come since.
                        if !this.is_video() {
                            this.put(picture, None);
                        }
                    }
                    Err(error) => this.trouble = Some(format!("{error:#}").into()),
                }
                cx.notify();
            })
        })
        .detach();
    }

    /// The sound of this moment, or nothing while there is none.
    fn listen(&mut self, now: Instant) -> Vec<Sound> {
        if self.deck.status().state != State::Playing {
            return Vec::new();
        }
        let sound = self.deck.heard(now);
        // The song waits for the rest of it.
        if sound == self.sound {
            return Vec::new();
        }
        self.sound.clone_from(&sound);
        sound
    }

    /// Shows a picture of MilkDrop, or of the video of a song.
    fn put(&mut self, picture: Picture, song: Option<String>) {
        let Picture {
            width,
            height,
            pixels,
            name,
        } = picture;
        self.preset = name;
        let buffer = ImageBuffer::from_raw(width, height, pixels).unwrap_or_default();
        self.shot = Some(Shot {
            image: Arc::new(RenderImage::new([Frame::new(buffer)])),
            shape: song.is_some().then(|| size(width as f32, height as f32)),
        });
        self.shown = song;
    }

    /// Goes on without this preset, also the next time.
    pub fn hide(&mut self, settings: &mut Settings) {
        if can_hide(self.preset, settings) {
            settings.hidden_presets.insert(self.preset.to_owned());
            self.step = Some(Step::Next);
        }
    }
}

/// Whether another preset is left, and someone has seen this one.
#[must_use]
pub fn can_hide(preset: &str, settings: &Settings) -> bool {
    !preset.is_empty() && show::count(&settings.hidden_presets) > 1
}

/// A picture for a window.
#[derive(Clone)]
pub struct Shot {
    pub image: Arc<RenderImage>,
    /// How many pixels a video has. MilkDrop has the shape of the window.
    shape: Option<Size<f32>>,
}

impl Shot {
    /// Where the picture goes in this place. A video keeps its shape.
    #[must_use]
    pub fn place(&self, place: Bounds<Pixels>) -> Bounds<Pixels> {
        let Some(shape) = self.shape else {
            return place;
        };
        let space = place.size;
        let scale = (space.width / shape.width).min(space.height / shape.height);
        Bounds::centered_at(place.center(), shape.map(|length| scale * length))
    }
}

/// The picture that a window shows.
#[derive(Default)]
pub struct Seen(Option<Shot>);

impl Seen {
    /// Takes the newest picture. The graphics card can forget the one before.
    pub fn update(&mut self, film: Option<&Film>, window: &mut Window) -> Option<Shot> {
        let new = film.and_then(|film| film.shot.clone());
        let id = |shot: &Option<Shot>| shot.as_ref().map(|shot| shot.image.id);
        if id(&new) != id(&self.0)
            && let Some(old) = std::mem::replace(&mut self.0, new)
        {
            // Only fails for images that are not there.
            let _missing = window.drop_image(old.image);
        }
        self.0.clone()
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
impl Film {
    /// Whether something of the current video is on its way.
    pub fn is_reading(&self) -> bool {
        matches!(self.current(), Some(Found::Here(Some(video))) if video.is_reading())
    }

    /// Whether the first picture of the current video waits for its song.
    pub fn is_ready(&self) -> bool {
        matches!(self.current(), Some(Found::Here(Some(video))) if video.is_ready())
    }
}
