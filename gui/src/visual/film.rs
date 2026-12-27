//! Keeps MilkDrop running for the window that shows it. Another window can go on with it.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use gpui::{Context, RenderImage, SharedString, Size, Window, prelude::*};
use image::{Frame, ImageBuffer};

use super::show::{self, Artist, Picture, Start, Step, Wish};
use crate::player::settings::Settings;
use crate::sound::Frame as Sound;
use crate::sound::deck::{Deck, State};

/// The shortest time between two pictures. Most screens show 60 in a second.
pub const PAUSE: Duration = Duration::from_millis(11);

pub struct Film {
    deck: Arc<Deck>,
    /// Not here before it has started and while it draws.
    artist: Option<Artist>,
    image: Option<Arc<RenderImage>>,
    /// The name of the preset.
    pub preset: &'static str,
    /// Why there are no pictures.
    pub trouble: Option<SharedString>,
    /// What comes with the next picture.
    pub step: Option<Step>,
    /// What the last picture heard.
    sound: Vec<Sound>,
    /// When the last picture was drawn.
    drawn: Instant,
}

impl Film {
    /// Starts MilkDrop, which takes a moment.
    pub fn new(start: Arc<Start>, deck: Arc<Deck>, cx: &Context<Self>) -> Self {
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
            deck,
            artist: None,
            image: None,
            preset: "",
            trouble: None,
            step: None,
            sound: Vec::new(),
            drawn: cx.background_executor().now(),
        }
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
        let Some(mut artist) = self.artist.take() else {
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
                        this.put(picture);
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

    fn put(&mut self, picture: Picture) {
        let Picture {
            width,
            height,
            pixels,
            name,
        } = picture;
        self.preset = name;
        let buffer = ImageBuffer::from_raw(width, height, pixels).unwrap_or_default();
        self.image = Some(Arc::new(RenderImage::new([Frame::new(buffer)])));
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

/// The picture that a window shows.
#[derive(Default)]
pub struct Seen(Option<Arc<RenderImage>>);

impl Seen {
    /// Takes the newest picture. The graphics card can forget the one before.
    pub fn update(&mut self, film: Option<&Film>, window: &mut Window) -> Option<Arc<RenderImage>> {
        let new = film.and_then(|film| film.image.clone());
        let id = |image: &Option<Arc<RenderImage>>| image.as_ref().map(|image| image.id);
        if id(&new) != id(&self.0)
            && let Some(old) = std::mem::replace(&mut self.0, new)
        {
            // Only fails for images that are not there.
            let _missing = window.drop_image(old);
        }
        self.0.clone()
    }
}
