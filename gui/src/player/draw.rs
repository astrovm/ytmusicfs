//! Draws the windows with the sprites of a skin.

use super::controls::{
    self, Act, Control, Drawer, Menu, Page, Pane, STEP, Slider, controls, is_shaded, size,
};
use super::list::List;
use super::settings::{BarStyle, Picture, Settings, WaveStyle};
use crate::skin::canvas::{Canvas, Color, Rect};
use crate::skin::sprites::{self as sprite, LETTER_WIDTH, Pair, Sprite};
use crate::skin::{self, Shape, Skin};
use crate::sound::deck::{State, Status};
use crate::sound::equalizer::{BANDS, LIMIT, Sliders};
use crate::sound::spectrum::{Bar, HEIGHT};

/// Everything that the windows show.
pub struct Scene<'a> {
    pub skin: &'a Skin,
    pub settings: &'a Settings,
    pub status: &'a Status,
    pub list: &'a List,
    /// The window has the keyboard.
    pub has_focus: bool,
    /// The control under the pointer while its button is down.
    pub held: Option<&'a (Pane, Control)>,
    pub open: Option<Drawer>,
    /// The time to show. Nothing while a paused clock blinks.
    pub seconds: Option<f64>,
    /// How long the song is.
    pub length: Option<f64>,
    /// Where the knob of the position is, from 0 to 1.
    pub position: f64,
    /// The text on the right, and how many letters went by.
    pub words: &'a str,
    pub letter: usize,
    pub bars: &'a [Bar],
    pub wave: &'a [usize],
    pub first_row: usize,
}

/// Where the text on the right of the main window is.
pub const WORDS: Rect = Rect::new(111, 27, 154, 6);
/// What is between the end of a long text and its start.
pub const BETWEEN: &str = "  ***  ";

/// How many bars and columns fit into the display.
pub const COLUMNS: usize = 75;
pub const BARS: usize = 19;

/// Draws a window.
#[must_use]
pub fn draw(pane: Pane, scene: &Scene) -> Canvas {
    let (width, height) = size(pane, scene.settings);
    let mut canvas = Canvas::new(width, height);
    let is_shaded = is_shaded(pane, scene.settings);
    let shape = match (pane, is_shaded) {
        (Pane::Main, false) => {
            scene.main(&mut canvas);
            Shape::Main
        }
        (Pane::Main, true) => {
            scene.main_shade(&mut canvas);
            Shape::MainShade
        }
        (Pane::Equalizer, false) => {
            scene.equalizer(&mut canvas);
            Shape::Equalizer
        }
        (Pane::Equalizer, true) => {
            scene.equalizer_shade(&mut canvas);
            Shape::EqualizerShade
        }
        (Pane::List, false) => {
            scene.list(&mut canvas);
            return canvas;
        }
        (Pane::List, true) => {
            scene.list_shade(&mut canvas);
            return canvas;
        }
    };
    scene.skin.cut(&mut canvas, shape);
    canvas
}

/// "3:05", or "1:02:03".
#[must_use]
pub fn clock(seconds: u64) -> String {
    let (minutes, seconds) = (seconds / 60, seconds % 60);
    if minutes < 60 {
        format!("{minutes}:{seconds:02}")
    } else {
        format!("{}:{:02}:{seconds:02}", minutes / 60, minutes % 60)
    }
}

/// The part of a text that is visible after this many letters went by.
#[must_use]
pub fn visible(words: &str, letter: usize, width: usize) -> String {
    let count = words.chars().count();
    if count <= width {
        return words.to_owned();
    }
    let around = words.chars().chain(BETWEEN.chars()).cycle();
    let skipped = letter % (count + BETWEEN.chars().count());
    around.skip(skipped).take(width).collect()
}

impl Scene<'_> {
    fn is_held(&self, pane: Pane, control: &Control) -> bool {
        self.held
            .is_some_and(|held| held.0 == pane && held.1 == *control)
    }

    fn draw(&self, canvas: &mut Canvas, sprite: Sprite, x: i32, y: i32) {
        self.skin.draw(canvas, sprite, x, y);
    }

    /// Draws the picture of a button at its place.
    fn button(&self, canvas: &mut Canvas, pane: Pane, act: &Act, pair: Pair) {
        let control = Control::Button(act.clone());
        let held = usize::from(self.is_held(pane, &control));
        let place = controls(pane, self.settings, self.open);
        let place = place.iter().find(|placed| placed.0 == control);
        if let Some((_, place)) = place {
            self.draw(canvas, pair[held], place.x, place.y);
        }
    }

    /// Draws the button only while it is held. Otherwise it is a part of the background.
    fn held(&self, canvas: &mut Canvas, pane: Pane, act: &Act, sprite: Sprite) {
        if self.is_held(pane, &Control::Button(act.clone())) {
            self.button(canvas, pane, act, [sprite; 2]);
        }
    }

    fn is_active(&self) -> bool {
        self.status.state != State::Stopped
    }

    fn title_buttons(&self, canvas: &mut Canvas, shade: Pair) {
        let main = Pane::Main;
        self.button(canvas, main, &Act::Menu(Menu::Main), sprite::OPTIONS);
        self.button(canvas, main, &Act::Minimize, sprite::MINIMIZE);
        self.button(canvas, main, &Act::Shade(main), shade);
        self.button(canvas, main, &Act::Quit, sprite::CLOSE);
    }

    fn main(&self, canvas: &mut Canvas) {
        let settings = self.settings;
        let pane = Pane::Main;
        self.draw(canvas, sprite::MAIN, 0, 0);
        self.draw(canvas, sprite::TITLE[usize::from(self.has_focus)], 0, 0);
        self.title_buttons(canvas, sprite::TO_SHADE);
        self.letters(canvas);
        self.state(canvas);
        if self.is_active() {
            self.picture(canvas, Rect::new(24, 43, 76, 16));
            let digits = |number: u32, width: usize| format!("{number:width$}");
            let kilobits = digits(self.status.kilobits.min(999), 3);
            self.skin.write(canvas, &kilobits, 111, 43, 15);
            let kilohertz = digits(self.status.rate / 1000, 2);
            self.skin.write(canvas, &kilohertz, 156, 43, 10);
        }
        if skin::can_write(self.words) {
            let count = (WORDS.width / LETTER_WIDTH + 1) as usize;
            let words = visible(self.words, self.letter, count);
            let words = format!("{words:count$}");
            self.skin
                .write(canvas, &words, WORDS.x, WORDS.y, WORDS.width);
        } else {
            let blank = " ".repeat((WORDS.width / LETTER_WIDTH + 1) as usize);
            self.skin
                .write(canvas, &blank, WORDS.x, WORDS.y, WORDS.width);
        }
        let channels = if self.is_active() {
            self.status.channels
        } else {
            0
        };
        self.draw(canvas, sprite::MONO[usize::from(channels == 1)], 212, 41);
        self.draw(canvas, sprite::STEREO[usize::from(channels > 1)], 239, 41);

        let volume = f64::from(settings.volume) / 100.;
        self.level(canvas, sprite::VOLUME, volume, 107, 57);
        self.knob(canvas, pane, Slider::Volume, volume, sprite::VOLUME_KNOB, 1);
        let balance = f64::from(settings.balance) / 100.;
        self.level(canvas, sprite::BALANCE, balance.abs(), 177, 57);
        let knob = f64::midpoint(balance, 1.);
        self.knob(canvas, pane, Slider::Balance, knob, sprite::BALANCE_KNOB, 1);
        self.draw(canvas, sprite::POSITION, 16, 72);
        if self.is_active() && self.length.is_some() {
            self.knob(
                canvas,
                pane,
                Slider::Position,
                self.position,
                sprite::POSITION_KNOB,
                0,
            );
        }

        for (act, is_on, pairs) in [
            (
                Act::Show(Pane::Equalizer),
                settings.has_equalizer,
                sprite::SHOW_EQUALIZER,
            ),
            (Act::Show(Pane::List), settings.has_list, sprite::SHOW_LIST),
            (Act::Shuffle, settings.shuffles, sprite::SHUFFLE),
            (Act::Repeat, settings.repeats, sprite::REPEAT),
        ] {
            self.button(canvas, pane, &act, pairs[usize::from(is_on)]);
        }
        for (act, pair) in [
            (Act::Previous, sprite::PREVIOUS),
            (Act::Play, sprite::PLAY),
            (Act::Pause, sprite::PAUSE),
            (Act::Stop, sprite::STOP),
            (Act::Next, sprite::NEXT),
            (Act::Find(Page::Search), sprite::EJECT),
        ] {
            self.button(canvas, pane, &act, pair);
        }
    }

    /// The letters O A I D V.
    fn letters(&self, canvas: &mut Canvas) {
        self.draw(canvas, sprite::LETTERS, 10, 22);
        let pane = Pane::Main;
        let acts = [
            Act::Menu(Menu::Options),
            Act::DesktopMenu,
            Act::Information,
            Act::DoubleSize,
            Act::Menu(Menu::Pictures),
        ];
        let is_double = self.settings.is_double.unwrap_or(true);
        for ((act, sprite), y) in acts
            .into_iter()
            .zip(sprite::LETTER)
            .zip([25, 33, 40, 47, 55])
        {
            let is_on = act == Act::DoubleSize && is_double;
            if is_on || self.is_held(pane, &Control::Button(act)) {
                self.draw(canvas, sprite, 10, y);
            }
        }
    }

    /// Whether it plays, and the time.
    fn state(&self, canvas: &mut Canvas) {
        let sprite = match self.status.state {
            State::Stopped => sprite::IS_STOPPED,
            State::Playing => sprite::IS_PLAYING,
            State::Paused => sprite::IS_PAUSED,
        };
        self.draw(canvas, sprite, 26, 28);
        if self.status.state == State::Playing {
            let sprite = if self.status.waits {
                sprite::IS_SLOW
            } else {
                sprite::IS_FAST
            };
            self.draw(canvas, sprite, 24, 28);
        }
        let Some((is_left, digits)) = self.digits() else {
            return;
        };
        for (digit, x) in digits.into_iter().zip([48, 60, 78, 90]) {
            let mut sprite = sprite::DIGIT;
            sprite.place.x = digit * sprite.place.width;
            self.draw(canvas, sprite, x, 26);
        }
        if is_left {
            if self.skin.has_minus {
                self.draw(canvas, sprite::MINUS, 38, 26);
            } else {
                self.draw(canvas, sprite::OLD_MINUS, 38, 32);
            }
        }
    }

    /// Whether the time is what is left, and its four digits.
    fn digits(&self) -> Option<(bool, [i32; 4])> {
        let seconds = self.seconds.filter(|_| self.is_active())?;
        let left = self.length.filter(|_| self.settings.counts_down);
        let time = left.map_or(seconds, |length| length - seconds).max(0.) as i32;
        let (minutes, seconds) = (time / 60, time % 60);
        let digits = [minutes / 10 % 10, minutes % 10, seconds / 10, seconds % 10];
        Some((left.is_some(), digits))
    }

    /// The time in small letters. The colon is a part of the background.
    fn small_time(&self, canvas: &mut Canvas, x: i32, y: i32) {
        if let Some((is_left, [a, b, c, d])) = self.digits() {
            let minutes = format!("{}{a}{b}", if is_left { '-' } else { ' ' });
            self.skin.write(canvas, &minutes, x, y, 15);
            self.skin.write(canvas, &format!("{c}{d}"), x + 20, y, 10);
        }
    }

    /// One of the 28 pictures of a slider.
    fn level(&self, canvas: &mut Canvas, mut sprite: Sprite, value: f64, x: i32, y: i32) {
        let level = (value * f64::from(sprite::LEVELS - 1)).round() as i32;
        sprite.place.y += level * sprite::LEVEL_HEIGHT;
        self.draw(canvas, sprite, x, y);
    }

    /// The knob of a slider that goes to the side.
    fn knob(
        &self,
        canvas: &mut Canvas,
        pane: Pane,
        slider: Slider,
        value: f64,
        pair: Pair,
        down: i32,
    ) {
        let control = Control::Slider(slider);
        let sprite = pair[usize::from(self.is_held(pane, &control))];
        let controls = controls(pane, self.settings, None);
        if let Some((_, place)) = controls.iter().find(|placed| placed.0 == control) {
            let x = place.x + slider.offset(*place, value);
            self.draw(canvas, sprite, x, place.y + down);
        }
    }

    fn main_shade(&self, canvas: &mut Canvas) {
        self.draw(canvas, sprite::SHADE[usize::from(self.has_focus)], 0, 0);
        self.title_buttons(canvas, sprite::FROM_SHADE);
        if self.is_active() {
            self.picture(canvas, Rect::new(79, 5, 38, 5));
        }
        self.small_time(canvas, 127, 4);
        self.draw(canvas, sprite::SHADE_POSITION, 226, 4);
        if self.is_active() && self.length.is_some() {
            self.shade_knob(
                canvas,
                Pane::Main,
                Slider::Position,
                self.position,
                sprite::SHADE_KNOB,
            );
        }
    }

    /// The knob of a slider in a title. It looks different at the left and at the right.
    fn shade_knob(
        &self,
        canvas: &mut Canvas,
        pane: Pane,
        slider: Slider,
        value: f64,
        sprites: [Sprite; 3],
    ) {
        let part = ((value * 3.) as usize).min(2);
        self.knob(canvas, pane, slider, value, [sprites[part]; 2], 0);
    }

    /// The spectrum or the wave.
    fn picture(&self, canvas: &mut Canvas, place: Rect) {
        let colors = &self.skin.colors;
        if self.settings.picture == Picture::Nothing {
            return;
        }
        canvas.fill(place, colors[0]);
        for x in (0..place.width).step_by(2) {
            for y in (1..place.height).step_by(2) {
                canvas.set(place.x + x, place.y + y, colors[1]);
            }
        }
        let mut display = Canvas::new(COLUMNS as i32, HEIGHT as i32);
        match self.settings.picture {
            Picture::Spectrum => self.spectrum(&mut display),
            _ => self.wave(&mut display),
        }
        // Keeps the highest point of the pixels that become one.
        let (wide, high) = (display.width(), display.height());
        for x in 0..place.width.min(wide) {
            for y in 0..place.height {
                let from = x * wide / place.width.min(wide);
                let rows = y * high / place.height..(y + 1) * high / place.height;
                let mut colors = rows.filter_map(|row| display.get(from, row));
                if let Some(color) = colors.find(|color| color[3] > 0) {
                    canvas.set(place.x + x, place.y + y, color);
                }
            }
        }
    }

    fn spectrum(&self, display: &mut Canvas) {
        let colors = &self.skin.colors;
        let rows = HEIGHT as i32;
        // Thick bars have a gap between them.
        let (step, width) = if self.settings.has_thin_bars {
            (1, 1)
        } else {
            (4, 3)
        };
        for (index, bar) in self.bars.iter().enumerate() {
            let x = index as i32 * step;
            let top = rows - bar.height as i32;
            for y in top..rows {
                let color = match self.settings.bars {
                    BarStyle::Normal => y,
                    BarStyle::Fire => y - top,
                    BarStyle::Line => top,
                };
                display.fill(Rect::new(x, y, width, 1), colors[2 + color as usize]);
            }
            let peak = rows - 1 - bar.peak as i32;
            if self.settings.has_peaks && bar.peak >= 1. {
                display.fill(Rect::new(x, peak.max(0), width, 1), colors[23]);
            }
        }
    }

    fn wave(&self, display: &mut Canvas) {
        let middle = HEIGHT as i32 / 2;
        let mut last = self.wave.first().map_or(middle, |y| *y as i32);
        for (x, y) in self.wave.iter().enumerate() {
            let (x, y) = (x as i32, *y as i32);
            let from = match self.settings.wave {
                WaveStyle::Dots => y,
                WaveStyle::Lines => last,
                WaveStyle::Solid => middle,
            };
            for row in from.min(y)..=from.max(y) {
                display.set(x, row, self.wave_color(row));
            }
            last = y;
        }
    }

    /// The colors go from the middle to both edges.
    fn wave_color(&self, row: i32) -> Color {
        let middle = HEIGHT as i32 / 2;
        let distance = if row < middle {
            middle - 1 - row
        } else {
            row - middle
        };
        self.skin.colors[18 + (distance as usize / 2).min(4)]
    }

    fn equalizer(&self, canvas: &mut Canvas) {
        let settings = self.settings;
        let pane = Pane::Equalizer;
        self.draw(canvas, sprite::EQUALIZER, 0, 0);
        self.draw(
            canvas,
            sprite::EQUALIZER_TITLE[usize::from(self.has_focus)],
            0,
            0,
        );
        self.button(canvas, pane, &Act::Show(pane), sprite::EQUALIZER_CLOSE);
        self.held(canvas, pane, &Act::Shade(pane), sprite::EQUALIZER_TO_SHADE);
        let on = sprite::ON[usize::from(settings.is_equalizer_on)];
        self.button(canvas, pane, &Act::EqualizerOn, on);
        let auto = sprite::AUTO[usize::from(settings.is_automatic)];
        self.button(canvas, pane, &Act::Automatic, auto);
        self.button(canvas, pane, &Act::Menu(Menu::Presets), sprite::PRESETS);
        self.graph(canvas, &settings.sliders);
        for index in 0..=BANDS {
            let place = controls::band(index);
            let value = f64::from(level(&settings.sliders, index));
            let picture = (value * f64::from(sprite::LEVELS - 1)).round() as i32;
            let mut sprite = sprite::BAND;
            sprite.place.x += picture % 14 * sprite::BAND_STEP.0;
            sprite.place.y += picture / 14 * sprite::BAND_STEP.1;
            self.draw(canvas, sprite, place.x, place.y);
            let slider = Slider::Band(index);
            let is_held = self.is_held(pane, &Control::Slider(slider));
            let y = place.y + slider.offset(place, 1. - value);
            self.draw(
                canvas,
                sprite::BAND_KNOB[usize::from(is_held)],
                place.x + 1,
                y,
            );
        }
    }

    /// The curve of the ten bands, and a line for the preamplifier.
    fn graph(&self, canvas: &mut Canvas, sliders: &Sliders) {
        const LEFT: i32 = 86;
        const TOP: i32 = 17;
        let height = sprite::GRAPH.place.height;
        self.draw(canvas, sprite::GRAPH, LEFT, TOP);
        let row = |value: f32| ((1. - value) * (height - 1) as f32).round() as i32;
        self.draw(
            canvas,
            sprite::GRAPH_PREAMP,
            LEFT,
            TOP + row(level(sliders, 0)),
        );
        let points: Vec<_> = (1..=BANDS).map(|index| level(sliders, index)).collect();
        let mut last = None;
        for (x, value) in (2..).zip(curve(&points, 12)) {
            let y = row(value).clamp(0, height - 1);
            let from: i32 = last.unwrap_or(y);
            for row in from.min(y)..=from.max(y) {
                let color = self.skin.color(sprite::GRAPH_COLORS, 0, row);
                canvas.set(LEFT + x, TOP + row, color.unwrap_or(self.skin.list.usual));
            }
            last = Some(y);
        }
    }

    fn equalizer_shade(&self, canvas: &mut Canvas) {
        let pane = Pane::Equalizer;
        let settings = self.settings;
        self.draw(
            canvas,
            sprite::EQUALIZER_SHADE[usize::from(self.has_focus)],
            0,
            0,
        );
        self.held(
            canvas,
            pane,
            &Act::Shade(pane),
            sprite::EQUALIZER_FROM_SHADE,
        );
        self.held(
            canvas,
            pane,
            &Act::Show(pane),
            sprite::EQUALIZER_SHADE_CLOSE[1],
        );
        let volume = f64::from(settings.volume) / 100.;
        self.shade_knob(canvas, pane, Slider::Volume, volume, sprite::SHADE_VOLUME);
        let balance = f64::midpoint(f64::from(settings.balance) / 100., 1.);
        self.shade_knob(
            canvas,
            pane,
            Slider::Balance,
            balance,
            sprite::SHADE_BALANCE,
        );
    }

    fn list(&self, canvas: &mut Canvas) {
        let settings = self.settings;
        let pane = Pane::List;
        let focus = usize::from(self.has_focus);
        let (width, height) = (canvas.width(), canvas.height());
        for x in (0..width).step_by(STEP.0 as usize) {
            self.draw(canvas, sprite::LIST_TOP[focus], x, 0);
            self.draw(canvas, sprite::LIST_BOTTOM, x, height - 38);
        }
        self.draw(canvas, sprite::LIST_TOP_LEFT[focus], 0, 0);
        self.draw(canvas, sprite::LIST_TITLE[focus], (width - 100) / 2, 0);
        self.draw(canvas, sprite::LIST_TOP_RIGHT[focus], width - 25, 0);
        let inside = Rect::new(12, 20, width - 32, height - 58);
        for y in (20..height - 38).step_by(STEP.1 as usize) {
            self.draw(canvas, sprite::LIST_LEFT, 0, y);
            self.draw(canvas, sprite::LIST_RIGHT, width - 20, y);
        }
        canvas.fill(inside, self.skin.list.background);
        self.draw(canvas, sprite::LIST_BOTTOM_LEFT, 0, height - 38);
        if width >= 350 {
            self.draw(canvas, sprite::LIST_PICTURE, width - 225, height - 38);
        }
        self.draw(canvas, sprite::LIST_BOTTOM_RIGHT, width - 150, height - 38);

        let count = controls::row_count(settings);
        let entries = self.list.entries();
        for (index, entry) in entries.iter().skip(self.first_row).take(count).enumerate() {
            if entry.is_selected {
                canvas.fill(controls::row(settings, index), self.skin.list.selected);
            }
        }
        let hidden = entries.len().saturating_sub(count).max(1);
        let place = Rect::new(width - 15, 20, 8, height - 58);
        let y = Slider::Scroll.offset(place, self.first_row as f64 / hidden as f64);
        let is_held = self.is_held(pane, &Control::Slider(Slider::Scroll));
        self.draw(
            canvas,
            sprite::LIST_KNOB[usize::from(is_held)],
            place.x,
            20 + y,
        );
        self.held(canvas, pane, &Act::Shade(pane), sprite::LIST_TO_SHADE);
        self.held(canvas, pane, &Act::Show(pane), sprite::LIST_CLOSE);

        let seconds = |entry: &super::list::Entry| entry.song.seconds.unwrap_or(0);
        let selected = clock(self.list.selected().map(seconds).sum());
        let total = clock(entries.iter().map(seconds).sum());
        let (left, top) = (width - 150, height - 38);
        self.skin.write(
            canvas,
            &format!("{selected}/{total}"),
            left + 7,
            top + 10,
            90,
        );
        self.small_time(canvas, left + 66, top + 23);
        if let Some(open) = self.open {
            self.drawer(canvas, open);
        }
    }

    fn drawer(&self, canvas: &mut Canvas, open: Drawer) {
        let size = (canvas.width(), canvas.height());
        let drawer = match open {
            Drawer::Add => sprite::ADD,
            Drawer::Remove => sprite::REMOVE,
            Drawer::Select => sprite::SELECT,
            Drawer::Misc => sprite::MISC,
            Drawer::Files => sprite::FILES,
        };
        let top = open.button(0, size);
        self.draw(canvas, drawer.bar, top.x - 3, top.y);
        for (act, pair) in open.acts().iter().zip(drawer.buttons) {
            self.button(canvas, Pane::List, act, *pair);
        }
    }

    fn list_shade(&self, canvas: &mut Canvas) {
        let pane = Pane::List;
        let width = canvas.width();
        for x in (0..width).step_by(STEP.0 as usize) {
            self.draw(canvas, sprite::LIST_SHADE, x, 0);
        }
        self.draw(canvas, sprite::LIST_SHADE_LEFT, 0, 0);
        let right = sprite::LIST_SHADE_RIGHT[usize::from(self.has_focus)];
        self.draw(canvas, right, width - 50, 0);
        self.held(canvas, pane, &Act::Shade(pane), sprite::LIST_FROM_SHADE);
        self.held(canvas, pane, &Act::Show(pane), sprite::LIST_CLOSE);
        if let Some(entry) = self.list.playing() {
            let row = self.list.current().unwrap_or(0) + 1;
            let time = entry.song.seconds.map(clock).unwrap_or_default();
            let space = width - 30 - 5 - (time.len() as i32 + 1) * LETTER_WIDTH;
            let mut name = format!("{row}. {}", entry.song.name());
            let count = (space / LETTER_WIDTH) as usize;
            if name.chars().count() > count {
                name = name.chars().take(count - 1).chain(['…']).collect();
            }
            self.skin.write(canvas, &name, 5, 4, space);
            let x = width - 30 - time.len() as i32 * LETTER_WIDTH;
            self.skin.write(canvas, &time, x, 4, 30);
        }
    }
}

/// Where a slider of the equalizer is, from 0 to 1. The preamplifier is the first one.
#[must_use]
pub fn level(sliders: &Sliders, index: usize) -> f32 {
    let bands = [&[sliders.preamp], sliders.bands.as_slice()].concat();
    let value = bands.get(index).copied().unwrap_or_default();
    f32::midpoint(value / LIMIT, 1.)
}

/// A smooth line through points that are this far from each other (a natural cubic spline).
fn curve(points: &[f32], step: usize) -> Vec<f32> {
    let count = points.len();
    // How much the line bends at each point.
    let mut bends = vec![0.; count];
    let mut factors = vec![0.; count];
    for index in 1..count.saturating_sub(1) {
        let whole = 0.5_f32.mul_add(factors[index - 1], 2.);
        factors[index] = -0.5 / whole;
        let change = points[index + 1] - 2. * points[index] + points[index - 1];
        bends[index] = 0.5_f32.mul_add(-bends[index - 1], 3. * change) / whole;
    }
    for index in (0..count.saturating_sub(1)).rev() {
        bends[index] += factors[index] * bends[index + 1];
    }
    let part = |index: usize, place: usize| {
        let right = place as f32 / step as f32;
        let left = 1. - right;
        let bend = |part: f32| part.powi(3) - part;
        left * points[index]
            + right * points[index + 1]
            + (bend(left) * bends[index] + bend(right) * bends[index + 1]) / 6.
    };
    let parts =
        (0..count.saturating_sub(1)).flat_map(|index| (0..step).map(move |place| (index, place)));
    let line = parts.map(|(index, place)| part(index, place));
    line.chain(points.last().copied()).collect()
}
