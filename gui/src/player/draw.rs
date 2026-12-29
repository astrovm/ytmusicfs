//! Draws the windows with the sprites of a skin.

use super::controls::{
    self, Act, Control, Drawer, Menu, Page, Pane, STEP, Slider, controls, is_shaded, size,
};
use super::list::List;
use super::settings::{BarStyle, ORIGINAL, Picture, Settings, WaveStyle};
use super::similar::Which;
use crate::skin::canvas::{Canvas, Color, Rect, rgb};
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
    pub letter: i32,
    pub bars: &'a [Bar],
    pub wave: &'a [usize],
    pub first_row: usize,
    /// There is a video where MilkDrop usually is.
    pub is_video: bool,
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
        (Pane::Milkdrop, _) => {
            scene.milkdrop(&mut canvas);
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

/// The part of a text that is visible after this many letters went by, or came back.
#[must_use]
pub fn visible(words: &str, letter: i32, width: usize) -> String {
    let count = words.chars().count();
    if count <= width {
        return words.to_owned();
    }
    let mut around: Vec<_> = words.chars().chain(BETWEEN.chars()).collect();
    let gone = letter.rem_euclid(around.len() as i32);
    around.rotate_left(gone as usize);
    around.into_iter().take(width).collect()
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
        let place = place.into_iter().find(|placed| placed.0 == control);
        let (_, place) = place.unwrap_or((control, Rect::default()));
        self.draw(canvas, pair[held], place.x, place.y);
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
        let count = (WORDS.width / LETTER_WIDTH + 1) as usize;
        let words = if skin::can_write(self.words) {
            visible(self.words, self.letter, count)
        } else {
            String::new()
        };
        let words = format!("{words:count$}");
        self.skin
            .write(canvas, &words, WORDS.x, WORDS.y, WORDS.width);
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
            Act::KeepAbove,
            Act::Information(Which::Playing),
            Act::Large,
            Act::Menu(Menu::Pictures),
        ];
        for ((act, sprite), y) in acts
            .into_iter()
            .zip(sprite::LETTER)
            .zip([25, 33, 40, 47, 55])
        {
            let is_on = match act {
                Act::KeepAbove => self.settings.is_above,
                Act::Large => self.settings.size() > ORIGINAL,
                _ => false,
            };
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
        let place = controls.into_iter().find(|placed| placed.0 == control);
        let (_, place) = place.unwrap_or((control, Rect::default()));
        let x = place.x + slider.offset(place, value);
        self.draw(canvas, sprite, x, place.y + down);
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
                let color = self.skin.color(sprite::GRAPH_COLORS, row);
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

    /// The frame around the pictures of MilkDrop.
    fn milkdrop(&self, canvas: &mut Canvas) {
        let pane = Pane::Milkdrop;
        let focus = usize::from(self.has_focus);
        let (width, height) = (canvas.width(), canvas.height());
        let title = if self.is_video { "VIDEO" } else { "MILKDROP" };
        let title = self.skin.title(title, self.has_focus);
        // The title is on tiles between two ends, with as many tiles on both sides.
        let tiles = width / STEP.0;
        let middle = (title.width().max(1) as u32).div_ceil(STEP.0 as u32) as i32;
        let middle = middle + (tiles - middle) % 2;
        let first = (tiles - middle) / 2;
        for tile in 0..tiles {
            let sprite = match tile - first {
                -1 => sprite::PANEL_LEFT_END,
                tile if tile == middle => sprite::PANEL_RIGHT_END,
                tile if (0..middle).contains(&tile) => sprite::PANEL_TITLE,
                _ => sprite::PANEL_LINE,
            };
            self.draw(canvas, sprite[focus], tile * STEP.0, 0);
        }
        self.draw(canvas, sprite::PANEL_TOP_LEFT[focus], 0, 0);
        self.draw(canvas, sprite::PANEL_TOP_RIGHT[focus], width - 25, 0);
        let whole = Rect::new(0, 0, title.width(), title.height());
        canvas.draw(&title, whole, (width - title.width()) / 2, 4);
        self.held(canvas, pane, &Act::Show(pane), sprite::PANEL_CLOSE);

        // What comes later covers the end of these.
        for y in (20..height).step_by(STEP.1 as usize) {
            self.draw(canvas, sprite::PANEL_LEFT, 0, y);
            self.draw(canvas, sprite::PANEL_RIGHT, width - 8, y);
        }
        let bottom = height - 14;
        self.draw(canvas, sprite::PANEL_LAST_LEFT, 0, bottom - 24);
        self.draw(canvas, sprite::PANEL_LAST_RIGHT, width - 8, bottom - 24);
        for x in (0..width).step_by(STEP.0 as usize) {
            self.draw(canvas, sprite::PANEL_BOTTOM, x, bottom);
        }
        self.draw(canvas, sprite::PANEL_BOTTOM_LEFT, 0, bottom);
        self.draw(canvas, sprite::PANEL_BOTTOM_RIGHT, width - 125, bottom);
        canvas.fill(controls::picture(self.settings), rgb(0, 0, 0));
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
        // What is below covers the end of them.
        for y in (20..height).step_by(STEP.1 as usize) {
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
            let time_width = time.len() as i32 * LETTER_WIDTH;
            let space = width - 30 - 5 - time_width - LETTER_WIDTH;
            let mut name = format!("{row}. {}", entry.song.name());
            let count = (space / LETTER_WIDTH) as usize;
            if name.chars().count() > count {
                name = name.chars().take(count - 1).chain(['…']).collect();
            }
            self.skin.write(canvas, &name, 5, 4, space);
            let x = width - 30 - time_width;
            self.skin.write(canvas, &time, x, 4, time_width);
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

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::super::controls::{COLUMN, DRAWERS};
    use super::*;
    use crate::skin::canvas::tests::encoded;
    use crate::sound::deck::tests::song;
    use crate::sound::music::Song;
    use image::ImageFormat;
    use std::path::Path;
    use std::sync::Arc;

    /// Compares a picture with the one that someone looked at and found good. With
    /// `UPDATE_PICTURES=1`, it becomes the good one. Then look at it.
    #[track_caller]
    fn assert_picture(name: &str, picture: &Canvas) {
        let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/pictures");
        let path = folder.join(format!("{name}.png"));
        if std::env::var_os("UPDATE_PICTURES").is_some() {
            std::fs::write(&path, encoded(picture, ImageFormat::Png)).unwrap();
        }
        let good = Canvas::decode(&std::fs::read(path).unwrap()).unwrap();
        let is_same = good == *picture;
        assert!(is_same, "{name}.png looks different now");
    }

    /// Puts pictures of the same width below each other.
    fn below_each_other(pictures: &[Canvas]) -> Canvas {
        let height = pictures.iter().map(Canvas::height).sum();
        let mut all = Canvas::new(pictures[0].width(), height);
        let mut top = 0;
        for picture in pictures {
            let whole = Rect::new(0, 0, picture.width(), picture.height());
            all.draw(picture, whole, 0, top);
            top += picture.height();
        }
        all
    }

    /// What the windows show, with everything that it needs.
    struct Show {
        skin: Arc<Skin>,
        settings: Settings,
        status: Status,
        list: List,
        scene: fn(&mut Scene),
    }

    fn show() -> Show {
        let settings = Settings {
            size: Some(ORIGINAL),
            ..Settings::default()
        };
        Show {
            skin: Skin::usual(),
            settings,
            status: Status::default(),
            list: List::default(),
            scene: |_| {},
        }
    }

    fn songs(count: usize) -> List {
        let mut list = List::default();
        let first = list.add((0..count).map(|index| Song {
            seconds: (index != 1).then_some(60 + index as u64 * 1000),
            artist: Some("Ana".into()),
            ..song(&format!("Song {index}"))
        }));
        list.set_current(first);
        list
    }

    fn playing() -> Status {
        Status {
            state: State::Playing,
            seconds: 75.4,
            kilobits: 128,
            rate: 44_100,
            channels: 2,
            ..Status::default()
        }
    }

    const BAR: Bar = Bar::at(7.6, 11.2);

    impl Show {
        fn draw_held(
            &self,
            pane: Pane,
            held: Option<&(Pane, Control)>,
            open: Option<Drawer>,
        ) -> Canvas {
            let bars: Vec<_> = (0..BARS)
                .map(|index| Bar::at(index as f32 * 0.88, (index as f32).mul_add(0.7, 3.)))
                .collect();
            let wave: Vec<_> = (0..COLUMNS).map(|x| (x * x / 7) % 16).collect();
            let mut scene = Scene {
                skin: &self.skin,
                settings: &self.settings,
                status: &self.status,
                list: &self.list,
                has_focus: true,
                held,
                open,
                seconds: Some(self.status.seconds),
                length: None,
                position: 0.,
                words: "1. Ana - Song 0 (1:00)",
                letter: 0,
                bars: &bars,
                wave: &wave,
                first_row: 0,
                is_video: false,
            };
            (self.scene)(&mut scene);
            draw(pane, &scene)
        }

        fn all(&self) -> Canvas {
            below_each_other(&COLUMN.map(|pane| self.draw_held(pane, None, None)))
        }
    }

    #[test]
    fn everything_is_still_without_music() {
        let show = Show {
            scene: |scene| {
                scene.has_focus = false;
                scene.words = "YTMusicFS: press L to find music";
            },
            ..show()
        };
        assert_picture("stopped", &show.all());
    }

    #[test]
    fn a_song_plays() {
        let mut show = Show {
            status: playing(),
            list: songs(3),
            scene: |scene| {
                scene.length = Some(200.);
                scene.position = 0.377;
                scene.letter = 30;
                scene.words = "1. Ana - A very long name that does not fit (3:20)";
            },
            ..show()
        };
        show.settings.sliders.bands = [12., 9., 6., 0., -3., -9., -12., -1.5, 3., 7.5];
        show.settings.sliders.preamp = 4.;
        (show.settings.shuffles, show.settings.repeats) = (true, true);
        (show.settings.volume, show.settings.balance) = (35, -60);
        show.settings.counts_down = true;
        show.settings.is_automatic = true;
        show.settings.size = None;
        show.list.select(|entry| entry.id != 2);
        assert_picture("playing", &show.all());
    }

    #[test]
    fn a_song_waits_or_is_paused() {
        let mut show = Show {
            status: Status {
                waits: true,
                channels: 1,
                kilobits: 1411,
                ..playing()
            },
            scene: |scene| scene.words = "1. 夜に駆ける",
            ..show()
        };
        (show.settings.volume, show.settings.balance) = (100, 100);
        (show.settings.has_equalizer, show.settings.has_list) = (false, false);
        show.settings.is_equalizer_on = false;
        let waiting = show.draw_held(Pane::Main, None, None);
        show.status.state = State::Paused;
        show.settings.picture = Picture::Nothing;
        show.settings.volume = 0;
        show.scene = |scene| {
            scene.seconds = None;
            scene.length = Some(10.);
            scene.position = 1.;
        };
        let pictures = [Pane::Main, Pane::Equalizer].map(|pane| show.draw_held(pane, None, None));
        let [paused, equalizer] = pictures;
        let picture = below_each_other(&[waiting, paused, equalizer]);
        assert_picture("waiting", &picture);
    }

    #[test]
    fn a_letter_is_lit_when_the_player_stays_above_other_windows() {
        let mut show = show();
        let usual = show.draw_held(Pane::Main, None, None);
        show.settings.is_above = true;
        let above = show.draw_held(Pane::Main, None, None);
        let button = (Pane::Main, Control::Button(Act::KeepAbove));
        assert!(above != usual);
        assert!(above == show.draw_held(Pane::Main, Some(&button), None));
    }

    #[test]
    fn a_low_rate_has_one_digit() {
        let rate = |rate| Status { rate, ..playing() };
        let mut show = Show {
            status: rate(8000),
            ..show()
        };
        let low = show.draw_held(Pane::Main, None, None);
        show.status = rate(80_000);
        assert!(low != show.draw_held(Pane::Main, None, None));
        show.status = rate(8999);
        assert!(low == show.draw_held(Pane::Main, None, None));
    }

    const RED: Color = [200, 0, 0, 255];

    /// A skin that has only this sheet.
    fn skin_with(name: &str, sheet: Canvas) -> Arc<Skin> {
        let folder = tempfile::tempdir().unwrap();
        for (name, sheet) in [("main", Canvas::new(275, 116)), (name, sheet)] {
            let file = folder.path().join(format!("{name}.bmp"));
            std::fs::write(file, encoded(&sheet, ImageFormat::Bmp)).unwrap();
        }
        Skin::load(folder.path()).unwrap()
    }

    #[test]
    fn the_knob_in_a_title_looks_different_at_each_end() {
        let mut titles = Canvas::new(344, 87);
        titles.fill(Rect::new(0, 0, 344, 87), [0, 0, 200, 255]);
        for (part, knob) in sprite::SHADE_KNOB.into_iter().enumerate() {
            titles.fill(knob.place, [200, part as u8 * 100, 0, 255]);
        }
        let mut show = Show {
            skin: skin_with("titlebar", titles),
            status: playing(),
            ..show()
        };
        show.settings.shades = [true; 3];
        let green = |show: &Show| {
            let main = show.draw_held(Pane::Main, None, None);
            let row = (226..243).filter_map(|x| main.get(x, 7));
            row.filter(|color| color[0] == 200)
                .map(|color| color[1])
                .collect::<Vec<_>>()
        };
        let looks: [fn(&mut Scene); 4] = [
            |scene| (scene.length, scene.position) = (Some(80.), 0.),
            |scene| (scene.length, scene.position) = (Some(80.), 0.3),
            |scene| (scene.length, scene.position) = (Some(80.), 0.5),
            |scene| (scene.length, scene.position) = (Some(80.), 1.),
        ];
        for (look, expected) in looks.into_iter().zip([0, 0, 100, 200]) {
            show.scene = look;
            assert_eq!(green(&show), [expected; 3]);
        }
    }

    #[test]
    fn the_balance_moves_its_knob_in_a_title() {
        let mut titles = Canvas::new(275, 82);
        titles.fill(Rect::new(11, 30, 9, 7), [0, 200, 0, 255]);
        let mut show = Show {
            skin: skin_with("eq_ex", titles),
            ..show()
        };
        show.settings.shades = [true; 3];
        let places = [-100, -50, 0, 50, 100].map(|balance| {
            show.settings.balance = balance;
            let equalizer = show.draw_held(Pane::Equalizer, None, None);
            let is_knob = |x: &i32| equalizer.get(*x, 7) == Some([0, 200, 0, 255]);
            (0..275).find(is_knob).unwrap()
        });
        assert!(places.is_sorted_by(|a, b| a < b), "{places:?}");
    }

    #[test]
    fn old_skins_have_a_minus_in_one_of_their_digits() {
        let mut digits = Canvas::new(99, 13);
        digits.fill(Rect::new(0, 0, 99, 13), [0, 0, 200, 255]);
        // The middle of the 2.
        digits.fill(Rect::new(20, 6, 5, 1), RED);
        let mut show = Show {
            skin: skin_with("numbers", digits),
            status: Status {
                seconds: 0.,
                ..playing()
            },
            scene: |scene| scene.length = Some(0.),
            ..show()
        };
        for counts_down in [true, false] {
            show.settings.counts_down = counts_down;
            let main = show.draw_held(Pane::Main, None, None);
            let is_red = |x: &i32| main.get(*x, 32) == Some(RED);
            let red: Vec<_> = (0..48).filter(is_red).collect();
            assert_eq!(
                red,
                if counts_down {
                    vec![38, 39, 40, 41, 42]
                } else {
                    vec![]
                }
            );
        }
    }

    #[test]
    fn the_curve_stays_in_its_place() {
        let mut show = show();
        let flat = show.draw_held(Pane::Equalizer, None, None);
        for bands in [
            [12., 12., 12., -12., -12., -12., 12., 12., -12., -12.],
            [-12., -12., 12., 12., -12., -12., -12., 12., 12., 12.],
        ] {
            show.settings.sliders.bands = bands;
            let steep = show.draw_held(Pane::Equalizer, None, None);
            // Between two bands, it goes higher and lower than both.
            for (x, y) in (86..199).flat_map(|x| [15, 16, 36, 37].map(|y| (x, y))) {
                assert_eq!(steep.get(x, y), flat.get(x, y), "{x} {y}");
            }
        }
    }

    #[test]
    fn the_display_has_many_styles() {
        let mut show = Show {
            status: playing(),
            ..show()
        };
        let mut pictures = Vec::new();
        let place = Rect::new(20, 40, 84, 22);
        let mut look = |show: &Show| {
            let main = show.draw_held(Pane::Main, None, None);
            let mut picture = Canvas::new(place.width, place.height);
            picture.draw(&main, place, 0, 0);
            pictures.push(picture);
        };
        for style in [BarStyle::Normal, BarStyle::Fire, BarStyle::Line] {
            show.settings.bars = style;
            look(&show);
        }
        show.settings.has_thin_bars = true;
        look(&show);
        show.settings.has_peaks = false;
        look(&show);
        show.settings.picture = Picture::Wave;
        for style in [WaveStyle::Lines, WaveStyle::Dots, WaveStyle::Solid] {
            show.settings.wave = style;
            look(&show);
        }
        assert_picture("display", &below_each_other(&pictures));
    }

    #[test]
    fn small_bars_have_no_peak_and_high_ones_end_at_the_top() {
        let settings = Settings::default();
        let show = show();
        let bars = [Bar::at(0., 0.9), Bar::at(0., 1.), Bar::at(16., 16.), BAR];
        let scene = Scene {
            skin: &Skin::usual(),
            settings: &settings,
            status: &show.status,
            list: &show.list,
            has_focus: true,
            held: None,
            open: None,
            seconds: None,
            length: None,
            position: 0.,
            words: "",
            letter: 0,
            bars: &bars,
            wave: &[],
            first_row: 0,
            is_video: false,
        };
        let mut display = Canvas::new(COLUMNS as i32, 16);
        scene.spectrum(&mut display);
        let look = |x: i32, y: i32, color: Option<usize>| {
            let expected = color.map(|color| Skin::usual().colors[color]);
            let shown = display.get(x, y).filter(|color| color[3] > 0);
            assert_eq!(shown, expected, "{x},{y}");
        };
        (0..16).for_each(|y| look(0, y, None));
        (0..16).for_each(|y| look(4, y, (y == 14).then_some(23)));
        look(8, 0, Some(23));
        (1..16).for_each(|y| look(8, y, Some(2 + y as usize)));
        (0..9).for_each(|y| look(12, y, (y == 4).then_some(23)));
        (9..16).for_each(|y| look(12, y, Some(2 + y as usize)));
    }

    #[test]
    fn titles_are_enough_for_the_most_important_things() {
        let mut show = Show {
            status: playing(),
            list: songs(3),
            ..show()
        };
        show.settings.shades = [true; 3];
        let mut pictures = vec![show.all()];
        show.scene = |scene| {
            scene.has_focus = false;
            scene.length = Some(80.);
            scene.position = 0.5;
        };
        show.settings.counts_down = true;
        (show.settings.volume, show.settings.balance) = (0, 0);
        pictures.push(show.all());
        show.scene = |scene| {
            scene.length = Some(80.);
            scene.position = 1.;
        };
        (show.settings.volume, show.settings.balance) = (100, 100);
        show.settings.picture = Picture::Wave;
        show.list.set_current(Some(2));
        pictures.push(show.all());
        show.status.state = State::Stopped;
        show.list = List::default();
        let mut long = song("A title that is much longer than a small window can show at once");
        long.seconds = Some(3661);
        let first = show.list.add([long]);
        show.list.set_current(first);
        pictures.push(show.all());
        assert_picture("titles", &below_each_other(&pictures));
    }

    /// The frame of MilkDrop: with the keyboard, without it, as small as it can be while its
    /// button is pressed, and a bit wider.
    fn panels(skin: Arc<Skin>) -> Canvas {
        let mut show = Show { skin, ..show() };
        let mut all = Canvas::new(400, 232 * 2 + 116 + 145);
        all.fill(Rect::new(0, 0, all.width(), all.height()), rgb(90, 90, 40));
        let mut top = 0;
        let close = (Pane::Milkdrop, Control::Button(Act::Show(Pane::Milkdrop)));
        for (panel, held, has_focus) in [
            (None, None, true),
            (None, None, false),
            (Some((0, 0)), Some(&close), true),
            (Some((1, 1)), None, true),
        ] {
            show.settings.panel = panel;
            show.settings.has_list = false;
            show.scene = if has_focus {
                |_| {}
            } else {
                |scene| scene.has_focus = false
            };
            let picture = show.draw_held(Pane::Milkdrop, held, None);
            let whole = Rect::new(0, 0, picture.width(), picture.height());
            all.draw(&picture, whole, 0, top);
            top += picture.height();
        }
        all
    }

    #[test]
    fn milkdrop_has_the_frame_of_the_skin() {
        assert_picture("milkdrop", &panels(Skin::usual()));
        // Older skins have none, and it looks like their playlist.
        assert_picture("milkdrop-old", &panels(Skin::old()));
        let mut show = show();
        show.settings.panel = Some((0, 0));
        show.scene = |scene| scene.is_video = true;
        let video = show.draw_held(Pane::Milkdrop, None, None);
        assert_picture("video", &video);
        // Without letters, there is no title.
        show.scene = |_| {};
        show.skin = Skin::without_letters();
        assert_picture(
            "milkdrop-silent",
            &show.draw_held(Pane::Milkdrop, None, None),
        );
    }

    /// Other skins have more at the end of its sides, above the corners.
    #[test]
    fn the_sides_of_milkdrop_have_their_own_end() {
        let skin = Skin::with_ends(rgb(1, 2, 3), rgb(4, 5, 6));
        let show = Show { skin, ..show() };
        let panel = show.draw_held(Pane::Milkdrop, None, None);
        let (width, end) = (panel.width(), panel.height() - 14);
        for y in 20..end {
            let ends = y >= end - 24;
            let left = panel.get(0, y) == Some(rgb(1, 2, 3));
            let right = panel.get(width - 8, y) == Some(rgb(4, 5, 6));
            assert_eq!((left, right), (ends, ends), "{y}");
            assert_ne!(panel.get(width - 9, y), Some(rgb(4, 5, 6)));
        }
    }

    #[test]
    fn a_title_that_just_fits_is_not_cut_off() {
        let picture = |title: String| {
            let mut show = show();
            show.settings.shades = [true; 3];
            let mut long = song(&title);
            long.seconds = Some(61);
            let first = show.list.add([long]);
            show.list.set_current(first);
            show.draw_held(Pane::List, None, None)
        };
        let title = |count: usize| "x".repeat(count);
        assert!(picture(title(40)) != picture(title(39) + "…"));
        assert!(picture(title(41)) == picture(title(39) + "…"));
    }

    /// The window with every button pressed at once.
    fn pressed(show: &Show, pane: Pane, open: Option<Drawer>) -> Canvas {
        let mut all = show.draw_held(pane, None, open);
        for (control, place) in controls(pane, &show.settings, open) {
            if [Control::Title, Control::Rows].contains(&control) {
                continue;
            }
            let held = (pane, control);
            let picture = show.draw_held(pane, Some(&held), open);
            if matches!(held.1, Control::Button(_)) {
                all.draw(&picture, place, place.x, place.y);
            }
        }
        all
    }

    #[test]
    fn buttons_look_pressed_while_they_are_held() {
        let mut show = Show {
            status: playing(),
            list: songs(1),
            ..show()
        };
        let mut pictures: Vec<_> = COLUMN.map(|pane| pressed(&show, pane, None)).into();
        show.settings.shades = [true; 3];
        pictures.extend(COLUMN.map(|pane| pressed(&show, pane, None)));
        assert_picture("pressed", &below_each_other(&pictures));
    }

    #[test]
    fn sliders_look_different_while_they_are_held() {
        let show = Show {
            status: playing(),
            list: songs(40),
            scene: |scene| {
                scene.length = Some(100.);
                scene.position = 0.5;
            },
            ..show()
        };
        for (pane, slider) in [
            (Pane::Main, Slider::Position),
            (Pane::Main, Slider::Volume),
            (Pane::Main, Slider::Balance),
            (Pane::Equalizer, Slider::Band(0)),
            (Pane::Equalizer, Slider::Band(10)),
            (Pane::List, Slider::Scroll),
        ] {
            let control = Control::Slider(slider);
            let controls = controls(pane, &show.settings, None);
            let (_, place) = controls.iter().find(|placed| placed.0 == control).unwrap();
            let free = show.draw_held(pane, None, None);
            let held = show.draw_held(pane, Some(&(pane, control)), None);
            let mut changed = 0;
            for y in 0..free.height() {
                for x in 0..free.width() {
                    if free.get(x, y) != held.get(x, y) {
                        changed += 1;
                        assert!(place.contains((x, y)), "{slider:?} changes {x},{y}");
                    }
                }
            }
            assert!(changed > 10, "{slider:?}");
        }
    }

    #[test]
    fn the_buttons_of_the_playlist_open_more() {
        let show = show();
        let mut pictures = Vec::new();
        for drawer in DRAWERS {
            pictures.push(show.draw_held(Pane::List, None, Some(drawer)));
            pictures.push(pressed(&show, Pane::List, Some(drawer)));
        }
        assert_picture("drawers", &below_each_other(&pictures));
    }

    #[test]
    fn a_large_playlist_scrolls() {
        let mut show = Show {
            list: songs(60),
            scene: |scene| {
                scene.first_row = 20;
                scene.has_focus = false;
            },
            ..show()
        };
        show.settings.columns = 3;
        show.settings.rows = 4;
        show.list.select(|entry| entry.id % 3 == 0);
        let large = show.draw_held(Pane::List, None, None);
        show.settings.columns = 2;
        show.scene = |scene| scene.first_row = 1000;
        let smaller = show.draw_held(Pane::List, None, None);
        let mut both = Canvas::new(large.width(), large.height() * 2);
        for (picture, top) in [(&large, 0), (&smaller, large.height())] {
            let whole = Rect::new(0, 0, picture.width(), picture.height());
            both.draw(picture, whole, 0, top);
        }
        both.fill(
            Rect::new(smaller.width(), large.height(), 25, 999),
            [0, 0, 0, 255],
        );
        assert_picture("playlist", &both);
    }

    #[test]
    fn times_are_short() {
        for (seconds, expected) in [
            (0, "0:00"),
            (59, "0:59"),
            (185, "3:05"),
            (3599, "59:59"),
            (3600, "1:00:00"),
            (3723, "1:02:03"),
        ] {
            assert_eq!(clock(seconds), expected);
        }
    }

    #[test]
    fn long_words_go_around() {
        assert_eq!(visible("abc", 5, 3), "abc");
        assert_eq!(visible("abcd", 0, 3), "abc");
        assert_eq!(visible("abcd", 2, 3), "cd ");
        assert_eq!(visible("abcd", 4, 3), "  *");
        assert_eq!(visible("abcde", 10, 4), "  ab");
        assert_eq!(visible("abcd", 11, 3), "abc");
        assert_eq!(visible("abcd", -1, 3), " ab");
        assert_eq!(visible("abcd", -9, 3), "cd ");
        assert_eq!(visible("ñandú", 1, 3), "and");
    }

    #[test]
    fn the_time_that_is_left_never_goes_below_zero() {
        let mut show = Show {
            status: playing(),
            ..show()
        };
        show.settings.counts_down = true;
        let digits = |seconds, length| {
            let settings = &show.settings;
            let scene = Scene {
                skin: &Skin::usual(),
                settings,
                status: &show.status,
                list: &show.list,
                has_focus: true,
                held: None,
                open: None,
                seconds,
                length,
                position: 0.,
                words: "",
                letter: 0,
                bars: &[],
                wave: &[],
                first_row: 0,
                is_video: false,
            };
            scene.digits()
        };
        assert_eq!(digits(Some(75.), Some(700.)), Some((true, [1, 0, 2, 5])));
        assert_eq!(digits(Some(90.), Some(80.)), Some((true, [0, 0, 0, 0])));
        assert_eq!(digits(Some(6001.), None), Some((false, [0, 0, 0, 1])));
        assert_eq!(digits(None, Some(80.)), None);
    }

    #[test]
    fn the_curve_goes_through_all_points() {
        let points = [0.5, 1., 0., 0.25, 0.25];
        let line = curve(&points, 12);
        assert_eq!(line.len(), 49);
        for (index, point) in points.into_iter().enumerate() {
            assert!((line[index * 12] - point).abs() < 1e-6, "{index}");
        }
        // It bends as little as possible, which has no jumps.
        let bends: Vec<_> = line
            .windows(3)
            .map(|part| part[2] - 2. * part[1] + part[0])
            .collect();
        let jumps = bends.windows(2).map(|part| (part[1] - part[0]).abs());
        assert!(jumps.fold(0., f32::max) < 0.004, "{bends:?}");
        assert!(bends[0].abs() < 0.002 && bends[46].abs() < 0.002);
        assert_eq!(curve(&[0.5; 3], 4), [0.5; 9]);
        assert_eq!(curve(&[1.], 4), [1.]);
        assert!(curve(&[], 4).is_empty());
    }

    #[test]
    fn a_slider_of_the_equalizer_has_a_level() {
        let mut sliders = Sliders {
            preamp: 12.,
            ..Sliders::default()
        };
        sliders.bands[9] = -12.;
        assert_eq!(
            [0, 1, 10, 11].map(|index| level(&sliders, index)),
            [1., 0.5, 0., 0.5]
        );
    }
}
