//! Shows the windows of the player, and passes on what the pointer and the keyboard do.

use std::sync::Arc;

use gpui::{
    AccessibleAction, Bounds, ClickEvent, Context, Corners, CursorStyle, ExternalPaths, Hsla,
    KeyDownEvent, Keystroke, MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent, Pixels,
    Point, RenderImage, Rgba, Role, ScrollEvent, SharedString, Stateful, Toggled, Window, canvas,
    div, point, prelude::*, px, size,
};

use super::controls::{
    self, Act, Control, Menu, PANES, Page, Pane, Slider, controls, describe, is_shaded, is_shown,
};
use super::draw::{self, Scene, WORDS};
use super::list::{Choice, Order};
use super::settings::{MOST_COLUMNS, MOST_ROWS};
use super::{BLINK, Player};
use crate::skin::can_write;
use crate::skin::canvas::{Canvas, Color, Rect};
use crate::sound::deck::State;
use crate::sound::equalizer::{BANDS, LIMIT};

/// What the pointer holds while its button is down.
#[derive(Clone, Debug)]
pub struct Held {
    /// The window and the control.
    pub what: (Pane, Control),
    place: Rect,
    is_inside: bool,
    /// The new position in the song, from 0 to 1.
    pub value: f64,
    /// Where the pointer was at the start, and the size of the playlist or the row.
    start: (i32, i32),
    before: (i32, i32),
    has_moved: bool,
}

/// A window as it was drawn last, for the graphics card.
#[derive(Default)]
pub struct Shown {
    canvas: Option<Canvas>,
    image: Option<Arc<RenderImage>>,
}

impl Shown {
    pub const fn is_drawn(&self) -> bool {
        self.image.is_some()
    }

    /// Returns the picture for this. It is made again only when something changed.
    fn update(&mut self, canvas: Canvas, scale: f32, window: &mut Window) -> Arc<RenderImage> {
        let width = (canvas.width() as f32 * scale).round() as u32;
        let height = (canvas.height() as f32 * scale).round() as u32;
        let image = self.image.take().filter(|image| {
            let old = image.size(0);
            let is_same = (old.width.0 as u32, old.height.0 as u32) == (width, height)
                && self.canvas.as_ref() == Some(&canvas);
            if !is_same {
                // Only fails for images that are not there.
                let _missing = window.drop_image(Arc::clone(image));
            }
            is_same
        });
        let image = image.unwrap_or_else(|| canvas.render(width, height));
        self.canvas = Some(canvas);
        self.image = Some(Arc::clone(&image));
        image
    }
}

fn hsla([blue, green, red, opacity]: Color) -> Hsla {
    let part = |value| f32::from(value) / 255.;
    Rgba {
        r: part(red),
        g: part(green),
        b: part(blue),
        a: part(opacity),
    }
    .into()
}

impl Player {
    /// The part of the real window where this part of a skin is.
    fn area(&self, pane: Pane, place: Rect) -> Bounds<Pixels> {
        let zoom = controls::zoom(&self.settings);
        let mut places = controls::places(&self.settings);
        let top = places
            .find(|shown| shown.0 == pane)
            .map_or(px(0.), |shown| shown.1.top());
        Bounds::new(
            point(px(place.x as f32 * zoom), top + px(place.y as f32 * zoom)),
            size(
                px(place.width as f32 * zoom),
                px(place.height as f32 * zoom),
            ),
        )
    }

    /// The pixel of a window at this position, which can be outside of it.
    fn pixel(&self, pane: Pane, position: Point<Pixels>) -> (i32, i32) {
        let corner = self.area(pane, Rect::default()).origin;
        let pixel =
            |length: Pixels| (f32::from(length) / controls::zoom(&self.settings)).floor() as i32;
        (pixel(position.x - corner.x), pixel(position.y - corner.y))
    }

    /// The button of the pointer goes down.
    fn press(&mut self, event: &MouseDownEvent, window: &mut Window, cx: &mut Context<Self>) {
        let old_menu = self.menu.as_ref().map(|menu| menu.kind);
        self.close_menu(cx);
        let drawer = self.open.take();
        // Otherwise the keyboard would press what the pointer pressed.
        self.focus.focus(window, cx);
        cx.notify();
        let hit =
            controls::places(&self.settings).find(|(_, place)| place.contains(&event.position));
        let Some((pane, _)) = hit else {
            return;
        };
        self.active = pane;
        let spot = self.pixel(pane, event.position);
        let controls = controls(pane, &self.settings, drawer);
        let found = controls
            .into_iter()
            .enumerate()
            .find(|(_, (_, place))| place.contains(spot));
        let Some((index, (control, place))) = found else {
            return;
        };
        let pointer = Bounds::new(event.position, size(px(1.), px(1.)));
        let row = (control == Control::Rows)
            .then(|| self.row_at(spot))
            .flatten();
        if event.button == MouseButton::Right {
            if let Some(row) = row {
                if !self.list.entries()[row].is_selected {
                    self.list.choose(row, Choice::Only);
                }
                self.show_menu(Menu::Song, pointer, window, cx);
            } else {
                self.show_menu(Menu::Main, pointer, window, cx);
            }
            return;
        }
        if event.button != MouseButton::Left {
            return;
        }
        let mut held = Held {
            what: (pane, control.clone()),
            place,
            is_inside: true,
            value: 0.,
            start: spot,
            before: (self.settings.columns, self.settings.rows),
            has_moved: false,
        };
        match control {
            Control::Title if event.click_count == 2 => self.perform(Act::Shade(pane), window, cx),
            Control::Title => window.start_window_move(),
            Control::Button(Act::Menu(menu)) if old_menu != Some(menu) => {
                self.show_menu(menu, self.area(pane, place), window, cx);
            }
            Control::Button(Act::Menu(_)) => {}
            Control::Drawer(pressed) => self.open = (drawer != Some(pressed)).then_some(pressed),
            Control::Rows => {
                if let Some(row) = row {
                    held.before.1 = row as i32;
                    // Songs that are already selected can be moved together.
                    held.has_moved = !self.press_row(row, event);
                    if event.click_count == 2 {
                        self.perform(Act::PlaySelected, window, cx);
                    } else {
                        self.held = Some(held);
                    }
                } else {
                    self.list.select(|_| false);
                }
            }
            Control::Slider(slider) => {
                self.held = Some(held);
                self.slide(slider, slider.value(place, spot));
            }
            Control::Button(_) | Control::Resize => {
                // The buttons that opened from another one stay until the end.
                let count = drawer.map_or(0, |drawer| drawer.acts().len());
                self.open = drawer.filter(|_| index < count);
                self.held = Some(held);
            }
        }
    }

    /// The row in the list at this pixel.
    fn row_at(&self, spot: (i32, i32)) -> Option<usize> {
        let rows = (0..controls::row_count(&self.settings))
            .map(|index| (index, controls::row(&self.settings, index)));
        let (index, _) = rows.into_iter().find(|(_, place)| place.contains(spot))?;
        Some(self.first_row + index).filter(|row| *row < self.list.entries().len())
    }

    /// Changes the selection. Returns whether that has to wait for the end of the click.
    fn press_row(&mut self, row: usize, event: &MouseDownEvent) -> bool {
        let modifiers = event.modifiers;
        if modifiers.shift {
            self.list.choose(row, Choice::Range);
        } else if modifiers.control {
            self.list.choose(row, Choice::Toggle);
        } else if self.list.entries()[row].is_selected {
            self.list.row = row;
            return true;
        } else {
            self.list.choose(row, Choice::Only);
        }
        false
    }

    /// The pointer moves while its button is down.
    fn drag(&mut self, position: Point<Pixels>, window: &mut Window, cx: &mut Context<Self>) {
        let Some(mut held) = self.held.take() else {
            return;
        };
        let spot = self.pixel(held.what.0, position);
        held.is_inside = held.place.contains(spot);
        let (place, start, before) = (held.place, held.start, held.before);
        match &held.what.1 {
            Control::Slider(slider) => {
                let slider = *slider;
                self.held = Some(held);
                self.slide(slider, slider.value(place, spot));
                cx.notify();
                return;
            }
            Control::Resize => {
                let steps =
                    |distance: i32, step| (f64::from(distance) / f64::from(step)).round() as i32;
                let (right, down) = (
                    steps(spot.0 - start.0, controls::STEP.0),
                    steps(spot.1 - start.1, controls::STEP.1),
                );
                self.settings.columns = (before.0 + right).clamp(0, MOST_COLUMNS);
                self.settings.rows = (before.1 + down).clamp(0, MOST_ROWS);
                self.scroll_to(self.first_row as i64);
                self.fit(window);
            }
            Control::Rows => {
                let height = controls::row(&self.settings, 0).height;
                let row = self.first_row as i32 + (spot.1 - place.y).div_euclid(height);
                while held.before.1 != row && self.list.shift(row > held.before.1) {
                    held.before.1 += (row - held.before.1).signum();
                    held.has_moved = true;
                }
            }
            _ => {}
        }
        self.held = Some(held);
        cx.notify();
    }

    /// The button of the pointer goes up.
    fn release(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(held) = self.held.take() else {
            return;
        };
        self.open = None;
        match held.what.1 {
            Control::Button(act) if held.is_inside => self.perform(act, window, cx),
            Control::Slider(slider) => {
                self.message = None;
                if slider == Slider::Position {
                    self.seek(held.value);
                }
            }
            Control::Rows if held.has_moved => self.plan(),
            Control::Rows => self.list.choose(self.list.row, Choice::Only),
            _ => {}
        }
        cx.notify();
    }

    fn wheel(&mut self, event: &ScrollEvent, window: &mut Window, cx: &mut Context<Self>) {
        let hit =
            controls::places(&self.settings).find(|(_, place)| place.contains(&event.position));
        let Some((pane, _)) = hit else {
            return;
        };
        let up = f32::from(event.delta.pixel_delta(px(20.)).y);
        if up == 0. {
            return;
        }
        let spot = self.pixel(pane, event.position);
        let band = (0..=BANDS).find(|index| controls::band(*index).contains(spot));
        let step = if up > 0. { 1 } else { -1 };
        match (pane, band) {
            (Pane::Equalizer, Some(band)) if !is_shaded(pane, &self.settings) => {
                self.adjust(Slider::Band(band), step);
            }
            (Pane::List, _) => self.scroll_to(self.first_row as i64 - 3 * i64::from(step)),
            _ => self.perform(Act::Louder(4 * step), window, cx),
        }
        cx.notify();
    }

    /// Where the knob of a slider is, from 0 to 1.
    fn value(&self, slider: Slider) -> f64 {
        match slider {
            Slider::Position => match &self.held {
                Some(held) if held.what.1 == Control::Slider(slider) => held.value,
                _ => self
                    .length()
                    .map_or(0., |length| (self.status.seconds / length).min(1.)),
            },
            Slider::Volume => f64::from(self.settings.volume) / 100.,
            Slider::Balance => f64::midpoint(f64::from(self.settings.balance) / 100., 1.),
            Slider::Band(index) => 1. - f64::from(draw::level(&self.settings.sliders, index)),
            Slider::Scroll => {
                let hidden = self
                    .list
                    .entries()
                    .len()
                    .saturating_sub(controls::row_count(&self.settings));
                self.first_row as f64 / hidden.max(1) as f64
            }
        }
    }

    /// What a slider says about its value.
    fn say_value(&self, slider: Slider) -> String {
        match slider {
            Slider::Position => {
                let length = self.length().unwrap_or(0.);
                let value = self.value(slider);
                let time = draw::clock((value * length) as u64);
                format!(
                    "Seek to: {time}/{} ({:.0}%)",
                    draw::clock(length as u64),
                    value * 100.
                )
            }
            Slider::Volume => format!("Volume: {}%", self.settings.volume),
            Slider::Balance => match self.settings.balance {
                0 => "Balance: center".into(),
                left if left < 0 => format!("Balance: {}% left", -left),
                right => format!("Balance: {right}% right"),
            },
            Slider::Band(index) => {
                let level = draw::level(&self.settings.sliders, index);
                let decibels = (level * 2. - 1.) * LIMIT;
                format!("{}: {decibels:+.1} dB", controls::band_name(index))
            }
            Slider::Scroll => format!("Song {}", self.first_row + 1),
        }
    }

    /// Moves a slider to a value from 0 to 1.
    fn slide(&mut self, slider: Slider, value: f64) {
        let whole = |value: f64| (value * 100.).round() as i32;
        match slider {
            Slider::Position => {
                if let Some(held) = &mut self.held {
                    held.value = value;
                }
                if self.length().is_none() || self.status.state == State::Stopped {
                    return;
                }
            }
            Slider::Volume => {
                self.settings.volume = whole(value);
                self.set_volume();
            }
            Slider::Balance => {
                let balance = whole(value.mul_add(2., -1.));
                // The middle is easy to find.
                self.settings.balance = if balance.abs() < 10 { 0 } else { balance };
                self.set_volume();
            }
            Slider::Band(index) => {
                let decibels = (1. - 2. * value as f32) * LIMIT;
                let decibels = if decibels.abs() < 0.3 { 0. } else { decibels };
                let mut sliders = self.settings.sliders;
                match index
                    .checked_sub(1)
                    .and_then(|band| sliders.bands.get_mut(band))
                {
                    Some(band) => *band = decibels,
                    None => sliders.preamp = decibels,
                }
                self.set_sliders(sliders);
            }
            Slider::Scroll => {
                let hidden = self
                    .list
                    .entries()
                    .len()
                    .saturating_sub(controls::row_count(&self.settings));
                self.scroll_to((value * hidden as f64).round() as i64);
                return;
            }
        }
        self.say(self.say_value(slider));
    }

    /// Moves a slider by one step, for the keyboard, the wheel and screen readers.
    fn adjust(&mut self, slider: Slider, step: i32) {
        let step = f64::from(step);
        let value = self.value(slider);
        match slider {
            Slider::Position => {
                self.services
                    .deck
                    .seek(5_f64.mul_add(step, self.status.seconds));
                self.status = self.services.deck.status();
            }
            // The balance moves by 10%, more than what the middle attracts.
            Slider::Volume | Slider::Balance => {
                self.slide(slider, 0.05_f64.mul_add(step, value).clamp(0., 1.));
            }
            Slider::Band(_) => {
                let one = f64::from(1. / (2. * LIMIT));
                self.slide(slider, one.mul_add(-step, value).clamp(0., 1.));
            }
            Slider::Scroll => self.scroll_to(self.first_row as i64 - 3 * step as i64),
        }
    }

    /// Finds what a key means and does it. Returns whether it means something.
    fn type_key(&mut self, key: &Keystroke, window: &mut Window, cx: &mut Context<Self>) -> bool {
        let name = key_name(key);
        if self.menu.is_some() && self.type_in_menu(&name, window, cx) {
            return true;
        }
        let in_list = self.active == Pane::List && !is_shaded(Pane::List, &self.settings);
        if in_list && self.type_in_list(&name) {
            cx.notify();
            return true;
        }
        if self.active == Pane::Equalizer && self.type_in_equalizer(&name) {
            cx.notify();
            return true;
        }
        let menu = match name.as_str() {
            "tab" => {
                window.focus_next(cx);
                return true;
            }
            "shift-tab" => {
                window.focus_prev(cx);
                return true;
            }
            "ctrl-tab" => {
                let shown: Vec<_> = PANES
                    .into_iter()
                    .filter(|pane| is_shown(*pane, &self.settings))
                    .collect();
                let place = shown
                    .iter()
                    .position(|pane| *pane == self.active)
                    .unwrap_or(0);
                self.active = shown[(place + 1) % shown.len()];
                cx.notify();
                return true;
            }
            "escape" => {
                self.open = None;
                cx.notify();
                return true;
            }
            "alt-f" | "menu" | "shift-f10" => Some(Menu::Main),
            "alt-s" => Some(Menu::Skins),
            "s" if self.active == Pane::Equalizer => Some(Menu::Presets),
            _ => None,
        };
        if let Some(menu) = menu {
            let place = self.area(Pane::Main, Rect::new(6, 3, 9, 9));
            self.show_menu(menu, place, window, cx);
            return true;
        }
        let act = act_in(self.active, &name).or_else(|| act(&name, self.active));
        let is_known = act.is_some();
        if let Some(act) = act {
            self.perform(act, window, cx);
        }
        is_known
    }

    fn type_in_menu(&mut self, name: &str, window: &mut Window, cx: &mut Context<Self>) -> bool {
        match (name, &mut self.menu) {
            ("up" | "down", Some(menu)) => menu.step(name == "down", cx),
            ("escape" | "left", _) => self.close_menu(cx),
            ("enter" | "space" | "right", Some(menu)) => {
                let item = menu.row.and_then(|row| menu.items.get(row));
                if let Some(act) = item.map(|item| item.act.clone()) {
                    self.pick(act, window, cx);
                }
            }
            _ => return false,
        }
        cx.notify();
        true
    }

    /// The pointer is over an item of the menu, or left it.
    pub(crate) fn point_at_item(&mut self, row: Option<usize>, cx: &mut Context<Self>) {
        if let Some(menu) = &mut self.menu {
            menu.row = row;
        }
        cx.notify();
    }

    /// Does what an item of the menu means. Some open another menu.
    pub(crate) fn pick(&mut self, act: Act, window: &mut Window, cx: &mut Context<Self>) {
        let place = self
            .menu
            .as_ref()
            .map(|menu| menu.place)
            .unwrap_or_default();
        self.close_menu(cx);
        match act {
            Act::Menu(menu) => self.show_menu(menu, place, window, cx),
            act => self.perform(act, window, cx),
        }
    }

    /// Moves through the playlist.
    fn type_in_list(&mut self, name: &str) -> bool {
        let last = self.list.entries().len().saturating_sub(1);
        let page = controls::row_count(&self.settings).max(1);
        let row = self.list.row;
        let has_choice = self.list.selected().next().is_some();
        let (name, choice) = match name.strip_prefix("shift-") {
            Some(name) => (name, Choice::Range),
            None => (name, Choice::Only),
        };
        // A range goes on from its other end.
        let row = if choice == Choice::Range {
            self.range_end().unwrap_or(row)
        } else {
            row
        };
        let row = match name {
            "up" | "down" if !has_choice => row,
            "up" => row.saturating_sub(1),
            "down" => row + 1,
            "pageup" => row.saturating_sub(page),
            "pagedown" => row + page,
            "home" => 0,
            "end" => last,
            _ => return false,
        };
        self.list.choose(row.min(last), choice);
        self.show_row(row.min(last));
        true
    }

    /// The end of the selection that is not the row where it began.
    fn range_end(&self) -> Option<usize> {
        let entries = self.list.entries();
        let first = entries.iter().position(|entry| entry.is_selected)?;
        let last = entries.iter().rposition(|entry| entry.is_selected)?;
        Some(if first == self.list.row { last } else { first })
    }

    /// The keys 1 to 0 make a band louder, and those below them make it quieter.
    fn type_in_equalizer(&mut self, name: &str) -> bool {
        let find = |keys: [&str; BANDS + 1]| keys.iter().position(|key| *key == name);
        let louder = find(["`", "1", "2", "3", "4", "5", "6", "7", "8", "9", "0"]);
        let quieter = find(["", "q", "w", "e", "r", "t", "y", "u", "i", "o", "p"]);
        let Some((band, step)) = louder
            .map(|band| (band, 1))
            .or(quieter.map(|band| (band, -1)))
        else {
            return false;
        };
        self.adjust(Slider::Band(band), step);
        true
    }

    /// Draws a window, unless it still looks the same.
    fn draw(&mut self, pane: Pane, window: &mut Window) -> Arc<RenderImage> {
        let words = self.words();
        let is_blinking = self.status.state == State::Paused && self.ticks / BLINK % 2 == 1;
        let held = self.held.as_ref().filter(|held| {
            // A slider follows the pointer everywhere.
            held.is_inside || matches!(held.what.1, Control::Slider(_))
        });
        let scene = Scene {
            skin: &self.skin,
            settings: &self.settings,
            status: &self.status,
            list: &self.list,
            has_focus: window.is_window_active() && self.active == pane,
            held: held.map(|held| &held.what),
            open: self.open,
            seconds: (!is_blinking).then_some(self.status.seconds),
            length: self.length(),
            position: self.value(Slider::Position),
            words: &words,
            letter: self.letter,
            bars: &self.bars,
            wave: &self.wave,
            first_row: self.first_row,
        };
        let canvas = draw::draw(pane, &scene);
        let scale = controls::zoom(&self.settings) * window.scale_factor();
        self.shown[pane as usize].update(canvas, scale, window)
    }

    /// Text that the letters of the skin cannot write.
    fn text(
        &self,
        pane: Pane,
        place: Rect,
        words: impl Into<SharedString>,
        color: Color,
    ) -> gpui::Div {
        let area = self.area(pane, place);
        let zoom = controls::zoom(&self.settings);
        div()
            .absolute()
            .left(area.left())
            .top(area.top())
            .w(area.size.width)
            .h(area.size.height)
            .overflow_hidden()
            .whitespace_nowrap()
            .font_family(SharedString::from(self.skin.list.font.clone()))
            .text_size(px(9. * zoom))
            .line_height(area.size.height)
            .text_color(hsla(color))
            .child(words.into())
    }

    /// The songs in the playlist, and the title when it needs other letters.
    fn texts(&self) -> Vec<gpui::Div> {
        let settings = &self.settings;
        let mut texts = Vec::new();
        let words = self.words();
        if !can_write(&words) && !is_shaded(Pane::Main, settings) {
            let words = draw::visible(&words, self.letter, 60);
            let place = Rect::new(WORDS.x, WORDS.y - 3, WORDS.width, WORDS.height + 6);
            texts.push(self.text(Pane::Main, place, words, self.skin.text_color()));
        }
        if !settings.has_list || is_shaded(Pane::List, settings) {
            return texts;
        }
        let current = self.list.current();
        let entries = self.list.entries().iter().enumerate().skip(self.first_row);
        let shown = entries.take(controls::row_count(settings)).enumerate();
        for (index, (row, entry)) in shown {
            let style = &self.skin.list;
            let color = if current == Some(row) {
                style.playing
            } else {
                style.usual
            };
            let time = entry.song.seconds.map(draw::clock).unwrap_or_default();
            let mark = if entry.has_failed { "✗ " } else { "" };
            let words = format!("{mark}{}. {}", row + 1, entry.song.name());
            let place = controls::row(settings, index);
            // The columns of the time have the same width in all rows.
            let wide = if time.len() > 5 { 34 } else { 24 };
            let name = Rect::new(place.x + 2, place.y, place.width - wide - 4, place.height);
            texts.push(self.text(Pane::List, name, words, color).text_ellipsis());
            let time_place = Rect::new(place.right() - wide - 2, place.y, wide, place.height);
            texts.push(self.text(Pane::List, time_place, time, color).text_right());
        }
        texts
    }

    /// What screen readers and the Tab key find at the place of a control.
    fn accessible(
        &self,
        pane: Pane,
        index: usize,
        control: &Control,
        place: Rect,
        cx: &Context<Self>,
    ) -> Option<Stateful<gpui::Div>> {
        let about = describe(control, pane, &self.settings)?;
        let area = self.area(pane, place);
        let element = div()
            .id((pane.name(), index))
            .debug_selector(|| about.name.clone())
            .role(about.role)
            .aria_label(about.name)
            .when_some(about.is_on, |element, on| {
                element.aria_toggled(if on { Toggled::True } else { Toggled::False })
            })
            .absolute()
            .left(area.left())
            .top(area.top())
            .w(area.size.width)
            .h(area.size.height)
            .tab_index(0)
            .border_1()
            .border_color(gpui::transparent_black())
            .focus_visible(|style| style.border_color(gpui::white()));
        Some(match control {
            Control::Slider(slider) => self.accessible_slider(element, *slider, cx),
            Control::Rows => element
                .aria_description(
                    self.list
                        .playing()
                        .map(|entry| entry.song.name())
                        .unwrap_or_default(),
                )
                .children(self.accessible_rows(cx)),
            Control::Button(act) => {
                let act = act.clone();
                let element = element.on_click(cx.listener({
                    let act = act.clone();
                    move |this, event, window, cx| {
                        // The pointer is handled for all windows at once.
                        if matches!(event, ClickEvent::Keyboard(_)) {
                            this.use_control(pane, place, act.clone(), window, cx);
                        }
                    }
                }));
                let entity = cx.entity();
                element.on_a11y_action(AccessibleAction::Click, move |_, window, cx| {
                    entity.update(cx, |this, cx| {
                        this.use_control(pane, place, act.clone(), window, cx)
                    });
                })
            }
            Control::Drawer(drawer) => {
                let drawer = *drawer;
                let element =
                    element
                        .aria_expanded(self.open == Some(drawer))
                        .on_click(cx.listener(move |this, event, _, cx| {
                            if matches!(event, ClickEvent::Keyboard(_)) {
                                this.open = (this.open != Some(drawer)).then_some(drawer);
                                cx.notify();
                            }
                        }));
                let entity = cx.entity();
                element.on_a11y_action(AccessibleAction::Click, move |_, _, cx| {
                    entity.update(cx, |this, cx| {
                        this.open = (this.open != Some(drawer)).then_some(drawer);
                        cx.notify();
                    });
                })
            }
            Control::Title | Control::Resize => element,
        })
    }

    /// A control is used without the pointer.
    fn use_control(
        &mut self,
        pane: Pane,
        place: Rect,
        act: Act,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.open = None;
        match act {
            Act::Menu(menu) => self.show_menu(menu, self.area(pane, place), window, cx),
            act => self.perform(act, window, cx),
        }
    }

    fn accessible_slider(
        &self,
        element: Stateful<gpui::Div>,
        slider: Slider,
        cx: &Context<Self>,
    ) -> Stateful<gpui::Div> {
        let value = self.value(slider);
        let value = if matches!(slider, Slider::Band(_)) {
            1. - value
        } else {
            value
        };
        let step = |step: i32| {
            let entity = cx.entity();
            move |_: Option<&gpui::accesskit::ActionData>, _: &mut Window, cx: &mut gpui::App| {
                entity.update(cx, |this, cx| {
                    this.adjust(slider, step);
                    cx.notify();
                });
            }
        };
        element
            .aria_value(self.say_value(slider))
            .aria_numeric_value((value * 100.).round())
            .aria_min_numeric_value(0.)
            .aria_max_numeric_value(100.)
            .on_a11y_action(AccessibleAction::Increment, step(1))
            .on_a11y_action(AccessibleAction::Decrement, step(-1))
            .on_key_down(cx.listener(move |this, event: &KeyDownEvent, _, cx| {
                let step = match event.keystroke.key.as_str() {
                    "up" | "right" => 1,
                    "down" | "left" => -1,
                    _ => return,
                };
                this.adjust(slider, step);
                cx.stop_propagation();
                cx.notify();
            }))
    }

    fn accessible_rows(&self, cx: &Context<Self>) -> Vec<Stateful<gpui::Div>> {
        let entries = self.list.entries().iter().enumerate().skip(self.first_row);
        let count = self.list.entries().len();
        let rows = entries
            .take(controls::row_count(&self.settings))
            .map(|(row, entry)| {
                let entity = cx.entity();
                let id = entry.id;
                div()
                    .id(row)
                    .role(Role::ListBoxOption)
                    .aria_label(entry.song.name())
                    .aria_selected(entry.is_selected)
                    .aria_position_in_set(row + 1)
                    .aria_size_of_set(count)
                    .on_a11y_action(AccessibleAction::Click, move |_, _, cx| {
                        entity.update(cx, |this, cx| {
                            this.play(id);
                            cx.notify();
                        });
                    })
            });
        rows.collect()
    }
}

/// The name of a key with everything that is held down, such as "ctrl-shift-r".
pub fn key_name(key: &Keystroke) -> String {
    let modifiers = key.modifiers;
    let held = [
        (modifiers.control, "ctrl-"),
        (modifiers.alt, "alt-"),
        (modifiers.shift, "shift-"),
        (modifiers.platform, "super-"),
    ];
    let held = held.into_iter().filter(|held| held.0).map(|held| held.1);
    held.chain([key.key.as_str()]).collect()
}

/// The keys that mean something only in one window.
fn act_in(pane: Pane, name: &str) -> Option<Act> {
    Some(match (pane, name) {
        (Pane::List, "enter") => Act::PlaySelected,
        (Pane::List, "delete") => Act::RemoveSelected,
        (Pane::List, "ctrl-delete") => Act::Crop,
        (Pane::Equalizer, "n") => Act::EqualizerOn,
        (Pane::Equalizer, "a") => Act::Automatic,
        (Pane::Equalizer, "ctrl-s") => Act::Find(Page::Preset),
        _ => return None,
    })
}

/// The keys of Winamp.
fn act(name: &str, active: Pane) -> Option<Act> {
    Some(match name {
        "z" | "4" => Act::Previous,
        "x" | "5" => Act::Play,
        "c" => Act::Pause,
        "v" | "shift-v" => Act::Stop,
        "b" | "6" => Act::Next,
        "left" | "7" => Act::Skip(-5),
        "right" | "9" => Act::Skip(5),
        "up" | "8" => Act::Louder(2),
        "down" | "2" => Act::Louder(-2),
        "s" => Act::Shuffle,
        "r" => Act::Repeat,
        "l" | "0" | "ctrl-l" => Act::Find(Page::Search),
        "shift-l" => Act::Find(Page::Library),
        "j" | "ctrl-j" => Act::Find(Page::Jump),
        "alt-e" => Act::Show(Pane::List),
        "alt-g" => Act::Show(Pane::Equalizer),
        "alt-m" => Act::Minimize,
        "alt-3" => Act::Information,
        "ctrl-d" => Act::DoubleSize,
        "ctrl-w" => Act::Shade(active),
        "ctrl-t" => Act::CountDown,
        "ctrl-p" => Act::Preferences,
        "ctrl-f1" => Act::About,
        "ctrl-v" => Act::Paste,
        "ctrl-q" => Act::Quit,
        "ctrl-a" => Act::SelectAll,
        "ctrl-i" => Act::SelectOthers,
        "ctrl-n" => Act::Clear,
        "ctrl-c" => Act::CopyLinks,
        "ctrl-o" => Act::OpenList,
        "ctrl-s" => Act::SaveList,
        "ctrl-r" => Act::Sort(Order::Reverse),
        "ctrl-shift-r" => Act::Sort(Order::Random),
        "ctrl-shift-1" => Act::Sort(Order::Title),
        "ctrl-shift-2" => Act::Sort(Order::Artist),
        "ctrl-shift-3" => Act::Sort(Order::Length),
        "alt-up" => Act::Shift(false),
        "alt-down" => Act::Shift(true),
        _ => return None,
    })
}

impl Render for Player {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        window.set_client_inset(px(0.));
        let places: Vec<_> = controls::places(&self.settings).collect();
        let images: Vec<_> = places
            .iter()
            .map(|(pane, place)| (self.draw(*pane, window), *place))
            .collect();
        // The open buttons of the playlist are over the text.
        let drawer = self.open.map(|open| {
            let size = controls::size(Pane::List, &self.settings);
            let (first, last) = (open.button(0, size), open.place(size));
            let whole = Rect::new(
                first.x - 3,
                first.y,
                first.width + 3,
                last.bottom() - first.y,
            );
            self.area(Pane::List, whole)
        });
        let above = images.last().cloned().zip(drawer);
        let entity = cx.entity();
        let pictures = canvas(
            |_, _, _| (),
            move |_, (), window, _| {
                for (image, place) in images {
                    // Only fails when the picture is larger than the graphics card allows.
                    let _too_large =
                        window.paint_image(place, place, Corners::default(), image, 0, false);
                }
                listen(&entity, window);
            },
        );
        let over = canvas(
            |_, _, _| (),
            move |_, (), window, _| {
                if let Some(((image, place), part)) = above {
                    let _too_large =
                        window.paint_image(part, place, Corners::default(), image, 0, false);
                }
            },
        );
        let mut accessible = Vec::new();
        for (pane, _) in &places {
            let controls = controls(*pane, &self.settings, self.open);
            let controls = controls.iter().enumerate();
            accessible.extend(controls.filter_map(|(index, (control, place))| {
                self.accessible(*pane, index, control, *place, cx)
            }));
        }
        div()
            .id("player")
            .role(Role::Group)
            .aria_label("YTMusicFS")
            .size_full()
            .relative()
            .track_focus(&self.focus)
            .key_context("Player")
            .cursor(CursorStyle::Arrow)
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                if this.type_key(&event.keystroke, window, cx) {
                    cx.stop_propagation();
                }
            }))
            .on_drop(cx.listener(|this, files: &ExternalPaths, _, cx| {
                for path in files.paths() {
                    this.open_path(path, cx);
                }
            }))
            .child(pictures.absolute().size_full())
            .children(self.texts())
            .child(over.absolute().size_full())
            .children(accessible)
    }
}

/// Listens to the pointer everywhere, because a slider goes on outside of its window.
fn listen(entity: &gpui::Entity<Player>, window: &mut Window) {
    let player = entity.clone();
    window.on_mouse_event(move |event: &MouseDownEvent, phase, window, cx| {
        if phase.capture() {
            player.update(cx, |player, cx| player.press(event, window, cx));
            // It must not reach the controls for screen readers.
            cx.stop_propagation();
        }
    });
    let player = entity.clone();
    window.on_mouse_event(move |event: &MouseMoveEvent, phase, window, cx| {
        if phase.capture() {
            player.update(cx, |player, cx| player.drag(event.position, window, cx));
        }
    });
    let player = entity.clone();
    window.on_mouse_event(move |_: &MouseUpEvent, phase, window, cx| {
        if phase.capture() {
            player.update(cx, |player, cx| player.release(window, cx));
        }
    });
    let player = entity.clone();
    window.on_mouse_event(move |event: &ScrollEvent, phase, window, cx| {
        if phase.capture() {
            player.update(cx, |player, cx| player.wheel(event, window, cx));
        }
    });
}
