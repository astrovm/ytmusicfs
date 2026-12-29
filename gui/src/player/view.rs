//! Shows the windows of the player, and passes on what the pointer and the keyboard do.

use std::sync::Arc;

use gpui::accesskit::{ActionData, Live};
use gpui::{
    AccessibleAction, App, Bounds, Context, Corners, CursorStyle, Entity, ExternalPaths,
    FocusHandle, Hsla, KeyDownEvent, KeyUpEvent, Keystroke, MouseButton, MouseDownEvent,
    MouseMoveEvent, MouseUpEvent, Pixels, Point, RenderImage, Rgba, Role, ScrollEvent,
    SharedString, Size, Stateful, Toggled, Window, canvas, div, point, prelude::*, px, size,
};

use super::controls::{
    self, Act, Control, Key, Menu, PANES, Page, Pane, Slider, describe, is_shaded, is_shown,
};
use super::draw::{self, Scene, WORDS};
use super::list::{Choice, Order};
use super::settings::{ORIGINAL, Wish};
use super::similar::Which;
use super::{BLINK, Player};
use crate::desktop;
use crate::skin::can_write;
use crate::skin::canvas::{Canvas, Color, Rect};
use crate::skin::sprites::LETTER_WIDTH;
use crate::sound::deck::State;
use crate::sound::equalizer::{BANDS, LIMIT};
use crate::theme::Theme;
use crate::visual::show::Step;
use crate::visual::view::VIDEO;
use crate::widgets::announced;

/// How many pixels GPUI makes of one step of a wheel, and how many can be lost on the way.
const NOTCH: f32 = 60.;
const LOST: f32 = 0.5;

/// A lower window has no space for a tip.
const TIP: f32 = 60.;

/// How wide and high the picture of a window can be. Every graphics card can show this.
const LARGEST: f32 = 4096.;

/// What the pointer holds while its button is down.
#[derive(Clone, Debug)]
pub struct Held {
    /// The window and the control.
    pub what: (Pane, Control),
    place: Rect,
    is_inside: bool,
    /// The new value of a slider, from 0 to 1.
    pub value: f64,
    /// Where the pointer was at the start, and the size of the playlist or the row.
    start: (i32, i32),
    before: (i32, i32),
    /// How large everything should be at the start.
    wish: Wish,
    has_moved: bool,
}

impl Held {
    /// What the title says meanwhile. The buttons with one letter need some explanation.
    pub fn words(&self) -> Option<String> {
        let Control::Button(act @ (Act::KeepAbove | Act::Information(_) | Act::Large)) =
            &self.what.1
        else {
            return None;
        };
        Some(act.name(self.what.0).to_owned())
    }
}

/// Tells what is below the pointer.
struct Tip(SharedString);

impl Render for Tip {
    fn render(&mut self, window: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        let theme = Theme::of(window.appearance());
        let card = div()
            .debug_selector(|| format!("Tip: {}", self.0))
            .max_w(px(240.))
            .px_2()
            .py_1()
            .rounded_md()
            .border_1()
            .border_color(theme.border)
            .bg(theme.card)
            .text_color(theme.text);
        // Next to the pointer, and not below it.
        div().p_2().text_sm().child(card.child(self.0.clone()))
    }
}

/// A picture and where it is.
type Placed = (Arc<RenderImage>, Bounds<Pixels>);

/// A window as it was drawn last, for the graphics card.
#[derive(Default)]
pub struct Shown {
    canvas: Option<Canvas>,
    pub(super) image: Option<Arc<RenderImage>>,
}

impl Shown {
    pub const fn is_drawn(&self) -> bool {
        self.image.is_some()
    }

    /// Returns the picture for this, for so much space. It is made again only when something
    /// changed.
    fn update(
        &mut self,
        canvas: Canvas,
        space: Size<Pixels>,
        window: &mut Window,
    ) -> Arc<RenderImage> {
        let wanted = space.map(|length| f32::from(length) * window.scale_factor());
        // The graphics card makes the rest of the way.
        let less = (LARGEST / wanted.width.max(wanted.height)).min(1.);
        let Size { width, height } = wanted.map(|length| (length * less).round() as u32);
        let is_same = |image: &RenderImage| {
            let old = image.size(0);
            (old.width.0 as u32, old.height.0 as u32) == (width, height)
                && self.canvas.as_ref() == Some(&canvas)
        };
        let image = match self.image.take() {
            Some(image) if is_same(&image) => image,
            old => {
                if let Some(old) = old {
                    // Only fails for images that are not there.
                    let _missing = window.drop_image(old);
                }
                canvas.render(width, height)
            }
        };
        self.canvas = Some(canvas);
        self.image = Some(Arc::clone(&image));
        image
    }
}

/// Text over the picture of a window, for which a skin has no letters.
#[derive(Debug, PartialEq)]
pub(super) struct Text {
    pub pane: Pane,
    pub place: Rect,
    pub words: String,
    pub color: Color,
    /// Times are on the right.
    pub is_time: bool,
}

pub(super) fn hsla([blue, green, red, opacity]: Color) -> Hsla {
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
        let shown = places.find(|shown| shown.0 == pane);
        let first = shown.map(|shown| shown.1.origin).unwrap_or_default();
        Bounds::new(
            first + point(px(place.x as f32 * zoom), px(place.y as f32 * zoom)),
            size(
                px(place.width as f32 * zoom),
                px(place.height as f32 * zoom),
            ),
        )
    }

    /// The pixel of a window at this position, which can be outside of it.
    fn pixel(&self, pane: Pane, position: Point<Pixels>) -> (i32, i32) {
        let pixel =
            |length: Pixels| (f32::from(length) / controls::zoom(&self.settings)).floor() as i32;
        let spot = position - self.area(pane, Rect::default()).origin;
        (pixel(spot.x), pixel(spot.y))
    }

    /// The button of the pointer goes down.
    pub(super) fn press(
        &mut self,
        event: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.wake(window, cx);
        let old_menu = self.menu.as_ref().map(|menu| menu.kind);
        self.close_menu(cx);
        let drawer = self.open.take();
        // Otherwise the keyboard would press what the pointer pressed.
        self.focus.focus(window, cx);
        cx.notify();
        let Some(pane) = self.pane_at(event.position) else {
            return;
        };
        self.active = pane;
        let spot = self.pixel(pane, event.position);
        let mut keys = controls::keys(pane, &self.settings, drawer);
        let found = keys.find(|(_, place)| place.contains(spot));
        let is_in_drawer = found.as_ref().is_some_and(|(key, _)| key.is_in_drawer);
        self.pressed = found.as_ref().map(|(key, _)| key.clone());
        let (control, place) = found.map_or((Control::Title, Rect::default()), |(key, place)| {
            (key.control, place)
        });
        let pointer = Bounds::new(event.position, size(px(1.), px(1.)));
        let row = (control == Control::Rows)
            .then(|| self.row_at(spot))
            .flatten();
        if event.button == MouseButton::Right {
            let mut menu = controls::menu_of(&control, pane);
            if let Some(row) = row {
                if !self.list.entries()[row].is_selected {
                    self.list.choose(row, Choice::Only);
                }
                menu = Menu::Song;
            }
            self.show_menu(menu, pointer, window, cx);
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
            before: controls::steps(pane, &self.settings),
            wish: self.settings.wish(),
            has_moved: false,
        };
        match control {
            Control::Title if event.click_count == 2 => self.click(Act::Shade(pane), window, cx),
            Control::Title => {
                self.is_dragged = true;
                window.start_window_move();
            }
            Control::Button(Act::Menu(menu)) if old_menu != Some(menu) => {
                self.show_menu(menu, self.area(pane, place), window, cx);
            }
            Control::Picture if event.click_count == 2 => self.perform(Act::FillScreen, window, cx),
            Control::Button(Act::Menu(_)) | Control::Picture => {}
            Control::Drawer(pressed) => self.open = (drawer != Some(pressed)).then_some(pressed),
            Control::Rows => {
                if let Some(row) = row {
                    held.before.1 = row as i32;
                    // Songs that are already selected can be moved together.
                    held.has_moved = !self.press_row(row, event);
                    if event.click_count == 2 {
                        self.click(Act::PlaySelected, window, cx);
                    } else {
                        self.held = Some(held);
                    }
                } else {
                    self.list.select(|_| false);
                }
            }
            Control::Slider(slider) => {
                held.value = slider.value(place, spot);
                let value = held.value;
                self.held = Some(held);
                self.slide(slider, value);
            }
            Control::Words => {
                held.before.0 = self.letter;
                self.held = Some(held);
            }
            Control::Resize => {
                self.settle(window, cx);
                held.start = self.pixel(Pane::Main, event.position);
                held.before = controls::steps(pane, &self.settings);
                held.wish = self.settings.wish();
                self.held = Some(held);
            }
            Control::Button(_) => {
                // The buttons that opened from another one stay until the end.
                self.open = drawer.filter(|_| is_in_drawer);
                self.held = Some(held);
            }
        }
    }

    /// The control at this position.
    fn key_at(&self, position: Point<Pixels>) -> Option<Key> {
        let pane = self.pane_at(position)?;
        let spot = self.pixel(pane, position);
        let mut keys = controls::keys(pane, &self.settings, self.open);
        let (key, _) = keys.find(|(_, place)| place.contains(spot))?;
        Some(key)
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
        let modifiers = desktop::held(event.modifiers);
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
        if self.pressed.is_some() && self.pressed != self.key_at(position) {
            self.pressed = None;
            cx.notify();
        }
        let Some(mut held) = self.held.take() else {
            return;
        };
        let spot = self.pixel(held.what.0, position);
        held.is_inside = held.place.contains(spot);
        let (place, start, before) = (held.place, held.start, held.before);
        match &held.what.1 {
            Control::Slider(slider) => {
                let slider = *slider;
                held.value = slider.value(place, spot);
                let value = held.value;
                self.held = Some(held);
                self.slide(slider, value);
                cx.notify();
                return;
            }
            Control::Resize => {
                // MilkDrop can go to another place while its size changes.
                let spot = self.pixel(Pane::Main, position);
                let steps =
                    |distance: i32, step| (f64::from(distance) / f64::from(step)).round() as i32;
                let (right, down) = (
                    steps(spot.0 - start.0, controls::STEP.0),
                    steps(spot.1 - start.1, controls::STEP.1),
                );
                // All on the way does not count, and neither does the wheel.
                self.settings.set_wish(held.wish);
                self.settings.clicked = None;
                self.stretch(held.what.0, (before.0 + right, before.1 + down), window);
            }
            Control::Words => self.letter = before.0 - (spot.0 - start.0) / LETTER_WIDTH,
            Control::Rows => {
                let height = controls::row(&self.settings, 0).height;
                let row = self.first_row as i32 + (spot.1 - place.y).div_euclid(height);
                while let step @ (-1 | 1) = (row - held.before.1).signum()
                    && self.list.shift(step == 1)
                {
                    held.before.1 += step;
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
        self.wake(window, cx);
        self.is_dragged = false;
        let Some(held) = self.held.take() else {
            return;
        };
        self.open = None;
        self.stay_on_screen();
        match held.what.1 {
            Control::Button(act) if held.is_inside => self.click(act, window, cx),
            Control::Slider(slider) => {
                self.message = None;
                if slider == Slider::Position {
                    self.seek_part(held.value);
                }
            }
            Control::Rows if held.has_moved => self.plan(),
            Control::Rows => self.list.choose(self.list.row, Choice::Only),
            _ => {}
        }
        cx.notify();
    }

    fn wheel(&mut self, event: &ScrollEvent, window: &mut Window, cx: &mut Context<Self>) {
        self.wake(window, cx);
        let Some(pane) = self.pane_at(event.position) else {
            return;
        };
        // A touchpad sends many small movements.
        self.wheel += f32::from(event.delta.pixel_delta(px(20.)).y);
        let steps = ((self.wheel.abs() + LOST) / NOTCH).floor() * self.wheel.signum();
        self.wheel -= steps * NOTCH;
        let step = steps as i32;
        if step == 0 {
            return;
        }
        let spot = self.pixel(pane, event.position);
        let band = (0..=BANDS).find(|index| controls::band(*index).contains(spot));
        match (pane, band) {
            (Pane::Equalizer, Some(band)) => self.adjust(Slider::Band(band), step),
            (Pane::List, _) => self.scroll_to(self.first_row as i64 - 3 * i64::from(step)),
            _ => self.click(Act::Louder(4 * step), window, cx),
        }
        cx.notify();
    }

    /// Where the knob of a slider is, from 0 to 1.
    pub(super) fn value(&self, slider: Slider) -> f64 {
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
    pub(super) fn say_value(&self, slider: Slider) -> String {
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
                left @ ..=-1 => format!("Balance: {}% left", -left),
                right => format!("Balance: {right}% right"),
            },
            Slider::Band(index) => {
                let decibels = self.decibels(index);
                format!("{}: {decibels:+.1} dB", controls::band_name(index))
            }
            Slider::Scroll => format!("Song {}", self.first_row + 1),
        }
    }

    fn decibels(&self, band: usize) -> f32 {
        (draw::level(&self.settings.sliders, band) * 2. - 1.) * LIMIT
    }

    /// The value of a slider, the lowest and the highest one. On Linux, screen readers only get
    /// these numbers and not the words.
    fn numbers(&self, slider: Slider) -> [f64; 3] {
        match slider {
            Slider::Balance => [self.settings.balance.into(), -100., 100.],
            Slider::Band(index) => {
                let tenths = (self.decibels(index) * 10.).round();
                [f64::from(tenths) / 10., f64::from(-LIMIT), LIMIT.into()]
            }
            _ => [(self.value(slider) * 100.).round(), 0., 100.],
        }
    }

    /// Moves a slider to a value from 0 to 1.
    pub(super) fn slide(&mut self, slider: Slider, value: f64) {
        let whole = |value: f64| (value * 100.).round() as i32;
        match slider {
            Slider::Position => {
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
                let is_middle = decibels.abs() < LIMIT / 32.;
                let decibels = if is_middle { 0. } else { decibels };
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
    pub(super) fn adjust(&mut self, slider: Slider, step: i32) {
        let step = f64::from(step);
        let value = self.value(slider);
        match slider {
            Slider::Position => {
                self.follow();
                self.seek(5_f64.mul_add(step, self.status.seconds));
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

    /// Moves the slider that the user is at. It says its value itself.
    fn adjust_here(&mut self, slider: Slider, step: i32) {
        self.adjust(slider, step);
        if let Some(message) = &mut self.message {
            message.is_known = true;
        }
    }

    /// Gives the playlist or MilkDrop this many steps more than the smallest size.
    fn stretch(&mut self, pane: Pane, steps: (i32, i32), window: &mut Window) {
        self.settings.stretch(pane, steps);
        self.scroll_to(self.first_row as i64);
        self.fit(window);
    }

    /// Finds what a key means and does it. Returns whether it means something.
    fn type_key(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        let name = key_name(&event.keystroke);
        let is_button = |key: &Key| {
            matches!(
                key.control,
                Control::Button(_) | Control::Drawer(_) | Control::Picture
            )
        };
        let presses = ["enter", "space"].contains(&name.as_str());
        if presses && self.focused(window).is_some_and(is_button) {
            // It presses that one.
            return false;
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
                self.focus.focus(window, cx);
                cx.notify();
                return true;
            }
            "escape" => {
                self.close_drawer(window, cx);
                cx.notify();
                return true;
            }
            "alt-f" => Some((Menu::Main, Pane::Main)),
            "menu" | "shift-f10" => Some(match self.active {
                Pane::Milkdrop => (Menu::Milkdrop, Pane::Milkdrop),
                Pane::List => (Menu::Song, Pane::List),
                Pane::Equalizer => (Menu::Presets, Pane::Equalizer),
                Pane::Main => (Menu::Main, Pane::Main),
            }),
            "alt-s" => Some((Menu::Skins, Pane::Main)),
            "s" if self.active == Pane::Equalizer => Some((Menu::Presets, Pane::Equalizer)),
            _ => None,
        };
        if let Some((menu, pane)) = menu {
            let place = self.area(pane, Rect::new(6, 3, 9, 9));
            self.show_menu(menu, place, window, cx);
            return true;
        }
        let more = more_steps(self.active, &name);
        // Nobody would see it on a title.
        let more = more.filter(|_| !is_shaded(self.active, &self.settings));
        if let Some((right, down)) = more {
            self.settle(window, cx);
            let (columns, rows) = controls::steps(self.active, &self.settings);
            self.stretch(self.active, (columns + right, rows + down), window);
            cx.notify();
            return true;
        }
        let act = act_in(self.active, &name).or_else(|| act(&name, self.active));
        let Some(act) = act else {
            return false;
        };
        let is_held = event.is_held || self.key.as_ref() == Some(&name);
        let is_wanted = !is_held || !act.asks();
        self.key = act.asks().then_some(name).and_then(desktop::held_key);
        if is_wanted {
            self.perform(act, window, cx);
        }
        true
    }

    /// The control that has the keyboard, unless it is the player itself.
    pub(super) fn focused(&self, window: &Window) -> Option<&Key> {
        let mut focuses = self.focuses.iter();
        let focused = focuses.find(|(_, focus)| focus.is_focused(window))?;
        Some(&focused.0)
    }

    fn focus_of(&mut self, key: Key, cx: &App) -> FocusHandle {
        if let Some((_, focus)) = self.focuses.iter().find(|known| known.0 == key) {
            return focus.clone();
        }
        let focus = cx.focus_handle().tab_stop(true);
        self.focuses.push((key, focus.clone()));
        focus
    }

    /// The window of the control with the keyboard also gets the other keys. When the control is
    /// gone, the player has the keyboard again.
    fn follow_focus(&mut self, shown: &[(Key, Rect)], window: &mut Window, cx: &mut App) {
        let Some(key) = self.focused(window) else {
            return;
        };
        if shown.iter().any(|shown| shown.0 == *key) {
            self.active = key.pane;
        } else {
            self.focus.focus(window, cx);
        }
    }

    /// Hides the buttons that opened from another one, which gets the keyboard back from them.
    fn close_drawer(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let drawer = self.open.take();
        let is_inside = self.focused(window).is_some_and(|key| key.is_in_drawer);
        if let Some(drawer) = drawer.filter(|_| is_inside) {
            let button = Key {
                pane: Pane::List,
                control: Control::Drawer(drawer),
                is_in_drawer: false,
            };
            self.focus_of(button, cx).focus(window, cx);
        }
    }

    fn type_in_menu(&mut self, name: &str, window: &mut Window, cx: &mut Context<Self>) -> bool {
        let Some(menu) = &mut self.menu else {
            return false;
        };
        match name {
            "up" | "down" => menu.step(name == "down", cx),
            "escape" | "left" if !menu.trail.is_empty() => self.pick(Act::Back, window, cx),
            "escape" => self.close_menu(cx),
            "left" => {}
            "enter" | "space" | "right" => {
                let item = menu.row.and_then(|row| menu.items.get(row));
                let act = item.map(|item| item.act.clone());
                let opens = matches!(act, Some(Act::Menu(_)));
                if let Some(act) = act.filter(|_| opens || name != "right") {
                    self.pick(act, window, cx);
                }
                // The first one is the way back.
                if let Some(menu) = self.menu.as_mut().filter(|_| opens) {
                    menu.row = Some(1);
                }
            }
            _ => return false,
        }
        cx.notify();
        true
    }

    /// An item of the menu is below the pointer, which is at this place or did not say.
    pub(crate) fn point_at_item(
        &mut self,
        row: usize,
        place: Option<Point<Pixels>>,
        cx: &mut Context<Self>,
    ) {
        let menu = self.menu.as_mut();
        if menu.is_some_and(|menu| menu.point_at(row, place)) {
            cx.notify();
        }
    }

    /// The pointer has left the menu.
    pub(crate) fn point_at_nothing(&mut self, cx: &mut Context<Self>) {
        if let Some(menu) = &mut self.menu {
            // GPUI still has the last place of the pointer in the menu.
            (menu.row, menu.is_pointing) = (None, false);
        }
        cx.notify();
    }

    /// Does what an item of the menu means. Some open another menu.
    pub(crate) fn pick(&mut self, act: Act, window: &mut Window, cx: &mut Context<Self>) {
        let Some(open) = &self.menu else {
            // The desktop closed it.
            return;
        };
        let (old, place, mut trail) = (open.kind, open.place, open.trail.clone());
        self.close_menu(cx);
        let next = match act {
            Act::Menu(menu) => {
                trail.push(old);
                Some(menu)
            }
            Act::Back => trail.pop(),
            act => return self.perform(act, window, cx),
        };
        if let Some(next) = next {
            self.open_menu(next, trail, place, window, cx);
        }
        // Someone who comes back is where they were.
        if let Some(menu) = &mut self.menu {
            let act = Act::Menu(old);
            menu.row = menu.items.iter().position(|item| item.act == act);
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
    fn draw(
        &mut self,
        pane: Pane,
        space: Size<Pixels>,
        window: &mut Window,
        cx: &App,
    ) -> Arc<RenderImage> {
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
            is_video: self.is_video(cx),
        };
        let canvas = draw::draw(pane, &scene);
        self.shown[pane as usize].update(canvas, space, window)
    }

    /// The newest picture of MilkDrop and its place, or why there is none. It asks for the next one.
    fn picture(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> (Option<Placed>, Option<Stateful<gpui::Div>>) {
        if !is_shown(Pane::Milkdrop, &self.settings) {
            self.seen.update(None, window);
            return (None, None);
        }
        let place = self.area(Pane::Milkdrop, controls::picture(&self.settings));
        // It would look soft between the pixels of the screen.
        let scale = window.scale_factor();
        let edge = |length: Pixels| px((f32::from(length) * scale).round() / scale);
        let place = Bounds::from_corners(place.origin.map(edge), place.bottom_right().map(edge));
        let space = place.size.map(|length| f32::from(length) * scale);
        let stay = self.settings.stay;
        let hidden = self.settings.hidden_presets.clone();
        let film = self.film(cx);
        film.update(cx, |film, cx| film.draw(space, stay, hidden, cx));
        let film = film.read(cx);
        let trouble = film.trouble().map(|trouble| {
            div()
                .id("trouble")
                .debug_selector(|| "Trouble".into())
                .role(Role::Alert)
                .aria_label(trouble.clone())
                .absolute()
                .left(place.left())
                .top(place.top())
                .w(place.size.width)
                .h(place.size.height)
                .overflow_hidden()
                .p_2()
                .text_sm()
                .text_color(hsla(self.skin.list.usual))
                .child(trouble)
        });
        let shot = self.seen.update(Some(film), window);
        let picture = shot.map(|shot| (Arc::clone(&shot.image), shot.place(place)));
        (picture, trouble)
    }

    /// The songs in the playlist, and the title when the skin has no letters for it.
    pub(super) fn texts(&self) -> Vec<Text> {
        let settings = &self.settings;
        let mut texts = Vec::new();
        let words = self.words();
        if !can_write(&words) && !is_shaded(Pane::Main, settings) {
            texts.push(Text {
                pane: Pane::Main,
                place: Rect::new(WORDS.x, WORDS.y - 3, WORDS.width, WORDS.height + 6),
                words: draw::visible(&words, self.letter, 60),
                color: self.skin.text_color(),
                is_time: false,
            });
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
            let place = controls::row(settings, index);
            // The columns of the time have the same width in all rows.
            let wide = if time.len() > 5 { 34 } else { 24 };
            texts.push(Text {
                pane: Pane::List,
                place: Rect::new(place.x + 2, place.y, place.width - wide - 4, place.height),
                words: format!("{mark}{}. {}", row + 1, entry.song.name()),
                color,
                is_time: false,
            });
            texts.push(Text {
                pane: Pane::List,
                place: Rect::new(place.right() - wide - 2, place.y, wide, place.height),
                words: time,
                color,
                is_time: true,
            });
        }
        texts
    }

    fn write(&self, text: Text) -> gpui::Div {
        let area = self.area(text.pane, text.place);
        let letters = self.area(text.pane, Rect::new(0, 0, 0, 9)).size.height;
        div()
            .debug_selector(|| text.words.clone())
            .absolute()
            .left(area.left())
            .top(area.top())
            .w(area.size.width)
            .h(area.size.height)
            .overflow_hidden()
            .whitespace_nowrap()
            .font_family(SharedString::from(self.skin.list.font.clone()))
            .text_size(letters)
            .line_height(area.size.height)
            .text_color(hsla(text.color))
            .map(|line| {
                if text.is_time {
                    line.text_right()
                } else {
                    line.text_ellipsis()
                }
            })
            .child(text.words)
    }

    /// The part of the playlist with its open buttons, which are over the text.
    pub(super) fn above(
        &self,
        places: &[(Pane, Bounds<Pixels>)],
        images: &[Placed],
    ) -> Option<(Placed, Bounds<Pixels>)> {
        let open = self.open?;
        let list = places.iter().position(|(pane, _)| *pane == Pane::List)?;
        let size = controls::size(Pane::List, &self.settings);
        let part = self.area(Pane::List, open.whole(size));
        Some((images[list].clone(), part))
    }

    /// What screen readers and the Tab key find at the place of a control.
    fn accessible(
        &mut self,
        key: Key,
        place: Rect,
        cx: &Context<Self>,
    ) -> Option<Stateful<gpui::Div>> {
        let (pane, control) = (key.pane, key.control.clone());
        let about = describe(&control, pane, &self.settings)?;
        let area = self.area(pane, place);
        // The open buttons of the playlist are over others. In a title there is no space.
        let is_covered = pane == Pane::List && self.open.is_some() && !key.is_in_drawer;
        let is_tiny = controls::whole(&self.settings).height < px(TIP);
        let is_quiet = is_covered || is_tiny || self.pressed.as_ref() == Some(&key);
        let tip = controls::tip(&control, pane, &self.settings).filter(|_| !is_quiet);
        let element = div()
            .id(format!("{key:?}"))
            .track_focus(&self.focus_of(key, cx))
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
            .border_1()
            .border_color(gpui::transparent_black())
            .focus_visible(|style| style.border_color(gpui::white()))
            .when_some(tip, |element, tip| {
                let tip = SharedString::from(tip);
                element.tooltip(move |_, cx| cx.new(|_| Tip(tip.clone())).into())
            });
        Some(match control {
            Control::Slider(slider) => self.accessible_slider(element, slider, cx),
            // The others have no name, and are not here.
            Control::Rows | Control::Title | Control::Words | Control::Resize => element
                .aria_description(
                    self.list
                        .playing()
                        .map(|entry| entry.song.name())
                        .unwrap_or_default(),
                )
                .children(self.accessible_rows(cx)),
            Control::Picture => {
                let film = self.film.as_ref();
                element
                    .when(self.is_video(cx), |element| element.aria_label(VIDEO))
                    .aria_description(film.map_or("", |film| film.read(cx).preset))
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.perform(Act::FillScreen, window, cx);
                    }))
            }
            // The pointer never gets here, not even the one that a screen reader moves. This is for
            // the keyboard.
            Control::Button(act) => element.on_click(cx.listener(move |this, _, window, cx| {
                this.use_control(pane, place, act.clone(), window, cx);
            })),
            Control::Drawer(drawer) => {
                element
                    .aria_expanded(self.open == Some(drawer))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.open = (this.open != Some(drawer)).then_some(drawer);
                        cx.notify();
                    }))
            }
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
        self.close_drawer(window, cx);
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
        let [value, lowest, highest] = self.numbers(slider);
        let step = |action| (action, step_with(cx.entity(), slider, action));
        let (up, more) = step(AccessibleAction::Increment);
        let (down, less) = step(AccessibleAction::Decrement);
        element
            .aria_value(self.say_value(slider))
            .aria_numeric_value(value)
            .aria_min_numeric_value(lowest)
            .aria_max_numeric_value(highest)
            .on_a11y_action(up, more)
            .on_a11y_action(down, less)
            .on_key_down(cx.listener(move |this, event: &KeyDownEvent, _, cx| {
                let step = match event.keystroke.key.as_str() {
                    "up" | "right" => 1,
                    "down" | "left" => -1,
                    _ => return,
                };
                this.adjust_here(slider, step);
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
                div()
                    .id(row)
                    .role(Role::ListBoxOption)
                    .aria_label(entry.song.name())
                    .aria_selected(entry.is_selected)
                    .aria_position_in_set(row + 1)
                    .aria_size_of_set(count)
                    .on_a11y_action(AccessibleAction::Click, play_with(cx.entity(), entry.id))
            });
        rows.collect()
    }
}

/// Moves a slider for a screen reader.
pub(super) fn step_with(
    player: Entity<Player>,
    slider: Slider,
    action: AccessibleAction,
) -> impl Fn(Option<&ActionData>, &mut Window, &mut App) {
    let step = if action == AccessibleAction::Increment {
        1
    } else {
        -1
    };
    move |_, _, cx| {
        player.update(cx, |player, cx| {
            player.adjust_here(slider, step);
            cx.notify();
        });
    }
}

/// Plays a song of the playlist for a screen reader.
pub(super) fn play_with(
    player: Entity<Player>,
    id: u64,
) -> impl Fn(Option<&ActionData>, &mut Window, &mut App) {
    move |_, _, cx| {
        player.update(cx, |player, cx| {
            player.play(id);
            cx.notify();
        });
    }
}

/// The name of a key with everything that is held down, such as "ctrl-shift-r".
pub fn key_name(key: &Keystroke) -> String {
    let modifiers = desktop::held(key.modifiers);
    let held = [
        (modifiers.control, "ctrl-"),
        (modifiers.alt, "alt-"),
        (modifiers.shift, "shift-"),
        (modifiers.platform, "super-"),
    ];
    let held = held.into_iter().filter(|held| held.0).map(|held| held.1);
    held.chain([key.key.as_str()]).collect()
}

/// The keys that do the same as pulling a corner: how many steps they add to the right and down.
fn more_steps(pane: Pane, name: &str) -> Option<(i32, i32)> {
    let has_corner = matches!(pane, Pane::List | Pane::Milkdrop);
    let arrow = name.strip_prefix("ctrl-shift-").filter(|_| has_corner)?;
    Some(match arrow {
        "left" => (-1, 0),
        "right" => (1, 0),
        "up" => (0, -1),
        "down" => (0, 1),
        _ => return None,
    })
}

/// The keys that mean something only in one window.
pub(super) fn act_in(pane: Pane, name: &str) -> Option<Act> {
    Some(match (pane, name) {
        (Pane::List, "enter") => Act::PlaySelected,
        (Pane::List, "shift-enter") => Act::PlayNext,
        (Pane::List, "delete") => Act::RemoveSelected,
        (Pane::List, "alt-3") => Act::Information(Which::Selected),
        (Pane::List, "ctrl-delete") => Act::Crop,
        (Pane::Equalizer, "n") => Act::EqualizerOn,
        (Pane::Equalizer, "a") => Act::Automatic,
        (Pane::Equalizer, "ctrl-s") => Act::Find(Page::Preset),
        (Pane::Milkdrop, "space") => Act::Step(Step::Next),
        (Pane::Milkdrop, "backspace") => Act::Step(Step::Previous),
        (Pane::Milkdrop, "h") => Act::Step(Step::Cut),
        (Pane::Milkdrop, "f11" | "alt-enter") => Act::FillScreen,
        _ => return None,
    })
}

/// The keys of Winamp.
pub fn act(name: &str, active: Pane) -> Option<Act> {
    Some(match name {
        "z" | "4" => Act::Previous,
        "x" | "5" => Act::Play,
        "c" => Act::Pause,
        "v" => Act::Stop,
        "shift-v" => Act::FadeOut,
        // Winamp has Ctrl+V for this, which pastes everywhere else.
        "ctrl-shift-v" => Act::StopAfter,
        "b" | "6" => Act::Next,
        "left" | "7" => Act::Skip(-5),
        "right" | "9" => Act::Skip(5),
        "ctrl-z" => Act::First,
        "1" => Act::Songs(-10),
        "3" => Act::Songs(10),
        "up" | "8" => Act::Louder(2),
        "down" | "2" => Act::Louder(-2),
        "s" => Act::Shuffle,
        "r" => Act::Repeat,
        "l" | "0" | "ctrl-l" => Act::Find(Page::Search),
        "shift-l" => Act::Find(Page::Library),
        "m" => Act::Find(Page::Mixes),
        "ctrl-shift-m" => Act::Mix(Which::Playing),
        "ctrl-shift-l" => Act::Like,
        "j" => Act::Find(Page::Jump),
        "ctrl-j" => Act::Find(Page::Time),
        "alt-e" => Act::Show(Pane::List),
        "alt-g" => Act::Show(Pane::Equalizer),
        "alt-m" => Act::Minimize,
        "alt-3" => Act::Information(Which::Playing),
        "ctrl-d" => Act::Large,
        // The key with + can need Shift, and still be called =.
        "ctrl-+" | "ctrl-=" | "ctrl-shift-+" | "ctrl-shift-=" => Act::Grow(true),
        "ctrl--" => Act::Grow(false),
        "ctrl-0" => Act::Size(ORIGINAL),
        "ctrl-w" => Act::Shade(active),
        "ctrl-t" => Act::CountDown,
        "ctrl-shift-k" => Act::Show(Pane::Milkdrop),
        "alt-v" => Act::Video,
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
        // The key with 1, 2 or 3 together with Shift is another letter, not the same everywhere.
        "ctrl-shift-1" | "ctrl-!" => Act::Sort(Order::Title),
        "ctrl-shift-2" | "ctrl-@" | "ctrl-\"" => Act::Sort(Order::Artist),
        "ctrl-shift-3" | "ctrl-#" | "ctrl-·" | "ctrl-£" | "ctrl-§" => Act::Sort(Order::Length),
        "alt-up" => Act::Shift(false),
        "alt-down" => Act::Shift(true),
        _ => return None,
    })
}

impl Render for Player {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        window.set_client_inset(px(0.));
        let places: Vec<_> = controls::places(&self.settings).collect();
        let controls = places
            .iter()
            .flat_map(|(pane, _)| controls::keys(*pane, &self.settings, self.open));
        let controls: Vec<_> = controls.collect();
        self.follow_focus(&controls, window, cx);
        let images: Vec<_> = places
            .iter()
            .map(|(pane, place)| (self.draw(*pane, place.size, window, cx), *place))
            .collect();
        let above = self.above(&places, &images);
        let (picture, trouble) = self.picture(window, cx);
        let entity = cx.entity();
        let pictures = canvas(
            |_, _, _| (),
            move |_, (), window, _| {
                for (image, place) in images {
                    // Only fails when the picture is larger than the graphics card allows.
                    let _too_large =
                        window.paint_image(place, place, Corners::default(), image, 0, false);
                }
                if let Some((image, place)) = picture {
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
        let accessible = controls
            .into_iter()
            .filter_map(|(key, place)| self.accessible(key, place, cx));
        let accessible: Vec<_> = accessible.collect();
        let message = self.message.as_ref().filter(|message| !message.is_known);
        let message = message.map(|message| {
            let status = div()
                .id("message")
                .role(Role::Status)
                .aria_label(message.words.clone());
            announced(status, Live::Polite)
        });
        div()
            .id("player")
            .role(Role::Group)
            .aria_label("YTMusicFS")
            .size_full()
            .relative()
            .track_focus(&self.focus)
            .key_context("Player")
            .cursor(CursorStyle::Arrow)
            // Before the control that has the keyboard.
            .capture_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                if this.type_in_menu(&key_name(&event.keystroke), window, cx) {
                    cx.stop_propagation();
                }
            }))
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                if this.type_key(event, window, cx) {
                    cx.stop_propagation();
                }
            }))
            .on_key_up(cx.listener(|this, _: &KeyUpEvent, _, _| this.key = None))
            .on_drop(cx.listener(|this, files: &ExternalPaths, _, cx| {
                for path in files.paths() {
                    this.open_path(path, cx);
                }
            }))
            .child(pictures.absolute().size_full())
            .children(self.texts().into_iter().map(|text| self.write(text)))
            .children(trouble)
            .child(over.absolute().size_full())
            .children(accessible)
            .children(message)
    }
}

/// Listens to the pointer everywhere, because a slider goes on outside of its window.
fn listen(entity: &Entity<Player>, window: &mut Window) {
    let player = entity.clone();
    window.on_mouse_event(move |event: &MouseDownEvent, _, window, cx| {
        player.update(cx, |player, cx| player.press(event, window, cx));
        // It must not reach the controls for screen readers.
        cx.stop_propagation();
    });
    let player = entity.clone();
    window.on_mouse_event(move |event: &MouseMoveEvent, phase, window, cx| {
        if phase.capture() {
            player.update(cx, |player, cx| {
                if player.is_dragged && event.pressed_button.is_none() {
                    player.is_dragged = false;
                    // The pointer can also pass by while someone uses another program.
                    if window.is_window_active() {
                        player.wake(window, cx);
                    }
                }
                player.drag(event.position, window, cx);
            });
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
