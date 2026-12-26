//! What can be pressed in the windows, and where it is. All places are those of Winamp 2.

use std::path::PathBuf;

use gpui::{Bounds, Pixels, Role, point, px};

use super::list::Order;
use super::settings::{BarStyle, Picture, Settings, WaveStyle};
use crate::skin::canvas::Rect;
use crate::sound::equalizer::{BANDS, LIMIT};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pane {
    Main,
    Equalizer,
    List,
}

impl Pane {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::Equalizer => "equalizer",
            Self::List => "playlist",
        }
    }
}

pub const PANES: [Pane; 3] = [Pane::Main, Pane::Equalizer, Pane::List];

/// Pages of the window that finds music.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Page {
    #[default]
    Search,
    Library,
    /// Songs in the playlist.
    Jump,
    /// The name of a new equalizer preset.
    Preset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Menu {
    Main,
    Playback,
    Options,
    Skins,
    Pictures,
    Presets,
    Remove,
    Sort,
    Misc,
    /// For the selected songs.
    Song,
}

/// Everything that a button, a menu or a key does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Act {
    Previous,
    Play,
    /// Plays the first one of the selected songs.
    PlaySelected,
    Pause,
    Stop,
    Next,
    /// Goes this many seconds forward or back.
    Skip(i32),
    /// Makes it this much louder.
    Louder(i32),
    /// Moves the visible part of the playlist by this many rows.
    Scroll(i32),
    Shuffle,
    Repeat,
    CountDown,
    Show(Pane),
    Shade(Pane),
    DoubleSize,
    Minimize,
    Quit,
    /// The menu of the desktop, which can keep the window above the others.
    DesktopMenu,
    About,
    /// Opens the page of the chosen song, or of the one that plays.
    Information,
    CopyLinks,
    /// Opens a link from the clipboard.
    Paste,
    Find(Page),
    Preferences,
    Menu(Menu),
    EqualizerOn,
    Automatic,
    /// Moves all bands to this level in decibels.
    Level(i8),
    Preset(String),
    ForgetPreset(String),
    KeepForSong,
    ForgetForSong,
    Skin(Option<PathBuf>),
    OpenSkin,
    MoreSkins,
    NextPicture,
    Picture(Picture),
    Bars(BarStyle),
    Wave(WaveStyle),
    ThinBars,
    Peaks,
    Clear,
    RemoveSelected,
    Crop,
    RemoveRepeated,
    RemoveFailed,
    SelectAll,
    SelectNone,
    SelectOthers,
    Sort(Order),
    /// Moves the selected songs down or up.
    Shift(bool),
    SaveList,
    OpenList,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Slider {
    Position,
    Volume,
    Balance,
    /// The preamplifier is the first one.
    Band(usize),
    Scroll,
}

/// The buttons at the bottom of the playlist open more buttons.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Drawer {
    Add,
    Remove,
    Select,
    Misc,
    Files,
}

pub const DRAWERS: [Drawer; 5] = [
    Drawer::Add,
    Drawer::Remove,
    Drawer::Select,
    Drawer::Misc,
    Drawer::Files,
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Control {
    Button(Act),
    Slider(Slider),
    /// Moves the window. Twice shows only the title, or everything again.
    Title,
    Drawer(Drawer),
    Rows,
    Resize,
}

impl Drawer {
    /// What its buttons do, from top to bottom.
    #[must_use]
    pub const fn acts(self) -> &'static [Act] {
        match self {
            Self::Add => &[
                Act::Find(Page::Search),
                Act::Find(Page::Library),
                Act::Paste,
            ],
            Self::Remove => &[
                Act::Menu(Menu::Remove),
                Act::Clear,
                Act::Crop,
                Act::RemoveSelected,
            ],
            Self::Select => &[Act::SelectOthers, Act::SelectNone, Act::SelectAll],
            Self::Misc => &[
                Act::Menu(Menu::Sort),
                Act::Information,
                Act::Menu(Menu::Misc),
            ],
            Self::Files => &[Act::Clear, Act::SaveList, Act::OpenList],
        }
    }

    /// Where its button is.
    #[must_use]
    pub const fn place(self, (width, height): (i32, i32)) -> Rect {
        let x = match self {
            Self::Add => 14,
            Self::Remove => 43,
            Self::Select => 72,
            Self::Misc => 101,
            Self::Files => width - 44,
        };
        Rect::new(x, height - 30, 22, 18)
    }

    /// Where one of its buttons is while it is open.
    #[must_use]
    pub const fn button(self, index: usize, size: (i32, i32)) -> Rect {
        let place = self.place(size);
        let above = (self.acts().len() - 1 - index) as i32;
        Rect::new(place.x, place.y - above * 18, 22, 18)
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Add => "Add",
            Self::Remove => "Remove",
            Self::Select => "Select",
            Self::Misc => "More",
            Self::Files => "Playlist files",
        }
    }
}

const TITLE: i32 = 14;
/// The size of the main window, of the equalizer and of the smallest playlist.
pub const SIZE: (i32, i32) = (275, 116);
/// How much the playlist grows in one step.
pub const STEP: (i32, i32) = (25, 29);
const ROW: i32 = 13;
/// The rows begin and end this far from the edges of the playlist.
const ROWS: Rect = Rect::new(12, 23, 32, 64);

#[must_use]
pub const fn is_shown(pane: Pane, settings: &Settings) -> bool {
    match pane {
        Pane::Main => true,
        Pane::Equalizer => settings.has_equalizer,
        Pane::List => settings.has_list,
    }
}

#[must_use]
pub const fn is_shaded(pane: Pane, settings: &Settings) -> bool {
    settings.shades[pane as usize]
}

/// How many pixels of a skin a window has.
#[must_use]
pub fn size(pane: Pane, settings: &Settings) -> (i32, i32) {
    let (width, height) = if pane == Pane::List {
        let (right, down) = (settings.columns * STEP.0, settings.rows * STEP.1);
        (SIZE.0 + right, SIZE.1 + down)
    } else {
        SIZE
    };
    let is_shaded = is_shaded(pane, settings);
    (width, if is_shaded { TITLE } else { height })
}

/// How large a pixel of the skin is.
#[must_use]
pub fn zoom(settings: &Settings) -> f32 {
    if settings.is_double == Some(false) {
        1.
    } else {
        2.
    }
}

/// Where the visible windows are in the real one.
pub fn places(settings: &Settings) -> impl Iterator<Item = (Pane, Bounds<Pixels>)> {
    let zoom = zoom(settings);
    let shown = PANES.into_iter().filter(|pane| is_shown(*pane, settings));
    shown.scan(0., move |top, pane| {
        let (width, height) = size(pane, settings);
        let place = Bounds::new(
            point(px(0.), px(*top)),
            gpui::size(px(width as f32 * zoom), px(height as f32 * zoom)),
        );
        *top += height as f32 * zoom;
        Some((pane, place))
    })
}

/// The size of all visible windows together.
#[must_use]
pub fn whole(settings: &Settings) -> gpui::Size<Pixels> {
    places(settings).fold(gpui::Size::default(), |whole, (_, place)| {
        gpui::size(whole.width.max(place.size.width), place.bottom())
    })
}

/// Where the songs of the playlist are.
#[must_use]
pub fn rows(settings: &Settings) -> Rect {
    let (width, height) = size(Pane::List, settings);
    Rect::new(ROWS.x, ROWS.y, width - ROWS.width, height - ROWS.height)
}

#[must_use]
pub fn row_count(settings: &Settings) -> usize {
    (rows(settings).height.max(0) / ROW) as usize
}

/// Where the song is that is this many rows below the first visible one.
#[must_use]
pub fn row(settings: &Settings, index: usize) -> Rect {
    let rows = rows(settings);
    Rect::new(rows.x, rows.y + index as i32 * ROW, rows.width, ROW)
}

pub type Placed = (Control, Rect);

/// The controls of a window. Where two are at the same place, the first one is pressed.
#[must_use]
pub fn controls(pane: Pane, settings: &Settings, open: Option<Drawer>) -> Vec<Placed> {
    let is_shaded = is_shaded(pane, settings);
    let size = size(pane, settings);
    let mut controls = match (pane, is_shaded) {
        (Pane::Main, false) => main(),
        (Pane::Main, true) => main_shade(),
        (Pane::Equalizer, false) => equalizer(),
        (Pane::Equalizer, true) => equalizer_shade(),
        (Pane::List, false) => list(size, settings, open),
        (Pane::List, true) => Vec::new(),
    };
    controls.extend(match pane {
        Pane::Main => vec![
            button(Act::Menu(Menu::Main), 6, 3, 9, 9),
            button(Act::Minimize, 244, 3, 9, 9),
            button(Act::Shade(pane), 254, 3, 9, 9),
            button(Act::Quit, 264, 3, 9, 9),
        ],
        Pane::Equalizer => vec![
            button(Act::Shade(pane), 254, 3, 9, 9),
            button(Act::Show(pane), 264, 3, 9, 9),
        ],
        Pane::List => vec![
            button(Act::Shade(pane), size.0 - 21, 3, 9, 9),
            button(Act::Show(pane), size.0 - 11, 3, 9, 9),
        ],
    });
    // Winamp moves with every part that does nothing else.
    controls.push((Control::Title, Rect::new(0, 0, size.0, size.1)));
    controls
}

const fn button(act: Act, x: i32, y: i32, width: i32, height: i32) -> Placed {
    (Control::Button(act), Rect::new(x, y, width, height))
}

const fn slider(slider: Slider, x: i32, y: i32, width: i32, height: i32) -> Placed {
    (Control::Slider(slider), Rect::new(x, y, width, height))
}

fn main() -> Vec<Placed> {
    vec![
        button(Act::Menu(Menu::Options), 10, 24, 8, 9),
        button(Act::DesktopMenu, 10, 33, 8, 7),
        button(Act::Information, 10, 40, 8, 7),
        button(Act::DoubleSize, 10, 47, 8, 8),
        button(Act::Menu(Menu::Pictures), 10, 55, 8, 8),
        button(Act::CountDown, 36, 26, 63, 13),
        button(Act::NextPicture, 24, 43, 76, 16),
        slider(Slider::Volume, 107, 57, 68, 13),
        slider(Slider::Balance, 177, 57, 38, 13),
        button(Act::Show(Pane::Equalizer), 219, 58, 23, 12),
        button(Act::Show(Pane::List), 242, 58, 23, 12),
        slider(Slider::Position, 16, 72, 248, 10),
        button(Act::Previous, 16, 88, 23, 18),
        button(Act::Play, 39, 88, 23, 18),
        button(Act::Pause, 62, 88, 23, 18),
        button(Act::Stop, 85, 88, 23, 18),
        button(Act::Next, 108, 88, 22, 18),
        button(Act::Find(Page::Search), 136, 89, 22, 16),
        button(Act::Shuffle, 164, 89, 46, 15),
        button(Act::Repeat, 210, 89, 28, 15),
        button(Act::About, 253, 91, 13, 15),
    ]
}

fn main_shade() -> Vec<Placed> {
    vec![
        button(Act::NextPicture, 79, 5, 38, 5),
        button(Act::CountDown, 127, 4, 30, 6),
        button(Act::Previous, 169, 2, 7, 10),
        button(Act::Play, 176, 2, 10, 10),
        button(Act::Pause, 186, 2, 9, 10),
        button(Act::Stop, 195, 2, 9, 10),
        button(Act::Next, 204, 2, 10, 10),
        button(Act::Find(Page::Search), 215, 2, 10, 10),
        slider(Slider::Position, 226, 4, 17, 7),
    ]
}

/// Where the sliders of the equalizer are.
#[must_use]
pub const fn band(index: usize) -> Rect {
    let x = if index == 0 {
        21
    } else {
        60 + index as i32 * 18
    };
    Rect::new(x, 38, 14, 63)
}

fn equalizer() -> Vec<Placed> {
    let mut controls = vec![
        button(Act::EqualizerOn, 14, 18, 26, 12),
        button(Act::Automatic, 40, 18, 32, 12),
        button(Act::Menu(Menu::Presets), 217, 18, 44, 12),
        button(Act::Level(LIMIT as i8), 45, 36, 27, 8),
        button(Act::Level(0), 45, 65, 27, 8),
        button(Act::Level(-LIMIT as i8), 45, 95, 27, 8),
    ];
    controls.extend((0..=BANDS).map(|index| (Control::Slider(Slider::Band(index)), band(index))));
    controls
}

fn equalizer_shade() -> Vec<Placed> {
    vec![
        slider(Slider::Volume, 61, 4, 97, 7),
        slider(Slider::Balance, 164, 4, 43, 7),
    ]
}

fn list(size: (i32, i32), settings: &Settings, open: Option<Drawer>) -> Vec<Placed> {
    let (width, height) = size;
    let mut controls = Vec::new();
    if let Some(open) = open {
        let acts = open.acts().iter().cloned().enumerate();
        controls.extend(acts.map(|(index, act)| (Control::Button(act), open.button(index, size))));
    }
    controls.extend(DRAWERS.map(|drawer| (Control::Drawer(drawer), drawer.place(size))));
    let page = i32::try_from(row_count(settings)).unwrap_or(0);
    let (left, top) = (width - 150, height - 38);
    controls.extend([
        (Control::Rows, rows(settings)),
        slider(Slider::Scroll, width - 15, 20, 8, height - 58),
        button(Act::Previous, left + 3, top + 22, 10, 10),
        button(Act::Play, left + 13, top + 22, 10, 10),
        button(Act::Pause, left + 23, top + 22, 10, 10),
        button(Act::Stop, left + 33, top + 22, 10, 10),
        button(Act::Next, left + 43, top + 22, 10, 10),
        button(Act::Find(Page::Search), left + 53, top + 22, 10, 10),
        button(Act::CountDown, left + 64, top + 21, 33, 10),
        button(Act::Scroll(-page), width - 16, top + 1, 10, 6),
        button(Act::Scroll(page), width - 16, top + 7, 10, 7),
        (Control::Resize, Rect::new(width - 20, height - 20, 20, 20)),
    ]);
    controls
}

impl Slider {
    /// How much of a slider its knob takes, and whether it goes up and down.
    const fn knob(self, place: Rect) -> (i32, bool) {
        match self {
            Self::Position => (if place.width > 17 { 29 } else { 3 }, false),
            Self::Volume | Self::Balance => (if place.height > 7 { 14 } else { 3 }, false),
            Self::Band(_) => (11, true),
            Self::Scroll => (18, true),
        }
    }

    /// How far the knob is from the start of its way, for a value from 0 to 1.
    #[must_use]
    pub fn offset(self, place: Rect, value: f64) -> i32 {
        (value.clamp(0., 1.) * f64::from(self.way(place))).round() as i32
    }

    /// How far the knob can go.
    const fn way(self, place: Rect) -> i32 {
        let (knob, is_upright) = self.knob(place);
        // The picture of the volume is wider than its slider.
        let spare = if matches!(self, Self::Volume) && knob == 14 {
            3
        } else {
            0
        };
        (if is_upright {
            place.height
        } else {
            place.width
        }) - knob
            - spare
    }

    /// The value from 0 to 1 when the middle of the knob is at this position.
    #[must_use]
    pub fn value(self, place: Rect, (x, y): (i32, i32)) -> f64 {
        let (knob, is_upright) = self.knob(place);
        let at = if is_upright { y - place.y } else { x - place.x };
        let way = f64::from(self.way(place));
        ((f64::from(at) - f64::from(knob / 2)) / way).clamp(0., 1.)
    }

    fn name(self) -> String {
        match self {
            Self::Position => "Position in the song".into(),
            Self::Volume => "Volume".into(),
            Self::Balance => "Balance".into(),
            Self::Band(0) => "Preamplifier".into(),
            Self::Band(index) => band_name(index),
            Self::Scroll => "Scroll the playlist".into(),
        }
    }
}

/// The frequency of a slider of the equalizer.
#[must_use]
pub fn band_name(index: usize) -> String {
    match crate::sound::equalizer::FREQUENCIES.get(index.wrapping_sub(1)) {
        Some(frequency) if *frequency >= 1000. => format!("{} kHz", frequency / 1000.),
        Some(frequency) => format!("{frequency} Hz"),
        None => "Preamp".into(),
    }
}

/// What a screen reader says about a control.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    pub name: String,
    pub role: Role,
    /// Whether something that can be on or off is on.
    pub is_on: Option<bool>,
}

#[must_use]
pub fn describe(control: &Control, pane: Pane, settings: &Settings) -> Option<Description> {
    let (name, role, is_on) = match control {
        Control::Button(act) => {
            let is_on = act.is_on(settings);
            let role = if is_on.is_some() {
                Role::Switch
            } else {
                Role::Button
            };
            (act.name(pane).to_owned(), role, is_on)
        }
        Control::Slider(slider) => (slider.name(), Role::Slider, None),
        Control::Drawer(drawer) => (drawer.name().to_owned(), Role::Button, None),
        Control::Rows => ("Playlist".to_owned(), Role::ListBox, None),
        Control::Title | Control::Resize => return None,
    };
    Some(Description { name, role, is_on })
}

impl Act {
    /// Whether this is on, if it can be on or off.
    #[must_use]
    pub fn is_on(&self, settings: &Settings) -> Option<bool> {
        Some(match self {
            Self::Shuffle => settings.shuffles,
            Self::Repeat => settings.repeats,
            Self::CountDown => settings.counts_down,
            Self::Show(pane) => is_shown(*pane, settings),
            Self::Shade(pane) => is_shaded(*pane, settings),
            Self::DoubleSize => settings.is_double.unwrap_or(true),
            Self::EqualizerOn => settings.is_equalizer_on,
            Self::Automatic => settings.is_automatic,
            Self::Skin(skin) => settings.skin == *skin,
            Self::Picture(picture) => settings.picture == *picture,
            Self::Bars(style) => settings.bars == *style,
            Self::Wave(style) => settings.wave == *style,
            Self::ThinBars => settings.has_thin_bars,
            Self::Peaks => settings.has_peaks,
            _ => return None,
        })
    }

    /// What a button in this window is called.
    const fn name(&self, pane: Pane) -> &'static str {
        match self {
            Self::Previous => "Previous song",
            Self::Play => "Play",
            Self::Pause => "Pause",
            Self::Stop => "Stop",
            Self::Next => "Next song",
            Self::Scroll(rows) if *rows < 0 => "Page up",
            Self::Scroll(_) => "Page down",
            Self::Shuffle => "Shuffle",
            Self::Repeat => "Repeat",
            Self::CountDown => "Show the time that is left",
            Self::Show(Pane::Equalizer) => match pane {
                Pane::Equalizer => "Close the equalizer",
                _ => "Equalizer",
            },
            Self::Show(_) => match pane {
                Pane::List => "Close the playlist",
                _ => "Playlist",
            },
            Self::Shade(_) => match pane {
                Pane::Main => "Show only the title of the player",
                Pane::Equalizer => "Show only the title of the equalizer",
                Pane::List => "Show only the title of the playlist",
            },
            Self::DoubleSize => "Double size",
            Self::Minimize => "Minimize",
            Self::Quit => "Close",
            Self::DesktopMenu => "Window menu, to keep the player above other windows",
            Self::About => "About YTMusicFS",
            Self::Information => "Open the page of the song",
            Self::Paste => "Add a copied link",
            Self::Find(Page::Library) => "Add from the library",
            Self::Find(_) => match pane {
                Pane::List => "Add songs",
                _ => "Open music",
            },
            Self::Menu(menu) => match menu {
                Menu::Main => "Menu",
                Menu::Options => "Options",
                Menu::Pictures => "Visualization options",
                Menu::Presets => "Presets",
                Menu::Remove => "More ways to remove",
                Menu::Sort => "Sort",
                Menu::Misc => "More options",
                _ => "",
            },
            Self::EqualizerOn => "Use the equalizer",
            Self::Automatic => "Load the preset of each song",
            Self::Level(0) => "Move all bands to the middle",
            Self::Level(level) if *level > 0 => "Move all bands up",
            Self::Level(_) => "Move all bands down",
            Self::NextPicture => "Change the visualization",
            Self::Clear => "Remove all songs",
            Self::RemoveSelected => "Remove the selected songs",
            Self::Crop => "Keep only the selected songs",
            Self::SelectAll => "Select all",
            Self::SelectNone => "Select none",
            Self::SelectOthers => "Invert the selection",
            Self::SaveList => "Save the playlist",
            Self::OpenList => "Open a playlist",
            _ => "",
        }
    }
}
