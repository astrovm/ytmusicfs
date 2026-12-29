//! What can be pressed in the windows, and where it is. All places are those of Winamp 2.

use std::path::PathBuf;

use gpui::{Bounds, Pixels, Role, point, px};

use super::layout::{Layout, Steps};
use super::list::Order;
use super::settings::{BarStyle, ORIGINAL, Picture, Settings, WaveStyle};
use super::similar::Which;
use crate::desktop;
use crate::skin::Original;
use crate::skin::canvas::Rect;
use crate::sound::equalizer::{BANDS, LIMIT};
use crate::visual::show::Step;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pane {
    Main,
    Equalizer,
    List,
    Milkdrop,
}

impl Pane {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::Equalizer => "equalizer",
            Self::List => "playlist",
            Self::Milkdrop => "MilkDrop",
        }
    }
}

/// Those that are below each other.
pub const COLUMN: [Pane; 3] = [Pane::Main, Pane::Equalizer, Pane::List];
pub const PANES: [Pane; 4] = [Pane::Main, Pane::Equalizer, Pane::List, Pane::Milkdrop];

/// Pages of the window that finds music.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Page {
    #[default]
    Search,
    Library,
    /// The mixes that YouTube Music makes for the account.
    Mixes,
    /// Songs in the playlist.
    Jump,
    /// A time in the song.
    Time,
    /// The name of a new equalizer preset.
    Preset,
}

impl Page {
    /// Whether it asks for one thing, and has no list.
    #[must_use]
    pub const fn is_question(self) -> bool {
        matches!(self, Self::Time | Self::Preset)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Menu {
    Main,
    Playback,
    Options,
    Size,
    Skins,
    Pictures,
    Presets,
    Remove,
    Sort,
    Misc,
    /// For the selected songs.
    Song,
    /// For the song that plays.
    Now,
    /// The likes of several songs.
    Likes,
    Milkdrop,
}

impl Menu {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Main => "Menu",
            Self::Playback => "Playback",
            Self::Options => "Options",
            Self::Size => "Size",
            Self::Skins => "Skins",
            Self::Pictures => "Visualization",
            Self::Presets => "Presets",
            Self::Remove => "More ways to remove",
            Self::Sort => "Sort",
            Self::Misc => "More options",
            Self::Song => "Song",
            Self::Now => "This song",
            Self::Likes => "Likes",
            Self::Milkdrop => "MilkDrop",
        }
    }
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
    /// Gets quieter, and stops then.
    FadeOut,
    /// Stops when the current song is over.
    StopAfter,
    Next,
    /// Goes this many seconds forward or back.
    Skip(i32),
    /// Goes to the first song of the playlist.
    First,
    /// Goes this many songs down or up in the playlist.
    Songs(i32),
    /// Makes it this much louder.
    Louder(i32),
    /// Moves the visible part of the playlist by this many rows.
    Scroll(i32),
    Shuffle,
    Repeat,
    /// Goes on with similar songs after the playlist, or not.
    GoOn,
    /// Plays a song and similar ones, instead of the playlist.
    Mix(Which),
    /// Goes back to the playlist from before a mix, or to the mix.
    OtherList,
    /// Likes the song that plays, or not anymore.
    Like,
    /// Likes the song with this ID, or not anymore. A menu knows which song it is about, even if
    /// another one plays when someone chooses this.
    LikeSong(String, bool),
    LikeSelected(bool),
    /// Moves the selected songs after the current one.
    PlayNext,
    CountDown,
    Show(Pane),
    Shade(Pane),
    /// Goes from the original size to a larger one, or back.
    Large,
    /// One of the sizes, in percent.
    Size(u16),
    /// Goes to the next larger size, or to the next smaller one.
    Grow(bool),
    Minimize,
    Quit,
    /// Keeps the window above the others, or opens the menu of the desktop, which can.
    KeepAbove,
    About,
    /// Opens the page of a song. Without a selected one, it is the one that plays.
    Information(Which),
    CopyLinks,
    /// Opens a link from the clipboard.
    Paste,
    Find(Page),
    Preferences,
    Menu(Menu),
    /// Goes from a menu to the one that opened it.
    Back,
    EqualizerOn,
    Automatic,
    /// Moves all bands to this level in decibels.
    Level(i8),
    Preset(String),
    ForgetPreset(String),
    KeepForSong,
    ForgetForSong,
    Skin(Option<PathBuf>),
    /// Downloads this skin and wears it.
    GetSkin(&'static Original),
    OpenSkin,
    MoreSkins,
    /// Lets MilkDrop fill the screen.
    FillScreen,
    /// Gives MilkDrop a window of its own.
    OwnWindow,
    CloseMilkdrop,
    /// Shows the videos of the songs instead of MilkDrop, or not anymore.
    Video,
    /// Goes to another preset of MilkDrop.
    Step(Step),
    /// Goes on without this preset, also the next time.
    HidePreset,
    /// Shows all presets again.
    ShowPresets,
    /// How many seconds each preset stays, or forever.
    Stay(Option<u16>),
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
    /// The name of the song, which can be pulled when it is long.
    Words,
    Drawer(Drawer),
    Rows,
    /// The pictures of MilkDrop.
    Picture,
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
                Act::Information(Which::Selected),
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

    /// Where all its buttons are together, with the line on their left.
    #[must_use]
    pub const fn whole(self, size: (i32, i32)) -> Rect {
        let (first, last) = (self.button(0, size), self.place(size));
        Rect::new(
            first.x - 3,
            first.y,
            first.width + 3,
            last.bottom() - first.y,
        )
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
/// And the pictures of MilkDrop from the edges of its window.
const PICTURE: Rect = Rect::new(11, 20, 19, 34);
/// How many steps the window of MilkDrop has more than the smallest one, and at least to the
/// bottom, until someone changes it.
const PANEL: (i32, i32) = (5, 4);

#[must_use]
pub const fn is_shown(pane: Pane, settings: &Settings) -> bool {
    match pane {
        Pane::Main => true,
        Pane::Equalizer => settings.has_equalizer,
        Pane::List => settings.has_list,
        Pane::Milkdrop => settings.has_milkdrop && !settings.is_out,
    }
}

#[must_use]
pub fn is_shaded(pane: Pane, settings: &Settings) -> bool {
    // MilkDrop would be nothing without its pictures.
    settings.shades.get(pane as usize) == Some(&true)
}

/// How many steps a window has more than the smallest one, to the right and down.
#[must_use]
pub fn steps(pane: Pane, settings: &Settings) -> Steps {
    settings.layout().steps(pane)
}

/// How many steps MilkDrop has beside a playlist with these, if there is place for them.
#[must_use]
pub fn panel(settings: &Settings, list: Steps) -> Steps {
    settings.panel.unwrap_or_else(|| {
        // A wider playlist is below it.
        let sizes = COLUMN.into_iter().filter(|pane| is_shown(*pane, settings));
        let sizes = sizes.map(|pane| {
            let steps = if pane == Pane::List { list } else { (0, 0) };
            size_of(pane, settings, steps)
        });
        let beside = sizes.take_while(|size| size.0 == SIZE.0);
        let height: i32 = beside.map(|size| size.1).sum();
        (PANEL.0, ((height - SIZE.1) / STEP.1).max(PANEL.1))
    })
}

/// How many pixels of a skin a window has.
#[must_use]
pub fn size(pane: Pane, settings: &Settings) -> (i32, i32) {
    size_of(pane, settings, steps(pane, settings))
}

fn size_of(pane: Pane, settings: &Settings, (right, down): Steps) -> (i32, i32) {
    let (width, height) = (SIZE.0 + right * STEP.0, SIZE.1 + down * STEP.1);
    let is_shaded = is_shaded(pane, settings);
    (width, if is_shaded { TITLE } else { height })
}

/// Where the visible windows are, in pixels of a skin. MilkDrop is on the right of the others.
fn frames(settings: &Settings, layout: &Layout) -> Vec<(Pane, Rect)> {
    let mut frames = Vec::with_capacity(PANES.len());
    let mut top = 0;
    for pane in COLUMN.into_iter().filter(|pane| is_shown(*pane, settings)) {
        let (width, height) = size_of(pane, settings, layout.steps(pane));
        frames.push((pane, Rect::new(0, top, width, height)));
        top += height;
    }
    let pane = Pane::Milkdrop;
    if is_shown(pane, settings) {
        let (width, height) = size_of(pane, settings, layout.steps(pane));
        let beside = frames.iter().filter(|(_, frame)| frame.y < height);
        let left = beside.map(|(_, frame)| frame.width).max().unwrap_or(0);
        frames.push((pane, Rect::new(left, 0, width, height)));
    }
    frames
}

/// How many pixels of a skin all visible windows need together.
#[must_use]
pub fn whole_of(settings: &Settings, layout: &Layout) -> (i32, i32) {
    let frames = frames(settings, layout).into_iter();
    frames.fold((0, 0), |(width, height), (_, frame)| {
        (width.max(frame.right()), height.max(frame.bottom()))
    })
}

/// Where a visible window ends.
#[must_use]
pub fn right_of(pane: Pane, settings: &Settings, layout: &Layout) -> Option<i32> {
    let frames = frames(settings, layout);
    let frame = frames.iter().find(|frame| frame.0 == pane)?;
    Some(frame.1.right())
}

/// How large a pixel of the skin is.
#[must_use]
pub fn zoom(settings: &Settings) -> f32 {
    f32::from(settings.size()) / 100.
}

/// Where the visible windows are in the real one.
pub fn places(settings: &Settings) -> impl Iterator<Item = (Pane, Bounds<Pixels>)> {
    let layout = settings.layout();
    let zoom = f32::from(layout.size) / 100.;
    // Without whole numbers, there would be gaps between them.
    let edge = move |pixels: i32| px((pixels as f32 * zoom).round());
    let frames = frames(settings, &layout).into_iter();
    frames.map(move |(pane, frame)| {
        let first = point(edge(frame.x), edge(frame.y));
        let last = point(edge(frame.right()), edge(frame.bottom()));
        (pane, Bounds::from_corners(first, last))
    })
}

/// The size of all visible windows together.
#[must_use]
pub fn whole(settings: &Settings) -> gpui::Size<Pixels> {
    places(settings).fold(gpui::Size::default(), |whole, (_, place)| {
        gpui::size(
            whole.width.max(place.right()),
            whole.height.max(place.bottom()),
        )
    })
}

/// Where the songs of the playlist are.
#[must_use]
pub fn rows(settings: &Settings) -> Rect {
    let (width, height) = size(Pane::List, settings);
    Rect::new(ROWS.x, ROWS.y, width - ROWS.width, height - ROWS.height)
}

/// Where the pictures of MilkDrop are in its window.
#[must_use]
pub fn picture(settings: &Settings) -> Rect {
    let (width, height) = size(Pane::Milkdrop, settings);
    Rect::new(
        PICTURE.x,
        PICTURE.y,
        width - PICTURE.width,
        height - PICTURE.height,
    )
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
        (Pane::Milkdrop, _) => vec![(Control::Picture, picture(settings))],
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
        Pane::Milkdrop => vec![
            button(Act::Show(pane), size.0 - 11, 3, 9, 9),
            (Control::Resize, corner(size)),
        ],
    });
    // Winamp moves with every part that does nothing else.
    controls.push((Control::Title, Rect::new(0, 0, size.0, size.1)));
    controls
}

/// Tells a control from all the others, also while more buttons appear or go away.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Key {
    pub pane: Pane,
    pub control: Control,
    /// The open buttons of the playlist can do the same as others.
    pub is_in_drawer: bool,
}

/// The controls of a window with their keys.
pub fn keys(
    pane: Pane,
    settings: &Settings,
    open: Option<Drawer>,
) -> impl Iterator<Item = (Key, Rect)> + use<> {
    let open = open.filter(|_| pane == Pane::List && !is_shaded(pane, settings));
    let count = open.map_or(0, |drawer| drawer.acts().len());
    let controls = controls(pane, settings, open).into_iter().enumerate();
    controls.map(move |(index, (control, place))| {
        let key = Key {
            pane,
            control,
            is_in_drawer: index < count,
        };
        (key, place)
    })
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
        button(Act::KeepAbove, 10, 33, 8, 7),
        button(Act::Information(Which::Playing), 10, 40, 8, 7),
        button(Act::Large, 10, 47, 8, 8),
        button(Act::Menu(Menu::Pictures), 10, 55, 8, 8),
        button(Act::CountDown, 36, 26, 63, 13),
        button(Act::NextPicture, 24, 43, 76, 16),
        (Control::Words, Rect::new(109, 24, 158, 12)),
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

/// Where a window can be pulled to another size.
const fn corner((width, height): (i32, i32)) -> Rect {
    Rect::new(width - 20, height - 20, 20, 20)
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
        (Control::Resize, corner(size)),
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

/// What a control says when the pointer stays there: its name, and the keys that do the same.
#[must_use]
pub fn tip(control: &Control, pane: Pane, settings: &Settings) -> Option<String> {
    let name = describe(control, pane, settings)?.name;
    match control {
        Control::Button(act) if !act.keys().is_empty() => {
            Some(format!("{name} ({})", desktop::keys(act.keys())))
        }
        Control::Rows | Control::Picture => None,
        _ => Some(name),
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
        Control::Picture => (Pane::Milkdrop.name().to_owned(), Role::Image, None),
        Control::Title | Control::Words | Control::Resize => return None,
    };
    Some(Description { name, role, is_on })
}

/// The menu for what is below the pointer when its right button is pressed.
#[must_use]
pub const fn menu_of(control: &Control, pane: Pane) -> Menu {
    match (pane, control) {
        (Pane::Milkdrop, _) => Menu::Milkdrop,
        (_, Control::Button(Act::Menu(menu))) => *menu,
        (_, Control::Button(Act::NextPicture)) => Menu::Pictures,
        (_, Control::Button(Act::Large)) => Menu::Size,
        (Pane::Equalizer, Control::Slider(_) | Control::Button(_)) => Menu::Presets,
        (_, Control::Words) => Menu::Now,
        (
            _,
            Control::Slider(Slider::Position)
            | Control::Button(
                Act::Previous
                | Act::Play
                | Act::Pause
                | Act::Stop
                | Act::Next
                | Act::Shuffle
                | Act::Repeat,
            ),
        ) => Menu::Playback,
        _ => Menu::Main,
    }
}

impl Act {
    /// Whether someone who does this decides which music there is now.
    #[must_use]
    pub const fn chooses_music(&self) -> bool {
        matches!(
            self,
            Self::Previous
                | Self::Next
                | Self::First
                | Self::Songs(_)
                | Self::Stop
                | Self::FadeOut
                | Self::OtherList
        )
    }

    /// Whether this asks YouTube Music for something, which nobody wants again and again while
    /// they hold a key.
    #[must_use]
    pub const fn asks(&self) -> bool {
        matches!(self, Self::Like | Self::Mix(_))
    }

    /// The keys that do this, for menus and tips.
    #[must_use]
    pub const fn keys(&self) -> &'static str {
        match self {
            Self::Previous => "Z",
            Self::Play => "X",
            Self::Pause => "C",
            Self::Stop => "V",
            Self::FadeOut => "Shift+V",
            Self::StopAfter => "Ctrl+Shift+V",
            Self::Next => "B",
            Self::Skip(..0) => "Left",
            Self::Skip(_) => "Right",
            Self::First => "Ctrl+Z",
            Self::Songs(..0) => "1",
            Self::Songs(_) => "3",
            Self::Shuffle => "S",
            Self::Repeat => "R",
            Self::Mix(Which::Playing) => "Ctrl+Shift+M",
            Self::Like | Self::LikeSong(..) => "Ctrl+Shift+L",
            Self::PlayNext => "Shift+Enter",
            Self::CountDown => "Ctrl+T",
            Self::Find(Page::Search) => "L",
            Self::Find(Page::Library) => "Shift+L",
            Self::Find(Page::Mixes) => "M",
            Self::Find(Page::Jump) => "J",
            Self::Find(Page::Time) => "Ctrl+J",
            Self::Find(Page::Preset) | Self::SaveList => "Ctrl+S",
            Self::Paste => "Ctrl+V",
            Self::Show(Pane::Equalizer) => "Alt+G",
            Self::Show(Pane::List) => "Alt+E",
            Self::Show(Pane::Milkdrop) | Self::CloseMilkdrop => "Ctrl+Shift+K",
            Self::Video => "Alt+V",
            Self::FillScreen => "F11",
            Self::Step(Step::Next) => "Space",
            Self::Step(Step::Previous) => "Backspace",
            Self::Step(Step::Cut) => "H",
            Self::Shade(_) => "Ctrl+W",
            Self::Large => "Ctrl+D",
            Self::Size(ORIGINAL) => "Ctrl+0",
            Self::Grow(true) => "Ctrl++",
            Self::Grow(false) => "Ctrl+-",
            Self::Menu(Menu::Main) => "Alt+F",
            Self::Menu(Menu::Skins) => "Alt+S",
            Self::Preferences => "Ctrl+P",
            Self::About => "Ctrl+F1",
            Self::Quit => "Alt+F4",
            Self::Minimize => "Alt+M",
            Self::Information(_) => "Alt+3",
            Self::CopyLinks => "Ctrl+C",
            Self::PlaySelected => "Enter",
            Self::RemoveSelected => "Delete",
            Self::Crop => "Ctrl+Delete",
            Self::Clear => "Ctrl+N",
            Self::SelectAll => "Ctrl+A",
            Self::SelectOthers => "Ctrl+I",
            Self::OpenList => "Ctrl+O",
            Self::Shift(false) => "Alt+Up",
            Self::Shift(true) => "Alt+Down",
            Self::Sort(Order::Title) => "Ctrl+Shift+1",
            Self::Sort(Order::Artist) => "Ctrl+Shift+2",
            Self::Sort(Order::Length) => "Ctrl+Shift+3",
            Self::Sort(Order::Reverse) => "Ctrl+R",
            Self::Sort(Order::Random) => "Ctrl+Shift+R",
            _ => "",
        }
    }

    /// Whether this is one of several choices, and the others are off when it is on.
    #[must_use]
    pub const fn is_choice(&self) -> bool {
        matches!(
            self,
            Self::Size(_)
                | Self::Skin(_)
                | Self::GetSkin(_)
                | Self::Picture(_)
                | Self::Bars(_)
                | Self::Wave(_)
                | Self::Stay(_)
        )
    }

    /// Whether this is on, if it can be on or off.
    #[must_use]
    pub fn is_on(&self, settings: &Settings) -> Option<bool> {
        Some(match self {
            Self::Shuffle => settings.shuffles,
            Self::Repeat => settings.repeats,
            Self::GoOn => settings.goes_on,
            Self::StopAfter => settings.stops_after,
            Self::CountDown => settings.counts_down,
            Self::Show(Pane::Milkdrop) => settings.has_milkdrop || settings.is_out,
            Self::Show(pane) => is_shown(*pane, settings),
            Self::Video => settings.shows_video,
            Self::Stay(stay) => settings.stay == *stay,
            Self::Shade(pane) => is_shaded(*pane, settings),
            Self::Large => settings.size() > ORIGINAL,
            Self::Size(size) => settings.size() == *size,
            Self::EqualizerOn => settings.is_equalizer_on,
            Self::Automatic => settings.is_automatic,
            Self::Skin(skin) => settings.skin == *skin,
            Self::Picture(picture) => settings.picture == *picture,
            Self::Bars(style) => settings.bars == *style,
            Self::Wave(style) => settings.wave == *style,
            Self::ThinBars => settings.has_thin_bars,
            Self::Peaks => settings.has_peaks,
            Self::KeepAbove => return desktop::is_above(settings),
            _ => return None,
        })
    }

    /// What a button in this window is called.
    pub(super) const fn name(&self, pane: Pane) -> &'static str {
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
            Self::Show(Pane::Milkdrop) => "Close MilkDrop",
            Self::Show(_) => match pane {
                Pane::List => "Close the playlist",
                _ => "Playlist",
            },
            Self::Shade(_) => match pane {
                Pane::Main => "Show only the title of the player",
                Pane::Equalizer => "Show only the title of the equalizer",
                _ => "Show only the title of the playlist",
            },
            Self::Large => "Large player",
            Self::Minimize => "Minimize",
            Self::Quit => "Close",
            Self::KeepAbove => desktop::ABOVE[1],
            Self::About => "About YTMusicFS",
            Self::Information(_) => "Open the page of the song",
            Self::Paste => "Add a copied link",
            Self::Find(Page::Library) => "Add from the library",
            Self::Find(_) => match pane {
                Pane::List => "Add songs",
                _ => "Open music",
            },
            Self::Menu(menu) => menu.name(),
            Self::EqualizerOn => "Use the equalizer",
            Self::Automatic => "Load the preset of each song",
            Self::Level(0) => "Move all bands to the middle",
            Self::Level(1..) => "Move all bands up",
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

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    fn single() -> Settings {
        Settings {
            size: Some(100),
            ..Settings::default()
        }
    }

    fn bounds(x: f32, y: f32, width: f32, height: f32) -> Bounds<Pixels> {
        Bounds::new(point(px(x), px(y)), gpui::size(px(width), px(height)))
    }

    #[test]
    fn every_button_says_its_name_and_its_keys() {
        let settings = single();
        let says = |act: Act, pane, name: &str, keys| {
            let tip = tip(&Control::Button(act.clone()), pane, &settings);
            let expected = format!("{name} ({})", desktop::keys(keys));
            assert_eq!(tip, Some(expected), "{act:?}");
        };
        says(Act::Large, Pane::Main, "Large player", "Ctrl+D");
        says(Act::Quit, Pane::Main, "Close", "Alt+F4");
        let equalizer = Act::Show(Pane::Equalizer);
        says(equalizer.clone(), Pane::Main, "Equalizer", "Alt+G");
        says(equalizer, Pane::Equalizer, "Close the equalizer", "Alt+G");
        assert_eq!(Act::Menu(Menu::Main).keys(), "Alt+F");
        assert_eq!(Act::Menu(Menu::Skins).keys(), "Alt+S");
        for (pane, _) in places(&settings) {
            for (control, _) in controls(pane, &settings, None) {
                let tip = tip(&control, pane, &settings).unwrap_or_default();
                assert!(!tip.contains("()"), "{tip}");
            }
        }
        // They would be there all the time.
        for control in [Control::Rows, Control::Picture] {
            assert_eq!(super::tip(&control, Pane::List, &settings), None);
        }
        let stops = |stops_after| Settings {
            stops_after,
            ..single()
        };
        for is_on in [true, false] {
            assert_eq!(Act::StopAfter.is_on(&stops(is_on)), Some(is_on));
        }
    }

    #[test]
    fn windows_are_below_each_other() {
        let mut settings = single();
        let shown = |settings: &Settings| places(settings).collect::<Vec<_>>();
        assert_eq!(
            shown(&settings),
            [
                (Pane::Main, bounds(0., 0., 275., 116.)),
                (Pane::Equalizer, bounds(0., 116., 275., 116.)),
                (Pane::List, bounds(0., 232., 275., 174.)),
            ]
        );
        assert_eq!(whole(&settings), gpui::size(px(275.), px(406.)));
        settings.has_equalizer = false;
        settings.shades[Pane::Main as usize] = true;
        (settings.columns, settings.rows) = (2, 0);
        // Until someone chooses, everything is twice as large.
        settings.size = None;
        assert_eq!(
            shown(&settings),
            [
                (Pane::Main, bounds(0., 0., 550., 28.)),
                (Pane::List, bounds(0., 28., 650., 232.)),
            ]
        );
        assert_eq!(whole(&settings), gpui::size(px(650.), px(260.)));
        settings.has_list = false;
        settings.size = Some(200);
        assert_eq!(whole(&settings), gpui::size(px(550.), px(28.)));
    }

    #[test]
    fn milkdrop_is_beside_the_others() {
        let mut settings = Settings {
            has_milkdrop: true,
            ..single()
        };
        let place = |settings: &Settings| {
            let mut places = places(settings);
            places.find(|place| place.0 == Pane::Milkdrop).unwrap().1
        };
        // Until someone changes it, it is as high as they are.
        assert_eq!(steps(Pane::Milkdrop, &settings), (5, 10));
        assert_eq!(place(&settings), bounds(275., 0., 400., 406.));
        assert_eq!(whole(&settings), gpui::size(px(675.), px(406.)));
        settings.rows = 4;
        assert_eq!(place(&settings), bounds(275., 0., 400., 464.));
        // A wide playlist is below it.
        settings.columns = 40;
        assert_eq!(place(&settings), bounds(275., 0., 400., 232.));
        assert_eq!(whole(&settings), gpui::size(px(1275.), px(464.)));
        // One pixel more, and it is beside everything.
        settings.panel = Some((1, 5));
        assert_eq!(place(&settings), bounds(1275., 0., 300., 261.));
        assert_eq!(whole(&settings), gpui::size(px(1575.), px(464.)));
        settings.panel = Some((1, 4));
        assert_eq!(place(&settings), bounds(275., 0., 300., 232.));
        // It can be higher than the others.
        settings.panel = Some((0, 20));
        settings.columns = 0;
        assert_eq!(whole(&settings), gpui::size(px(550.), px(696.)));
        // Titles alone would leave too little for it.
        settings.panel = None;
        settings.shades = [true; 3];
        assert_eq!(place(&settings), bounds(275., 0., 400., 232.));
        (settings.has_equalizer, settings.has_list) = (false, false);
        assert_eq!(place(&settings), bounds(275., 0., 400., 232.));
        assert_eq!(picture(&settings), Rect::new(11, 20, 381, 198));
        // It has no title alone, and none in the player while it has its own window.
        assert!(!is_shaded(Pane::Milkdrop, &settings));
        settings.is_out = true;
        assert_eq!(places(&settings).count(), 1);
    }

    #[test]
    fn an_open_menu_covers_its_button() {
        let size = (275, 232);
        assert_eq!(Drawer::Add.place(size), Rect::new(14, 202, 22, 18));
        assert_eq!(Drawer::Add.acts().len(), 3);
        assert_eq!(Drawer::Add.whole(size), Rect::new(11, 166, 25, 54));
    }

    #[test]
    fn a_larger_playlist_has_more_rows() {
        let mut settings = single();
        assert_eq!(rows(&settings), Rect::new(12, 23, 243, 110));
        assert_eq!(row_count(&settings), 8);
        assert_eq!(row(&settings, 2), Rect::new(12, 49, 243, 13));
        (settings.columns, settings.rows) = (1, 0);
        assert_eq!(rows(&settings), Rect::new(12, 23, 268, 52));
        assert_eq!(row_count(&settings), 4);
        settings.shades[Pane::List as usize] = true;
        assert_eq!(row_count(&settings), 0);
    }

    /// Whether they have a pixel in common.
    fn overlap(one: Rect, other: Rect) -> bool {
        one.x < other.right()
            && other.x < one.right()
            && one.y < other.bottom()
            && other.y < one.bottom()
    }

    #[test]
    fn every_control_has_its_place() {
        let mut settings = single();
        for is_shaded in [false, true] {
            settings.shades = [is_shaded; 3];
            for pane in PANES {
                let (width, height) = size(pane, &settings);
                let mut controls = controls(pane, &settings, None);
                let title = (Control::Title, Rect::new(0, 0, width, height));
                assert_eq!(controls.pop(), Some(title));
                assert!(controls.len() > 1);
                for (index, (control, place)) in controls.iter().enumerate() {
                    assert!(place.x >= 0 && place.right() <= width, "{control:?}");
                    assert!(place.y >= 0 && place.bottom() <= height, "{control:?}");
                    for (other, other_place) in &controls[index + 1..] {
                        let shares = overlap(*place, *other_place);
                        // The scroll buttons are over the corner that resizes.
                        let is_corner = *other == Control::Resize;
                        assert!(!shares || is_corner, "{control:?} is over {other:?}");
                    }
                    let about = describe(control, pane, &settings);
                    let name = about.map(|about| about.name).unwrap_or_default();
                    let is_silent = [Control::Resize, Control::Words].contains(control);
                    assert_eq!(name.is_empty(), is_silent, "{control:?}");
                }
            }
        }
    }

    /// Otherwise the keyboard would not know which one it has.
    #[test]
    fn no_window_has_a_control_twice() {
        let mut settings = single();
        for shades in [[false; 3], [true; 3]] {
            settings.shades = shades;
            for pane in PANES {
                for open in DRAWERS.map(Some).into_iter().chain([None]) {
                    let keys: Vec<_> = keys(pane, &settings, open).map(|key| key.0).collect();
                    for (index, key) in keys.iter().enumerate() {
                        let first = keys.iter().position(|other| other == key);
                        assert_eq!(first, Some(index), "{key:?}");
                    }
                    let extra = keys.iter().filter(|key| key.is_in_drawer);
                    let expected = open.filter(|_| pane == Pane::List && !shades[2]);
                    let expected = expected.map_or(0, |drawer| drawer.acts().len());
                    assert_eq!(extra.count(), expected);
                }
            }
        }
    }

    #[test]
    fn open_drawers_are_over_everything_else() {
        let settings = single();
        let size = size(Pane::List, &settings);
        for drawer in DRAWERS {
            let controls = controls(Pane::List, &settings, Some(drawer));
            let acts = drawer.acts();
            for (index, act) in acts.iter().enumerate() {
                let (control, place) = &controls[index];
                assert_eq!(*control, Control::Button(act.clone()));
                assert!(!act.name(Pane::List).is_empty(), "{act:?}");
                let above = (acts.len() - 1 - index) as i32 * 18;
                let button = drawer.place(size);
                assert_eq!((place.x, place.y), (button.x, button.y - above));
            }
        }
        assert_eq!(Drawer::Add.place(size), Rect::new(14, 144, 22, 18));
        assert_eq!(Drawer::Files.place(size), Rect::new(231, 144, 22, 18));
    }

    #[test]
    fn knobs_follow_values_and_the_pointer() {
        let settings = single();
        let place = |pane, slider| {
            let controls = controls(pane, &settings, None);
            let control = Control::Slider(slider);
            controls
                .iter()
                .find(|placed| placed.0 == control)
                .unwrap()
                .1
        };
        for (pane, slider, way) in [
            (Pane::Main, Slider::Position, 219),
            (Pane::Main, Slider::Volume, 51),
            (Pane::Main, Slider::Balance, 24),
            (Pane::Equalizer, Slider::Band(3), 52),
            (Pane::List, Slider::Scroll, 98),
        ] {
            let place = place(pane, slider);
            assert_eq!(slider.offset(place, -1.), 0);
            assert_eq!(slider.offset(place, 1.), way, "{slider:?}");
            assert_eq!(slider.offset(place, 2.), way);
            let (knob, is_upright) = slider.knob(place);
            for offset in [0, 7, way / 2, way] {
                let at = offset + knob / 2;
                let spot = if is_upright {
                    (place.x, place.y + at)
                } else {
                    (place.x + at, place.y)
                };
                let value = slider.value(place, spot);
                assert_eq!(slider.offset(place, value), offset, "{slider:?}");
            }
            assert_eq!(slider.value(place, (place.x, place.y)), 0.);
            assert_eq!(slider.value(place, (999, 999)), 1.);
        }
        // The small ones in the titles.
        let shades = Settings {
            shades: [true; 3],
            ..single()
        };
        for (pane, slider, way) in [
            (Pane::Main, Slider::Position, 14),
            (Pane::Equalizer, Slider::Volume, 94),
            (Pane::Equalizer, Slider::Balance, 40),
        ] {
            let controls = controls(pane, &shades, None);
            let control = Control::Slider(slider);
            let place = controls
                .iter()
                .find(|placed| placed.0 == control)
                .unwrap()
                .1;
            assert_eq!(slider.offset(place, 1.), way, "{slider:?}");
        }
    }

    /// Skins draw them there.
    #[test]
    fn the_controls_of_the_playlist_stay_at_its_right_and_bottom() {
        for (size, settings) in [
            ((275, 174), single()),
            (
                (325, 203),
                Settings {
                    columns: 2,
                    rows: 5,
                    ..single()
                },
            ),
        ] {
            let page = i32::try_from(row_count(&settings)).unwrap();
            let list = list(size, &settings, None);
            let place = |control: Control| {
                let found = list.iter().find(|placed| placed.0 == control);
                let place = found.unwrap().1;
                // How far from the right and the bottom.
                (
                    size.0 - place.x,
                    size.1 - place.y,
                    place.width,
                    place.height,
                )
            };
            for (act, expected) in [
                (Act::Previous, (147, 16, 10, 10)),
                (Act::Play, (137, 16, 10, 10)),
                (Act::Pause, (127, 16, 10, 10)),
                (Act::Stop, (117, 16, 10, 10)),
                (Act::Next, (107, 16, 10, 10)),
                (Act::Find(Page::Search), (97, 16, 10, 10)),
                (Act::CountDown, (86, 17, 33, 10)),
                (Act::Scroll(-page), (16, 37, 10, 6)),
                (Act::Scroll(page), (16, 31, 10, 7)),
            ] {
                assert_eq!(place(Control::Button(act.clone())), expected, "{act:?}");
            }
            assert_eq!(place(Control::Resize), (20, 20, 20, 20));
            let scroll = place(Control::Slider(Slider::Scroll));
            assert_eq!(scroll, (15, size.1 - 20, 8, size.1 - 58));
        }
    }

    #[test]
    fn screen_readers_can_name_everything() {
        let settings = single();
        let name = |control, pane| describe(&control, pane, &settings).map(|about| about.name);
        let button = |act, pane| name(Control::Button(act), pane).unwrap();
        assert_eq!(button(Act::Scroll(-3), Pane::List), "Page up");
        assert_eq!(button(Act::Scroll(3), Pane::List), "Page down");
        assert_eq!(button(Act::Scroll(0), Pane::List), "Page down");
        assert_eq!(button(Act::Level(12), Pane::Equalizer), "Move all bands up");
        assert_eq!(
            button(Act::Level(-12), Pane::Equalizer),
            "Move all bands down"
        );
        assert_eq!(
            button(Act::Level(0), Pane::Equalizer),
            "Move all bands to the middle"
        );
        let equalizer = Act::Show(Pane::Equalizer);
        assert_eq!(button(equalizer.clone(), Pane::Main), "Equalizer");
        assert_eq!(button(equalizer, Pane::Equalizer), "Close the equalizer");
        assert_eq!(button(Act::Show(Pane::List), Pane::Main), "Playlist");
        assert_eq!(
            button(Act::Show(Pane::List), Pane::List),
            "Close the playlist"
        );
        for (pane, name) in [
            (Pane::Main, "Show only the title of the player"),
            (Pane::Equalizer, "Show only the title of the equalizer"),
            (Pane::List, "Show only the title of the playlist"),
        ] {
            assert_eq!(button(Act::Shade(pane), pane), name);
        }
        assert_eq!(button(Act::Find(Page::Search), Pane::Main), "Open music");
        assert_eq!(button(Act::Find(Page::Search), Pane::List), "Add songs");
        assert_eq!(
            button(Act::Find(Page::Library), Pane::List),
            "Add from the library"
        );
        // No skin has a button for these.
        for (menu, name) in [
            (Menu::Playback, "Playback"),
            (Menu::Size, "Size"),
            (Menu::Skins, "Skins"),
            (Menu::Song, "Song"),
        ] {
            assert_eq!(button(Act::Menu(menu), Pane::Main), name);
        }
        let slider = |slider| name(Control::Slider(slider), Pane::Main).unwrap();
        assert_eq!(slider(Slider::Band(0)), "Preamplifier");
        assert_eq!(slider(Slider::Band(1)), "60 Hz");
        assert_eq!(slider(Slider::Band(5)), "1 kHz");
        assert_eq!(slider(Slider::Band(10)), "16 kHz");
        assert_eq!(slider(Slider::Scroll), "Scroll the playlist");
        assert_eq!(band_name(0), "Preamp");
        assert_eq!(
            PANES.map(Pane::name),
            ["main", "equalizer", "playlist", "MilkDrop"]
        );
    }

    #[test]
    fn the_right_button_opens_the_menu_of_a_control() {
        let button = Control::Button;
        for (pane, control, menu) in [
            (Pane::Main, Control::Title, Menu::Main),
            (Pane::Main, button(Act::Minimize), Menu::Main),
            (Pane::Main, Control::Slider(Slider::Volume), Menu::Main),
            (Pane::Main, button(Act::NextPicture), Menu::Pictures),
            (
                Pane::Main,
                button(Act::Menu(Menu::Pictures)),
                Menu::Pictures,
            ),
            (Pane::Main, button(Act::Menu(Menu::Options)), Menu::Options),
            (Pane::Main, button(Act::Large), Menu::Size),
            (
                Pane::Main,
                Control::Slider(Slider::Position),
                Menu::Playback,
            ),
            (Pane::Main, Control::Words, Menu::Now),
            (
                Pane::Main,
                Control::Slider(Slider::Position),
                Menu::Playback,
            ),
            (Pane::Main, button(Act::Previous), Menu::Playback),
            (Pane::Main, button(Act::Play), Menu::Playback),
            (Pane::Main, button(Act::Pause), Menu::Playback),
            (Pane::Main, button(Act::Stop), Menu::Playback),
            (Pane::Main, button(Act::Next), Menu::Playback),
            (Pane::Main, button(Act::Shuffle), Menu::Playback),
            (Pane::List, button(Act::Repeat), Menu::Playback),
            (
                Pane::Equalizer,
                Control::Slider(Slider::Band(2)),
                Menu::Presets,
            ),
            (Pane::Equalizer, button(Act::EqualizerOn), Menu::Presets),
            (Pane::Equalizer, Control::Title, Menu::Main),
            (Pane::List, Control::Drawer(Drawer::Add), Menu::Main),
            (Pane::Milkdrop, Control::Picture, Menu::Milkdrop),
            (Pane::Milkdrop, Control::Title, Menu::Milkdrop),
        ] {
            assert_eq!(menu_of(&control, pane), menu, "{control:?}");
        }
    }

    #[test]
    fn switches_know_whether_they_are_on() {
        let off = Settings {
            has_equalizer: false,
            has_list: false,
            is_equalizer_on: false,
            has_peaks: false,
            picture: Picture::Nothing,
            bars: BarStyle::Line,
            wave: WaveStyle::Dots,
            skin: Some("/some.wsz".into()),
            goes_on: false,
            ..single()
        };
        let on = Settings {
            shuffles: true,
            repeats: true,
            goes_on: true,
            counts_down: true,
            is_automatic: true,
            has_thin_bars: true,
            shades: [false, true, false],
            size: None,
            ..Settings::default()
        };
        for act in [
            Act::Shuffle,
            Act::Repeat,
            Act::GoOn,
            Act::CountDown,
            Act::Show(Pane::Equalizer),
            Act::Show(Pane::List),
            Act::Shade(Pane::Equalizer),
            Act::Large,
            Act::EqualizerOn,
            Act::Automatic,
            Act::Skin(None),
            Act::Picture(Picture::Spectrum),
            Act::Bars(BarStyle::Normal),
            Act::Wave(WaveStyle::Lines),
            Act::ThinBars,
            Act::Peaks,
        ] {
            assert_eq!(act.is_on(&off), Some(false), "{act:?}");
            assert_eq!(act.is_on(&on), Some(true), "{act:?}");
            let about = describe(&Control::Button(act), Pane::Main, &on).unwrap();
            assert_eq!((about.role, about.is_on), (Role::Switch, Some(true)));
        }
        assert_eq!(Act::Show(Pane::Main).is_on(&off), Some(true));
        assert_eq!(Act::Shade(Pane::Main).is_on(&on), Some(false));
        let play = describe(&Control::Button(Act::Play), Pane::Main, &on).unwrap();
        assert_eq!((play.role, play.is_on), (Role::Button, None));
        let slider = describe(&Control::Slider(Slider::Volume), Pane::Main, &on);
        assert_eq!(slider.unwrap().role, Role::Slider);
    }
}
