//! What the player remembers.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use gpui::{Pixels, Size};
use serde::{Deserialize, Serialize};

use super::controls::{self, Pane};
use super::layout::{Layout, Steps};
use crate::sound::equalizer::Sliders;
use crate::sound::music::Song;

/// What the display on the left shows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Picture {
    #[default]
    Spectrum,
    Wave,
    Nothing,
}

impl Picture {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Spectrum => "Spectrum",
            Self::Wave => "Wave",
            Self::Nothing => "Nothing",
        }
    }
}

/// The colors of the spectrum.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarStyle {
    #[default]
    Normal,
    Fire,
    Line,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaveStyle {
    #[default]
    Lines,
    Dots,
    Solid,
}

/// How large the player can be, in percent of the size of Winamp.
pub const SIZES: [u16; 8] = [ORIGINAL, 125, 150, 175, USUAL, 250, 300, 400];
pub const ORIGINAL: u16 = 100;
/// The size of a player that nobody changed, where the screen has enough space.
pub const USUAL: u16 = 200;

/// How many steps the playlist and MilkDrop can grow to the right and down.
pub const MOST_COLUMNS: i32 = 40;
pub const MOST_ROWS: i32 = 60;

/// How many seconds each preset of MilkDrop can stay, or forever.
pub const STAYS: [(Option<u16>, &str); 5] = [
    (Some(10), "Each for 10 seconds"),
    (Some(30), "Each for 30 seconds"),
    (Some(60), "Each for 1 minute"),
    (Some(300), "Each for 5 minutes"),
    (None, "Each until I change it"),
];

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    /// From 0 to 100.
    pub volume: i32,
    /// From -100 for the left to 100 for the right.
    pub balance: i32,
    pub shuffles: bool,
    pub repeats: bool,
    /// Adds similar songs when the last one of the playlist plays.
    pub goes_on: bool,
    /// Stops when the current song is over, once.
    #[serde(skip)]
    pub stops_after: bool,
    /// Shows the time that is left.
    pub counts_down: bool,
    /// One of [`SIZES`]. Nothing until someone chose: then it depends on the screen.
    pub size: Option<u16>,
    /// The size that comes back after the original one.
    pub larger: u16,
    /// How large the screen is, as far as the player knew it the last time.
    pub screen: Option<Size<Pixels>>,
    /// Less place than that, until someone uses the player on this screen.
    #[serde(skip)]
    pub place: Option<Size<Pixels>>,
    /// The player does not get larger than this size by itself. A shorter playlist makes place for
    /// that, but nothing must jump under the pointer.
    #[serde(skip)]
    pub most: Option<u16>,
    /// What it had at the last click. Nothing gets larger until someone has not clicked for a
    /// moment.
    #[serde(skip)]
    pub clicked: Option<Clicked>,
    /// Whether it stays above other windows. On Linux, only the desktop knows that.
    pub is_above: bool,
    pub has_equalizer: bool,
    pub has_list: bool,
    /// The main window, the equalizer and the playlist show only their title.
    pub shades: [bool; 3],
    pub columns: i32,
    pub rows: i32,
    /// Shows MilkDrop beside the other windows.
    pub has_milkdrop: bool,
    /// How many columns and rows MilkDrop has more than the smallest window. Nothing until someone
    /// chose: then it is as high as the windows beside it.
    pub panel: Option<(i32, i32)>,
    /// MilkDrop has a window of its own now, and is not beside the others.
    #[serde(skip)]
    pub is_out: bool,
    /// The videos of songs are where MilkDrop is, as long as it is there.
    pub shows_video: bool,
    pub is_equalizer_on: bool,
    /// Uses the preset of each song.
    pub is_automatic: bool,
    pub sliders: Sliders,
    pub presets: BTreeMap<String, Sliders>,
    /// Presets by the ID of a song.
    pub songs_presets: BTreeMap<String, Sliders>,
    pub picture: Picture,
    pub bars: BarStyle,
    pub wave: WaveStyle,
    pub has_thin_bars: bool,
    pub has_peaks: bool,
    /// One of [`STAYS`].
    pub stay: Option<u16>,
    /// The names of presets of MilkDrop that do not come again.
    pub hidden_presets: BTreeSet<String>,
    pub skin: Option<PathBuf>,
    pub songs: Vec<Song>,
    /// The row of the current song.
    pub current: Option<usize>,
    /// Whether these are a mix. The playlist from before it is still there.
    pub is_mix: bool,
    /// Whether the other playlist is one.
    pub is_other_mix: bool,
    /// The songs from before the mix, or those of the mix after someone went back.
    pub other_songs: Vec<Song>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            volume: 80,
            balance: 0,
            shuffles: false,
            repeats: false,
            goes_on: true,
            stops_after: false,
            counts_down: false,
            size: None,
            larger: USUAL,
            screen: None,
            place: None,
            most: None,
            clicked: None,
            is_above: false,
            has_equalizer: true,
            has_list: true,
            shades: [false; 3],
            columns: 0,
            rows: 2,
            has_milkdrop: false,
            panel: None,
            is_out: false,
            shows_video: false,
            is_equalizer_on: true,
            is_automatic: false,
            sliders: Sliders::default(),
            presets: BTreeMap::new(),
            songs_presets: BTreeMap::new(),
            picture: Picture::default(),
            bars: BarStyle::default(),
            wave: WaveStyle::default(),
            has_thin_bars: false,
            has_peaks: true,
            stay: Some(30),
            hidden_presets: BTreeSet::new(),
            skin: None,
            songs: Vec::new(),
            current: None,
            is_mix: false,
            is_other_mix: false,
            other_songs: Vec::new(),
        }
    }
}

/// What the file had before there were more than two sizes.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Old {
    is_double: Option<bool>,
}

/// What the player had when someone clicked on it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Clicked {
    size: u16,
    /// The smallest place on the screen at one of several clicks.
    place: Option<Size<Pixels>>,
    /// How many steps MilkDrop was wider than the smallest one, if it was there.
    panel: Option<i32>,
}

/// What someone chose about how large everything is.
#[derive(Clone, Copy, Debug, Default)]
pub struct Wish {
    size: Option<u16>,
    most: Option<u16>,
    list: Steps,
    panel: Option<Steps>,
}

/// The smaller one of two places, as far as they are known.
fn least(places: [Option<Size<Pixels>>; 2]) -> Option<Size<Pixels>> {
    let known = places.into_iter().flatten();
    known.reduce(|one, other| one.min(&other))
}

impl Settings {
    /// Reads the file. Without a readable one, everything is as on the first day.
    #[must_use]
    pub fn load(path: &Path) -> Self {
        let file = std::fs::read(path).unwrap_or_default();
        let mut settings: Self = serde_json::from_slice(&file).unwrap_or_default();
        let old: Old = serde_json::from_slice(&file).unwrap_or_default();
        let old = old.is_double.map(|is| if is { USUAL } else { ORIGINAL });
        settings.size = settings.size.or(old).filter(|size| SIZES.contains(size));
        if !SIZES[1..].contains(&settings.larger) {
            settings.larger = USUAL;
        }
        settings.shows_video &= settings.has_milkdrop;
        settings.volume = settings.volume.clamp(0, 100);
        settings.balance = settings.balance.clamp(-100, 100);
        settings.columns = settings.columns.clamp(0, MOST_COLUMNS);
        settings.rows = settings.rows.clamp(0, MOST_ROWS);
        let clamp = |(columns, rows): (i32, i32)| {
            let columns = columns.clamp(0, MOST_COLUMNS);
            (columns, rows.clamp(0, MOST_ROWS))
        };
        settings.panel = settings.panel.map(clamp);
        if STAYS.iter().all(|(stay, _)| *stay != settings.stay) {
            settings.stay = Self::default().stay;
        }
        let presets = settings.presets.values_mut();
        let presets = presets.chain(settings.songs_presets.values_mut());
        for sliders in presets.chain([&mut settings.sliders]) {
            *sliders = sliders.valid();
        }
        settings
    }

    /// How large everything is now.
    #[must_use]
    pub fn layout(&self) -> Layout {
        let clicked = self.clicked.map(|clicked| clicked.size);
        let limits = [self.most, clicked].into_iter().flatten();
        let size = limits.fold(self.size.unwrap_or(USUAL), u16::min);
        let now = Layout::new(self, size, self.space());
        let Some(clicked) = self.clicked else {
            return now;
        };
        let before = Layout::new(self, size, clicked.place);
        let steps = |now: Steps, before: Steps| (now.0.min(before.0), now.1.min(before.1));
        let panel = steps(now.panel, before.panel);
        Layout {
            size: now.size,
            list: steps(now.list, before.list),
            panel: steps(panel, (clicked.panel.unwrap_or(panel.0), panel.1)),
        }
    }

    /// How much place the player has on the screen, if someone knows it.
    fn space(&self) -> Option<Size<Pixels>> {
        least([self.screen, self.place])
    }

    /// Someone clicks on the player, and maybe again.
    pub fn hold(&mut self) {
        let before = self.clicked.and_then(|clicked| clicked.place);
        let now = self.layout();
        let has_panel = controls::is_shown(Pane::Milkdrop, self);
        self.clicked = Some(Clicked {
            size: now.size,
            place: least([before, self.space()]),
            panel: has_panel.then_some(now.panel.0),
        });
    }

    /// The player has all of this screen again, if someone knows how large it is.
    pub fn use_screen(&mut self, screen: Option<Size<Pixels>>) {
        if let Some(screen) = screen.filter(|screen| self.screen != Some(*screen)) {
            (self.screen, self.most) = (Some(screen), None);
        }
        self.place = None;
    }

    /// What someone chose about how large everything is.
    #[must_use]
    pub const fn wish(&self) -> Wish {
        Wish {
            size: self.size,
            most: self.most,
            list: (self.columns, self.rows),
            panel: self.panel,
        }
    }

    pub const fn set_wish(&mut self, wish: Wish) {
        (self.size, self.most) = (wish.size, wish.most);
        (self.columns, self.rows) = wish.list;
        self.panel = wish.panel;
    }

    /// The size in percent. It is smaller than the chosen one while that does not fit.
    #[must_use]
    pub fn size(&self) -> u16 {
        self.layout().size
    }

    /// Whether the player could have this size now.
    #[must_use]
    pub fn has_place_for(&self, size: u16) -> bool {
        Layout::new(self, size, self.space()).size == size
    }

    /// Shows MilkDrop beside the others, and not in its own window.
    pub const fn show_milkdrop(&mut self) {
        (self.has_milkdrop, self.is_out) = (true, false);
    }

    /// Gives the playlist or MilkDrop this many steps more than the smallest size, or as many as
    /// the screen has place for. Everything else keeps its size, even if there is place for more.
    pub fn stretch(&mut self, pane: Pane, (columns, rows): Steps) {
        let wish = self.wish();
        let chosen = match pane {
            Pane::Milkdrop => controls::panel(self, wish.list),
            _ => wish.list,
        };
        let (before, size) = (controls::steps(pane, self), self.size());
        let clicked = self.clicked.take();
        let columns = columns.clamp(0, MOST_COLUMNS);
        let columns = self.last_fitting(size, pane, (before.0, columns), |to| (to, before.1));
        let rows = rows.clamp(0, MOST_ROWS);
        let rows = self.last_fitting(size, pane, (before.1, rows), |to| (columns, to));
        if (columns, rows) == before {
            self.set_wish(wish);
            self.clicked = clicked;
            return;
        }
        // It can be smaller than what someone chose, and only one direction has changed.
        let keep = |new, before, chosen| if new == before { chosen } else { new };
        let columns = keep(columns, before.0, chosen.0);
        self.set_steps(pane, (columns, keep(rows, before.1, chosen.1)));
        if self.size() != size {
            self.most = Some(size);
        }
    }

    /// Changes one of the steps from one number to another, or as far as there is place for it.
    fn last_fitting(
        &mut self,
        size: u16,
        pane: Pane,
        (from, to): (i32, i32),
        steps: impl Fn(i32) -> Steps,
    ) -> i32 {
        for to in (from..=to).rev() {
            self.set_steps(pane, steps(to));
            let layout = self.layout();
            if layout.size >= size && layout.steps(pane) == steps(to) {
                return to;
            }
        }
        let to = to.min(from);
        self.set_steps(pane, steps(to));
        to
    }

    fn set_steps(&mut self, pane: Pane, steps: Steps) {
        if pane == Pane::Milkdrop {
            self.panel = Some(steps);
        } else {
            (self.columns, self.rows) = steps;
        }
    }

    /// Chooses a size. The player has it as long as there is place for it.
    pub fn set_size(&mut self, size: u16) {
        (self.size, self.most, self.clicked) = (Some(size), None, None);
        if size > ORIGINAL {
            self.larger = size;
        }
    }

    /// Replaces the file. It is complete at any time.
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        let folder = path.parent().unwrap_or(Path::new("."));
        std::fs::create_dir_all(folder)?;
        let new = path.with_extension("new");
        let mut file = std::fs::File::create(&new)?;
        serde_json::to_writer_pretty(&mut file, self)?;
        file.flush()?;
        std::fs::rename(new, path)
    }
}

/// The next one of [`SIZES`], or the one before.
#[must_use]
pub fn next_size(now: u16, is_larger: bool) -> u16 {
    let mut sizes = SIZES.into_iter();
    let next = if is_larger {
        sizes.find(|size| *size > now)
    } else {
        sizes.rfind(|size| *size < now)
    };
    next.unwrap_or(now)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use gpui::px;

    fn on_screen(width: f32, height: f32) -> Settings {
        Settings {
            screen: Some(gpui::size(px(width), px(height))),
            ..Settings::default()
        }
    }

    #[test]
    fn settings_are_kept() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("new/player.json");
        assert_eq!(Settings::load(&path), Settings::default());
        let mut settings = Settings {
            volume: 12,
            size: Some(150),
            larger: 300,
            picture: Picture::Wave,
            skin: Some("/skins/one.wsz".into()),
            songs: vec![Song::default()],
            current: Some(0),
            stay: None,
            hidden_presets: BTreeSet::from(["Ana - Blue".into()]),
            has_milkdrop: true,
            panel: Some((1, 2)),
            ..on_screen(1920., 1080.)
        };
        settings.presets.insert("Mine".into(), Sliders::default());
        settings.save(&path).unwrap();
        assert_eq!(Settings::load(&path), settings);
        assert_eq!(path.parent().unwrap().read_dir().unwrap().count(), 1);
        assert!(settings.save(&path.join("below a file")).is_err());
    }

    #[test]
    fn the_player_is_as_large_as_the_screen_allows() {
        for (width, height, size) in [
            (550., 812., 200),
            (549., 812., 175),
            (550., 811., 175),
            (5500., 710., 150),
            (5500., 508., 125),
            (5500., 507., 100),
            (10., 10., 100),
            (9000., 9000., 200),
        ] {
            let settings = on_screen(width, height);
            assert_eq!(settings.size(), size, "{width} {height}");
        }
        let mut settings = on_screen(1100., 1624.);
        assert!(settings.has_place_for(400) && settings.has_place_for(100));
        settings.set_size(400);
        assert_eq!(settings.size(), 400);
        settings.screen = on_screen(1099.9, 1624.).screen;
        assert!(!settings.has_place_for(400));
        assert_eq!(settings.size(), 300);
        // Some desktops do not say it.
        settings.screen = None;
        assert_eq!(settings.size(), 400);
    }

    /// It gets narrower before everything gets smaller, and wide again when there is place.
    #[test]
    fn milkdrop_is_as_wide_as_the_screen_allows() {
        let shown = |settings: &Settings| (settings.layout().panel, settings.size());
        for (width, height, expected) in [
            (1350., 812., ((5, 10), 200)),
            (1349., 812., ((4, 10), 200)),
            (1250., 812., ((3, 10), 200)),
            (1249., 812., ((2, 10), 200)),
            (1100., 812., ((0, 10), 200)),
            // It cannot be smaller.
            (1099., 812., ((3, 10), 175)),
            // It would be too high at 200% anyway.
            (1349., 811., ((5, 10), 175)),
        ] {
            let mut settings = on_screen(width, height);
            settings.is_out = true;
            settings.show_milkdrop();
            assert_eq!(shown(&settings), expected, "{width} {height}");
            assert_eq!((settings.has_milkdrop, settings.is_out), (true, false));
            // Nobody chose this, so nobody has to choose it back.
            assert_eq!(settings.panel, None);
            settings.screen = None;
            assert_eq!(shown(&settings), ((5, 10), 200));
        }
        // It is as high as the others, also when they get longer.
        let mut settings = on_screen(1920., 1080.);
        settings.show_milkdrop();
        settings.set_size(300);
        assert_eq!(shown(&settings), ((5, 10), 250));
        settings.has_equalizer = false;
        assert_eq!(shown(&settings), ((3, 6), 300));
        settings.panel = Some((20, 4));
        assert_eq!(shown(&settings), ((3, 4), 300));
        settings.set_size(100);
        assert_eq!(shown(&settings), ((20, 4), 100));
    }

    /// No size is small enough, but shorter windows are.
    #[test]
    fn windows_get_smaller_when_no_size_fits() {
        for (width, height, list, panel, whole) in [
            (1550., 2088., (40, 60), (0, 30), (1550., 2088.)),
            // One pixel less, and it is one step shorter or narrower.
            (1550., 2087., (40, 59), (0, 30), (1550., 2059.)),
            (1549., 2088., (39, 60), (0, 30), (1525., 2088.)),
            // MilkDrop is only shorter when that is not enough.
            (1550., 986., (40, 22), (0, 30), (1550., 986.)),
            (1550., 985., (40, 21), (0, 29), (1550., 957.)),
            (549., 900., (0, 19), (0, 27), (550., 899.)),
            // Smaller than this does not exist.
            (10., 10., (0, 0), (0, 0), (550., 348.)),
        ] {
            let mut settings = Settings {
                size: Some(200),
                columns: 40,
                rows: 60,
                panel: Some((9, 30)),
                has_milkdrop: true,
                ..on_screen(width, height)
            };
            let expected = Layout {
                size: 100,
                list,
                panel,
            };
            assert_eq!(settings.layout(), expected, "{width} {height}");
            let whole = gpui::size(px(whole.0), px(whole.1));
            assert_eq!(controls::whole(&settings), whole, "{width} {height}");
            settings.screen = None;
            assert_eq!(controls::whole(&settings).height, px(4176.));
        }
        // The one that nobody made longer is as high as the others beside it.
        let mut settings = on_screen(1000., 500.);
        (settings.rows, settings.has_milkdrop) = (60, true);
        let layout = settings.layout();
        assert_eq!((layout.list, layout.panel), ((0, 5), (5, 13)));
    }

    /// What was hidden can come back when the player already fills the screen.
    #[test]
    fn a_size_that_does_not_fit_comes_back_later() {
        let mut settings = on_screen(1920., 1080.);
        settings.has_equalizer = false;
        settings.set_size(300);
        assert_eq!(settings.size(), 300);
        settings.has_equalizer = true;
        assert_eq!((settings.size(), settings.size), (250, Some(300)));
        settings.has_equalizer = false;
        assert_eq!(settings.size(), 300);
    }

    /// Someone holds the corner, and maybe moves it only a little.
    #[test]
    fn a_corner_that_stays_changes_nothing() {
        let mut settings = on_screen(1920., 1080.);
        settings.set_size(300);
        (settings.rows, settings.columns) = (2, 9);
        let before = settings.clone();
        assert_eq!(settings.size(), 250);
        for steps in [(9, 2), (9, 3), (9, 99)] {
            settings.stretch(Pane::List, steps);
            assert_eq!(settings, before, "{steps:?}");
        }
        // The size stays, and the chosen one can still come back.
        settings.stretch(Pane::List, (8, 2));
        assert_eq!((settings.size, settings.size()), (Some(300), 250));
        settings.has_equalizer = false;
        assert_eq!(settings.size(), 300);
        settings.has_equalizer = true;
        // Nothing jumps under the pointer when there is place for a larger size.
        settings.stretch(Pane::List, (8, 0));
        assert_eq!((settings.size, settings.size()), (Some(300), 250));
        settings.use_screen(settings.screen);
        assert_eq!(settings.size(), 250);
        settings.set_size(300);
        assert_eq!(settings.size(), 300);
        // A size that nobody chose stays like that.
        let mut settings = on_screen(1366., 768.);
        let size = settings.size();
        settings.stretch(Pane::List, (1, 2));
        assert_eq!((settings.size, settings.size()), (None, size));
    }

    /// Only what someone changes is theirs, and the rest waits for a larger screen.
    #[test]
    fn one_direction_does_not_change_the_other() {
        let mut settings = on_screen(1366., 768.);
        let large = on_screen(2560., 1440.).screen;
        settings.show_milkdrop();
        settings.panel = Some((20, 10));
        let shown = settings.layout().panel;
        assert_eq!((shown.0 < 20, shown.1), (true, 10));
        settings.stretch(Pane::Milkdrop, (shown.0, 9));
        assert_eq!(settings.panel, Some((20, 9)));
        settings.stretch(Pane::Milkdrop, (shown.0 - 1, 9));
        assert_eq!(settings.panel, Some((shown.0 - 1, 9)));
        // Nobody chose this one, which is as high as the others.
        settings.panel = None;
        let shown = settings.layout().panel;
        settings.stretch(Pane::Milkdrop, (1, shown.1));
        assert_eq!(settings.panel, Some((1, shown.1)));

        let mut settings = on_screen(1366., 768.);
        settings.rows = 40;
        let shown = settings.layout().list;
        assert!(shown.1 < 40);
        settings.stretch(Pane::List, (1, shown.1));
        assert_eq!((settings.columns, settings.rows), (1, 40));
        settings.stretch(Pane::List, (1, shown.1 - 1));
        assert_eq!((settings.columns, settings.rows), (1, shown.1 - 1));
        settings.columns = 40;
        let shown = settings.layout().list;
        settings.use_screen(large);
        assert!(settings.layout().list.0 >= shown.0);
        assert_eq!(settings.columns, 40);
    }

    /// Another screen has the usual size again.
    #[test]
    fn a_shorter_playlist_chooses_no_size() {
        for (rows, size) in [(10, 100), (6, 125)] {
            let mut settings = on_screen(1366., 768.);
            settings.rows = rows;
            assert_eq!(settings.size(), size);
            for less in 1..=rows {
                settings.stretch(Pane::List, (0, rows - less));
                assert_eq!((settings.size, settings.size()), (None, size));
            }
            settings.use_screen(None);
            settings.use_screen(settings.screen);
            assert_eq!(settings.size(), size);
            settings.use_screen(on_screen(2560., 1440.).screen);
            assert_eq!((settings.size, settings.size()), (None, 200));
        }
    }

    /// Two screens could send it back and forth.
    #[test]
    fn less_place_is_less_in_both_directions() {
        let mut settings = on_screen(1366., 768.);
        settings.show_milkdrop();
        (settings.panel, settings.rows) = (Some((19, 13)), 6);
        let before = controls::whole(&settings);
        settings.screen = on_screen(1280., 800.).screen;
        let after = controls::whole(&settings);
        assert!(after.width < before.width && after.height > before.height);
        settings.place = Some(gpui::size(px(1280.), before.height));
        let after = controls::whole(&settings);
        assert!(after.width < before.width && after.height <= before.height);
        settings.use_screen(None);
        assert_eq!(settings.place, None);
        assert!(controls::whole(&settings).height > before.height);
    }

    #[test]
    fn windows_grow_to_the_edge_of_the_screen() {
        let mut settings = on_screen(1000., 1000.);
        let list = |settings: &Settings| (settings.columns, settings.rows, settings.size());
        for (steps, expected) in [
            // One more would be 1040 wide or 1044 high.
            ((9, 5), (9, 5, 200)),
            ((10, 2), (9, 2, 200)),
            ((1, 6), (1, 5, 200)),
            ((99, 99), (9, 5, 200)),
            ((-1, -1), (0, 0, 200)),
        ] {
            settings.stretch(Pane::List, steps);
            assert_eq!(list(&settings), expected, "{steps:?}");
        }
        settings.screen = None;
        settings.stretch(Pane::List, (99, 99));
        assert_eq!(list(&settings), (MOST_COLUMNS, MOST_ROWS, 200));
        // Everything is too large already. It can get smaller, and the pixels stay as they are.
        settings.screen = on_screen(700., 700.).screen;
        assert_eq!(settings.size(), 100);
        settings.stretch(Pane::List, (41, 61));
        assert_eq!(list(&settings), (MOST_COLUMNS, MOST_ROWS, 100));
        settings.stretch(Pane::List, (1, 1));
        assert_eq!(list(&settings), (1, 1, 100));
        // MilkDrop is only as high as the main window beside it, which is 275 wide.
        settings.show_milkdrop();
        settings.stretch(Pane::Milkdrop, (9, 0));
        assert_eq!((settings.panel, settings.size()), (Some((6, 0)), 100));
        // A wider playlist takes the place from it.
        settings.has_equalizer = false;
        settings.stretch(Pane::List, (0, 1));
        settings.stretch(Pane::Milkdrop, (9, 5));
        assert_eq!(settings.layout().panel, (6, 5));
        settings.stretch(Pane::List, (4, 1));
        let layout = settings.layout();
        assert_eq!((layout.list, layout.panel), ((4, 1), (2, 5)));
        settings.stretch(Pane::List, (40, 1));
        let layout = settings.layout();
        assert_eq!((layout.list, layout.panel), ((6, 1), (0, 5)));
        // It does not get wider than the place that is left.
        settings.stretch(Pane::Milkdrop, (1, 5));
        assert_eq!(settings.layout().panel, (0, 5));
    }

    /// The wheel can turn while someone pulls a corner.
    #[test]
    fn a_click_does_not_change_what_a_corner_keeps() {
        let mut settings = on_screen(1920., 1080.);
        settings.set_size(400);
        settings.show_milkdrop();
        settings.panel = Some((5, 12));
        assert_eq!(settings.size(), 200);
        settings.hold();
        settings.stretch(Pane::Milkdrop, (5, 2));
        assert_eq!(settings.clicked, None);
        assert_eq!((settings.panel, settings.size()), (Some((5, 2)), 200));
        settings.most = None;
        assert_eq!(settings.size(), 250);
    }

    /// Someone can click, leave, and come back from a smaller screen much later.
    #[test]
    fn a_click_holds_what_someone_sees() {
        let mut settings = on_screen(2560., 1440.);
        settings.rows = 20;
        let large = settings.layout();
        settings.hold();
        settings.place = Some(gpui::size(px(1366.), px(768.)));
        let small = settings.layout();
        assert!(small.size < large.size && small.list.1 < 20);
        settings.hold();
        settings.place = None;
        assert_eq!(settings.layout(), small);
        settings.clicked = None;
        assert_eq!(settings.layout(), large);
    }

    /// In a smaller size, there is place for more of it.
    #[test]
    fn a_click_does_not_make_milkdrop_wider() {
        let mut settings = on_screen(1280., 1024.);
        settings.show_milkdrop();
        assert_eq!((settings.size(), settings.layout().panel.0), (200, 3));
        settings.hold();
        settings.place = Some(gpui::size(px(1366.), px(768.)));
        settings.screen = settings.place;
        let seen = settings.layout();
        assert_eq!((seen.size, seen.panel.0), (175, 3));
        settings.hold();
        assert_eq!(settings.layout(), seen);
        // Someone who pulls its corner wants that, or lets it go where it was.
        let mut pulled = settings.clone();
        pulled.stretch(Pane::Milkdrop, seen.panel);
        assert_eq!(pulled, settings);
        pulled.stretch(Pane::Milkdrop, (9, seen.panel.1));
        assert_eq!((pulled.size(), pulled.layout().panel.0), (175, 9));
        // One that was not there comes as large as it can be.
        settings.has_milkdrop = false;
        settings.hold();
        settings.show_milkdrop();
        assert_eq!(settings.layout().panel.0, 5);
    }

    #[test]
    fn sizes_go_up_and_down() {
        let mut settings = Settings::default();
        assert_eq!(settings.size(), 200);
        let mut step = |is_larger| {
            settings.set_size(next_size(settings.size(), is_larger));
            (settings.size(), settings.larger)
        };
        assert_eq!(
            [true; 4].map(&mut step).map(|size| size.0),
            [250, 300, 400, 400]
        );
        let down = [false; 8].map(&mut step);
        assert_eq!(
            down.map(|size| size.0),
            [300, 250, 200, 175, 150, 125, 100, 100]
        );
        // The last one that was larger than the original comes back.
        assert_eq!(down[7], (100, 125));
    }

    #[test]
    fn the_sizes_of_older_files_stay() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("player.json");
        for (text, size, larger) in [
            (r#"{"is_double": true}"#, Some(200), 200),
            (r#"{"is_double": false}"#, Some(100), 200),
            (r#"{"is_double": null}"#, None, 200),
            (r#"{"is_double": true, "size": 150}"#, Some(150), 200),
            (r#"{"size": 99, "larger": 125}"#, None, 125),
            (r#"{"size": 400, "larger": 100}"#, Some(400), 200),
            (r#"{"larger": 401}"#, None, 200),
        ] {
            std::fs::write(&path, text).unwrap();
            let settings = Settings::load(&path);
            assert_eq!((settings.size, settings.larger), (size, larger), "{text}");
        }
    }

    /// Someone can close it with its own window, which does not come back.
    #[test]
    fn a_video_needs_a_place() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("player.json");
        for (has_milkdrop, shows_video, expected) in [
            (true, true, true),
            (true, false, false),
            (false, true, false),
        ] {
            let settings = Settings {
                has_milkdrop,
                shows_video,
                ..Settings::default()
            };
            settings.save(&path).unwrap();
            assert_eq!(Settings::load(&path).shows_video, expected);
        }
    }

    #[test]
    fn a_strange_file_does_no_harm() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("player.json");
        std::fs::write(&path, "{").unwrap();
        assert_eq!(Settings::load(&path), Settings::default());
        let far = r#"{"preamp": 99, "bands": [-99, 0, 0, 0, 0, 0, 0, 0, 0, 0]}"#;
        let text = format!(
            r#"{{"volume": 101, "balance": -101, "columns": -1, "rows": 999, "sliders": {far},
                "presets": {{"a": {far}}}, "songs_presets": {{"b": {far}}}, "stay": 31,
                "panel": [-1, 999], "is_out": true, "unknown": 1}}"#
        );
        std::fs::write(&path, text).unwrap();
        let settings = Settings::load(&path);
        assert_eq!((settings.volume, settings.balance), (100, -100));
        assert_eq!((settings.columns, settings.rows), (0, MOST_ROWS));
        assert_eq!(settings.stay, Some(30));
        assert_eq!(
            (settings.panel, settings.is_out),
            (Some((0, MOST_ROWS)), false)
        );
        for sliders in [
            settings.sliders,
            settings.presets["a"],
            settings.songs_presets["b"],
        ] {
            assert_eq!((sliders.preamp, sliders.bands[0]), (12., -12.));
        }
        std::fs::write(
            &path,
            r#"{"volume": -1, "balance": 101, "columns": 99, "rows": -1, "panel": [99, -1]}"#,
        )
        .unwrap();
        let settings = Settings::load(&path);
        assert_eq!((settings.volume, settings.balance), (0, 100));
        assert_eq!((settings.columns, settings.rows), (MOST_COLUMNS, 0));
        assert_eq!(settings.panel, Some((MOST_COLUMNS, 0)));
    }
}
