//! What the player remembers.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use gpui::{Pixels, Size};
use serde::{Deserialize, Serialize};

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
    /// Stops when the current song is over, once.
    #[serde(skip)]
    pub stops_after: bool,
    /// Shows the time that is left.
    pub counts_down: bool,
    /// One of [`SIZES`]. Nothing until someone chose: then it depends on the screen.
    pub size: Option<u16>,
    /// The size that comes back after the original one.
    pub larger: u16,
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
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            volume: 80,
            balance: 0,
            shuffles: false,
            repeats: false,
            stops_after: false,
            counts_down: false,
            size: None,
            larger: USUAL,
            is_above: false,
            has_equalizer: true,
            has_list: true,
            shades: [false; 3],
            columns: 0,
            rows: 2,
            has_milkdrop: false,
            panel: None,
            is_out: false,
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
        }
    }
}

/// What the file had before there were more than two sizes.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Old {
    is_double: Option<bool>,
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

    /// This size, or the largest one that fits on the screen. The desktop does not always say how
    /// large that is.
    #[must_use]
    pub fn fitting(&self, size: u16, screen: Option<Size<Pixels>>) -> u16 {
        let Some(screen) = screen else { return size };
        let smaller = SIZES.into_iter().rev().filter(|other| *other < size);
        let mut sizes = std::iter::once(size).chain(smaller);
        let fits = sizes.find(|size| super::controls::fits(self, *size, screen));
        fits.unwrap_or(ORIGINAL)
    }

    /// Makes MilkDrop narrower as long as there is no place for it beside the others.
    pub fn fit_panel(&mut self, screen: Option<Size<Pixels>>) {
        use super::controls::{Pane, steps, whole};
        let Some(screen) = screen else { return };
        let (columns, rows) = steps(Pane::Milkdrop, self);
        for columns in (0..columns).rev() {
            if whole(self).width <= screen.width {
                break;
            }
            self.panel = Some((columns, rows));
        }
    }

    /// The size in percent.
    #[must_use]
    pub fn size(&self) -> u16 {
        self.size.unwrap_or(USUAL)
    }

    pub fn set_size(&mut self, size: u16) {
        self.size = Some(size);
        if size > ORIGINAL {
            self.larger = size;
        }
    }

    /// The next one of [`SIZES`], or the one before.
    #[must_use]
    pub fn next_size(&self, is_larger: bool) -> u16 {
        let now = self.size();
        let mut sizes = SIZES.into_iter();
        let next = if is_larger {
            sizes.find(|size| *size > now)
        } else {
            sizes.rfind(|size| *size < now)
        };
        next.unwrap_or(now)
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

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use gpui::px;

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
            ..Settings::default()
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
            let settings = Settings::default();
            let screen = Some(gpui::size(px(width), px(height)));
            let fitting = settings.fitting(settings.size(), screen);
            assert_eq!(fitting, size, "{width} {height}");
        }
        let settings = Settings::default();
        let screen = Some(gpui::size(px(1100.), px(1624.)));
        assert_eq!(
            [400, 100].map(|size| settings.fitting(size, screen)),
            [400, 100]
        );
        // Some desktops do not say it.
        assert_eq!(settings.fitting(400, None), 400);
    }

    #[test]
    fn milkdrop_is_as_wide_as_the_screen_allows() {
        for (width, panel) in [
            (None, None),
            (Some(1350.), None),
            (Some(1349.), Some((4, 10))),
            (Some(1250.), Some((3, 10))),
            (Some(1249.), Some((2, 10))),
            (Some(1100.), Some((0, 10))),
            // It cannot be smaller.
            (Some(100.), Some((0, 10))),
        ] {
            let mut settings = Settings {
                has_milkdrop: true,
                size: Some(200),
                ..Settings::default()
            };
            settings.fit_panel(width.map(|width| gpui::size(px(width), px(812.))));
            assert_eq!(settings.panel, panel, "{width:?}");
        }
    }

    #[test]
    fn sizes_go_up_and_down() {
        let mut settings = Settings::default();
        assert_eq!(settings.size(), 200);
        let mut step = |is_larger| {
            settings.set_size(settings.next_size(is_larger));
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
