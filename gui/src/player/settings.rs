//! What the player remembers.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};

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

/// The playlist grows in steps of this many pixels to the right and down.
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
    /// Shows the time that is left.
    pub counts_down: bool,
    /// Nothing until someone chose: then it depends on the screen.
    pub is_double: Option<bool>,
    /// Whether it stays above other windows. On Linux, only the desktop knows that.
    pub is_above: bool,
    pub has_equalizer: bool,
    pub has_list: bool,
    /// The main window, the equalizer and the playlist show only their title.
    pub shades: [bool; 3],
    pub columns: i32,
    pub rows: i32,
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
            counts_down: false,
            is_double: None,
            is_above: false,
            has_equalizer: true,
            has_list: true,
            shades: [false; 3],
            columns: 0,
            rows: 2,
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

impl Settings {
    /// Reads the file. Without a readable one, everything is as on the first day.
    #[must_use]
    pub fn load(path: &Path) -> Self {
        let file = std::fs::read(path).unwrap_or_default();
        let mut settings: Self = serde_json::from_slice(&file).unwrap_or_default();
        settings.volume = settings.volume.clamp(0, 100);
        settings.balance = settings.balance.clamp(-100, 100);
        settings.columns = settings.columns.clamp(0, MOST_COLUMNS);
        settings.rows = settings.rows.clamp(0, MOST_ROWS);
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

    /// Chooses the size, unless someone did it before. Everything has to fit on the screen.
    pub fn fit(&mut self, screen_height: f32) {
        // Without a choice, the size is that of the double one.
        let height = f32::from(super::controls::whole(self).height);
        self.is_double.get_or_insert(height <= screen_height);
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

    #[test]
    fn settings_are_kept() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("new/player.json");
        assert_eq!(Settings::load(&path), Settings::default());
        let mut settings = Settings {
            volume: 12,
            is_double: Some(false),
            picture: Picture::Wave,
            skin: Some("/skins/one.wsz".into()),
            songs: vec![Song::default()],
            current: Some(0),
            stay: None,
            hidden_presets: BTreeSet::from(["Ana - Blue".into()]),
            ..Settings::default()
        };
        settings.presets.insert("Mine".into(), Sliders::default());
        settings.save(&path).unwrap();
        assert_eq!(Settings::load(&path), settings);
        assert_eq!(path.parent().unwrap().read_dir().unwrap().count(), 1);
        assert!(settings.save(&path.join("below a file")).is_err());
    }

    #[test]
    fn the_player_is_large_where_it_fits() {
        let mut settings = Settings::default();
        settings.fit(812.);
        assert_eq!(settings.is_double, Some(true));
        // Nobody changes what someone has chosen.
        settings.fit(100.);
        assert_eq!(settings.is_double, Some(true));
        let mut settings = Settings::default();
        settings.fit(811.);
        assert_eq!(settings.is_double, Some(false));
        settings.fit(2000.);
        assert_eq!(settings.is_double, Some(false));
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
                "unknown": 1}}"#
        );
        std::fs::write(&path, text).unwrap();
        let settings = Settings::load(&path);
        assert_eq!((settings.volume, settings.balance), (100, -100));
        assert_eq!((settings.columns, settings.rows), (0, MOST_ROWS));
        assert_eq!(settings.stay, Some(30));
        for sliders in [
            settings.sliders,
            settings.presets["a"],
            settings.songs_presets["b"],
        ] {
            assert_eq!((sliders.preamp, sliders.bands[0]), (12., -12.));
        }
        std::fs::write(
            &path,
            r#"{"volume": -1, "balance": 101, "columns": 99, "rows": -1}"#,
        )
        .unwrap();
        let settings = Settings::load(&path);
        assert_eq!((settings.volume, settings.balance), (0, 100));
        assert_eq!((settings.columns, settings.rows), (MOST_COLUMNS, 0));
    }
}
