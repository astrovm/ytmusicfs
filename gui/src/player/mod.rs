//! The player: its windows look and work like those of Winamp 2.
//!
//! The main window, the equalizer and the playlist are parts of one real window below each
//! other, because Wayland does not let a program place its windows.

pub mod controls;
pub mod draw;
pub mod list;
pub mod menu;
pub mod settings;
mod view;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use gpui::{
    AppContext as _, Bounds, ClipboardItem, Context, FocusHandle, PathPromptOptions, Pixels, Size,
    Task, Window, WindowHandle, point, px, size,
};

use crate::backend::Backend;
use crate::finder::Finder;
use crate::panel::Panel;
use crate::skin::Skin;
use crate::sound::deck::{Deck, End, State, Status};
use crate::sound::equalizer::{self, Sliders};
use crate::sound::music::{Music, Song};
use crate::sound::spectrum::{self, Bar, Spectrum};
use controls::{Act, Menu, PANES, Page, Pane, is_shown};
use list::List;
use menu::Found;
use settings::{Picture, Settings};
use view::{Held, Shown};

/// How often moving pictures change.
const TICK: Duration = Duration::from_millis(33);
/// A long title moves by one letter in this many ticks.
const LETTER: u32 = 7;
/// How long a paused clock is visible, and then hidden.
const BLINK: u32 = 30;
/// How long a message replaces the title.
const MESSAGE: u32 = 120;
/// How often the settings are saved.
const SAVE: u32 = 150;
/// After this many songs in a row that do not play, it is not the fault of the songs.
const MOST_FAILURES: usize = 5;

const HOME: &str = "https://github.com/astrovm/ytmusicfs";
const SKINS: &str = "https://skins.webamp.org/";

/// Where the player keeps its files.
#[derive(Clone, Debug, Default)]
pub struct Places {
    pub settings: PathBuf,
    /// Folders with skins. New ones go into the first one.
    pub skins: Vec<PathBuf>,
}

impl Places {
    /// The usual folders of the desktop.
    #[must_use]
    pub fn new(variable: impl Fn(&str) -> Option<PathBuf>) -> Self {
        let home = variable("HOME").unwrap_or_default();
        let folder = |name, usual: &str| {
            let folder = variable(name).filter(|folder| folder.is_absolute());
            folder.unwrap_or_else(|| home.join(usual))
        };
        let data = folder("XDG_DATA_HOME", ".local/share");
        Self {
            settings: folder("XDG_CONFIG_HOME", ".config").join("ytmusicfs/player.json"),
            skins: vec![
                data.join("ytmusicfs/skins"),
                data.join("audacious/Skins"),
                "/usr/share/audacious/Skins".into(),
            ],
        }
    }

    /// The skins in all folders, by name.
    fn find(&self) -> Vec<Found> {
        let entries = self
            .skins
            .iter()
            .filter_map(|folder| folder.read_dir().ok());
        let skins = entries.flatten().flatten().filter_map(|entry| {
            let path = entry.path();
            let is_file = path.extension().is_some_and(|kind| {
                kind.eq_ignore_ascii_case("wsz") || kind.eq_ignore_ascii_case("zip")
            });
            let name = if is_file {
                path.file_stem()
            } else {
                path.file_name()
            }?;
            let name = name.to_string_lossy().into_owned();
            (is_file || path.is_dir()).then_some(Found { name, path })
        });
        let mut skins: Vec<_> = skins.collect();
        skins.sort_by_key(|skin| skin.name.to_lowercase());
        skins
    }
}

/// What the player needs from the rest of the program.
#[derive(Clone)]
pub struct Services {
    pub backend: Backend,
    pub music: Music,
    pub deck: Arc<Deck>,
    pub places: Places,
}

/// Another window of the program.
struct Side<V> {
    window: Option<WindowHandle<V>>,
    is_opening: bool,
}

impl<V> Default for Side<V> {
    fn default() -> Self {
        Self {
            window: None,
            is_opening: false,
        }
    }
}

pub struct Player {
    services: Services,
    pub settings: Settings,
    /// What the file with the settings has.
    saved: Settings,
    pub list: List,
    skin: Arc<Skin>,
    skins: Vec<Found>,
    status: Status,
    /// The number of the next song in the deck, and its ID in the list.
    next: Option<(u64, u64)>,
    /// How many songs in a row did not play.
    failures: usize,
    ticks: u32,
    /// How many letters of a long title went by.
    letter: usize,
    /// Replaces the title until this tick.
    message: Option<(String, u32)>,
    spectrum: Spectrum,
    bars: Vec<Bar>,
    wave: Vec<usize>,
    /// The window that was used last. It gets the keys that mean something else in each one.
    active: Pane,
    first_row: usize,
    held: Option<Held>,
    open: Option<controls::Drawer>,
    pub(crate) menu: Option<menu::Open>,
    /// How many menus were opened.
    menus: u64,
    shown: [Shown; 3],
    /// The size that the window was asked to have.
    size: Size<Pixels>,
    focus: FocusHandle,
    finder: Side<Finder>,
    panel: Side<Panel>,
    _ticks: Task<anyhow::Result<()>>,
}

impl Player {
    pub fn new(services: Services, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let mut settings = Settings::load(&services.places.settings);
        settings.is_double.get_or_insert_with(|| {
            // Both windows below each other have to fit on the screen.
            let screen = window.display(cx).map(|display| display.bounds().size);
            screen.is_none_or(|screen| screen.height > px(900.))
        });
        let mut list = List::default();
        list.add(std::mem::take(&mut settings.songs));
        let current = settings.current.take();
        let current = current.and_then(|row| list.entries().get(row));
        let current = current.map(|entry| entry.id);
        list.set_current(current);
        let skin = settings
            .skin
            .as_ref()
            .and_then(|path| Skin::load(path).ok());
        let focus = cx.focus_handle();
        focus.focus(window, cx);
        cx.observe_window_activation(window, |this, window, cx| {
            if !window.is_window_active() {
                this.close_menu(cx);
            }
            cx.notify();
        })
        .detach();
        let ticks = cx.spawn_in(window, async move |this, cx| {
            loop {
                let wait = this.update(cx, Self::tick)?;
                cx.background_executor().timer(wait).await;
            }
        });
        let this = Self {
            services,
            saved: settings.clone(),
            settings,
            list,
            skin: skin.unwrap_or_else(Skin::usual),
            skins: Vec::new(),
            status: Status::default(),
            next: None,
            failures: 0,
            ticks: 0,
            letter: 0,
            message: None,
            spectrum: Spectrum::default(),
            bars: Vec::new(),
            wave: Vec::new(),
            active: Pane::Main,
            first_row: 0,
            held: None,
            open: None,
            menu: None,
            menus: 0,
            shown: Default::default(),
            size: Size::default(),
            focus,
            finder: Side::default(),
            panel: Side::default(),
            _ticks: ticks,
        };
        this.set_volume();
        this.set_equalizer();
        this
    }

    /// True once the windows were drawn.
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        self.shown[0].is_drawn()
    }

    /// Asks the command for its status.
    pub fn check(&self, cx: &gpui::App) -> Task<Result<(), String>> {
        let backend = self.services.backend.clone();
        cx.background_spawn(async move { backend.report().map(|_| ()) })
    }

    /// How large a pixel of the skin is.
    fn zoom(&self) -> f32 {
        if self.settings.is_double == Some(false) {
            1.
        } else {
            2.
        }
    }

    /// Where the visible windows are.
    fn places(&self) -> impl Iterator<Item = (Pane, Bounds<Pixels>)> {
        let zoom = self.zoom();
        let shown = PANES
            .into_iter()
            .filter(|pane| is_shown(*pane, &self.settings));
        shown.scan(0., move |top, pane| {
            let (width, height) = controls::size(pane, &self.settings);
            let place = Bounds::new(
                point(px(0.), px(*top)),
                size(px(width as f32 * zoom), px(height as f32 * zoom)),
            );
            *top += height as f32 * zoom;
            Some((pane, place))
        })
    }

    /// The size of all windows together.
    #[must_use]
    pub fn whole(&self) -> Size<Pixels> {
        self.places().fold(Size::default(), |whole, (_, place)| {
            size(whole.width.max(place.size.width), place.bottom())
        })
    }

    /// Makes the real window as large as those in it.
    fn fit(&mut self, window: &mut Window) {
        let whole = self.whole();
        if self.size != whole {
            self.size = whole;
            window.resize(whole);
            let places: Vec<_> = self.places().map(|(_, place)| place).collect();
            window.set_input_region(Some(&places));
        }
    }

    /// Looks what the deck does, and moves the pictures. Returns when to do it again.
    fn tick(&mut self, cx: &mut Context<Self>) -> Duration {
        self.follow();
        let is_moving = self.status.state == State::Playing;
        // Without music, only the title moves.
        let steps = if is_moving { 1 } else { LETTER };
        let before = self.ticks;
        self.ticks = self.ticks.wrapping_add(steps);
        let passed = |every: u32| before / every != self.ticks / every;
        if passed(LETTER) {
            self.letter = self.letter.wrapping_add(1);
        }
        if self
            .message
            .as_ref()
            .is_some_and(|message| before > message.1)
        {
            self.message = None;
        }
        if passed(SAVE) {
            self.save();
        }
        if is_moving {
            self.look();
        }
        cx.notify();
        TICK * steps
    }

    /// Prepares the picture on the left.
    fn look(&mut self) {
        let heard = self.services.deck.heard();
        let count = if self.settings.has_thin_bars {
            draw::COLUMNS
        } else {
            draw::BARS
        };
        match self.settings.picture {
            Picture::Spectrum => {
                let bars = self.spectrum.update(&heard, self.status.rate, count);
                self.bars = bars.to_vec();
            }
            Picture::Wave => self.wave = spectrum::wave(&heard, draw::COLUMNS),
            Picture::Nothing => {}
        }
    }

    /// Finds out what happened in the deck.
    fn follow(&mut self) {
        let status = self.services.deck.status();
        let old = std::mem::replace(&mut self.status, status);
        if let Some((_, id)) = self.next.filter(|next| next.0 == self.status.turn) {
            self.begin(id);
        }
        if self.status.seconds > 0. {
            self.failures = 0;
        }
        let is_new = (old.turn, &old.end) != (self.status.turn, &self.status.end);
        let Some(end) = self.status.end.clone().filter(|_| is_new) else {
            return;
        };
        match end {
            End::Finished => self.go(true),
            End::NoSound(reason) => self.say(reason),
            End::Failed(reason) => {
                let name = self
                    .list
                    .playing()
                    .map(|entry| (entry.id, entry.song.name()));
                let (id, name) = name.unwrap_or_default();
                self.list.set_failed(id, true);
                self.say(format!("{name}: {reason}"));
                self.failures += 1;
                if self.failures < MOST_FAILURES.min(self.list.entries().len()) {
                    self.go(true);
                }
            }
        }
    }

    /// Shows a message instead of the title for some time.
    pub fn say(&mut self, message: impl Into<String>) {
        self.message = Some((message.into(), self.ticks.wrapping_add(MESSAGE)));
        self.letter = 0;
    }

    /// Plays a song in the list.
    pub fn play(&mut self, id: u64) {
        let Some(entry) = self.list.find(id) else {
            return;
        };
        let song = entry.song.clone();
        self.list.set_failed(id, false);
        self.services.deck.play(&song);
        self.status = self.services.deck.status();
        self.begin(id);
    }

    /// The deck plays this song now.
    fn begin(&mut self, id: u64) {
        self.list.set_current(Some(id));
        self.letter = 0;
        self.show_current();
        self.plan();
        if self.settings.is_automatic {
            let song = self.list.playing().map(|entry| entry.song.id.clone());
            let presets = &self.settings.songs_presets;
            if let Some(sliders) = song.and_then(|song| presets.get(&song)).copied() {
                self.settings.sliders = sliders;
                self.set_equalizer();
            }
        }
    }

    /// Tells the deck what comes next, so that there is no gap.
    fn plan(&mut self) {
        let settings = &self.settings;
        let next = self
            .list
            .neighbor(true, settings.shuffles, settings.repeats);
        let next = next.and_then(|id| self.list.find(id));
        let next = next.filter(|_| self.status.state != State::Stopped);
        let song = next.map(|entry| entry.song.clone());
        if let Some(song) = &song {
            self.services.music.prepare(song);
        }
        let turn = self.services.deck.set_next(song);
        self.next = next.map(|entry| (turn, entry.id));
    }

    /// Goes to the next song or back. Without music, it is only chosen.
    fn go(&mut self, forward: bool) {
        let settings = &self.settings;
        let is_active = self.status.state != State::Stopped || self.status.end.is_some();
        let id = self
            .list
            .neighbor(forward, settings.shuffles, settings.repeats);
        match id {
            Some(id) if is_active => self.play(id),
            Some(id) => {
                self.list.set_current(Some(id));
                self.show_current();
            }
            None => {}
        }
    }

    /// Scrolls to the song that plays.
    fn show_current(&mut self) {
        if let Some(row) = self.list.current() {
            self.show_row(row);
        }
    }

    fn show_row(&mut self, row: usize) {
        let count = controls::row_count(&self.settings);
        let first = (row + 1).saturating_sub(count);
        self.first_row = self.first_row.clamp(first, row.max(first));
    }

    fn scroll_to(&mut self, first: i64) {
        let count = controls::row_count(&self.settings);
        let last = self.list.entries().len().saturating_sub(count);
        self.first_row = usize::try_from(first).unwrap_or(0).min(last);
    }

    /// Sends the volume to the deck. Ears need more than twice the sound for twice the volume.
    fn set_volume(&self) {
        let volume = (self.settings.volume as f32 / 100.).powi(2);
        self.services
            .deck
            .set_volume(volume, self.settings.balance as f32 / 100.);
    }

    fn set_equalizer(&self) {
        let settings = &self.settings;
        self.services
            .deck
            .set_equalizer(settings.is_equalizer_on, settings.sliders);
    }

    fn set_sliders(&mut self, sliders: Sliders) {
        self.settings.sliders = sliders;
        self.set_equalizer();
    }

    /// How long the current song is.
    fn length(&self) -> Option<f64> {
        let song = &self.list.playing()?.song;
        song.seconds
            .filter(|seconds| *seconds > 0)
            .map(|seconds| seconds as f64)
    }

    /// Goes to a part of the song, from 0 to 1.
    fn seek(&mut self, position: f64) {
        if let Some(length) = self.length() {
            self.services.deck.seek(position * length);
            self.status = self.services.deck.status();
        }
    }

    /// Writes the settings, if there is something new.
    pub fn save(&mut self) {
        let mut settings = self.settings.clone();
        settings.songs = self.list.songs().cloned().collect();
        settings.current = self.list.current();
        if settings != self.saved {
            if let Err(error) = settings.save(&self.services.places.settings) {
                self.say(format!("Cannot save the settings: {error}"));
            }
            self.saved = settings;
        }
    }

    /// Adds songs, and can play the first one.
    pub fn add(&mut self, songs: Vec<Song>, plays: bool, cx: &mut Context<Self>) {
        let first = self.list.add(songs);
        self.plan();
        if let Some(id) = first.filter(|_| plays) {
            self.play(id);
        }
        cx.notify();
    }

    /// The song that the user means: a selected one, or the current one.
    fn meant(&self) -> Option<&Song> {
        let entry = self.list.selected().next().or_else(|| self.list.playing());
        entry.map(|entry| &entry.song)
    }

    /// Does what a button, a menu or a key means.
    pub fn perform(&mut self, act: Act, window: &mut Window, cx: &mut Context<Self>) {
        let is_active = self.status.state != State::Stopped;
        match act {
            Act::Previous => self.go(false),
            Act::Next => self.go(true),
            Act::Play if self.status.state == State::Paused => self.services.deck.resume(),
            Act::Play => {
                let settings = &self.settings;
                let first = || self.list.neighbor(true, settings.shuffles, false);
                match self.list.playing().map(|entry| entry.id).or_else(first) {
                    Some(id) => self.play(id),
                    None => self.find(Page::Search, cx),
                }
            }
            Act::PlaySelected => {
                let id = self.list.selected().next().map(|entry| entry.id);
                if let Some(id) = id {
                    self.play(id);
                }
            }
            Act::Pause if self.status.state == State::Paused => self.services.deck.resume(),
            Act::Pause => self.services.deck.pause(),
            Act::Stop => self.services.deck.stop(),
            Act::Skip(seconds) if is_active => {
                self.services
                    .deck
                    .seek(self.status.seconds + f64::from(seconds));
            }
            Act::Skip(_) => {}
            Act::Louder(step) => {
                self.settings.volume = (self.settings.volume + step).clamp(0, 100);
                self.set_volume();
                self.say(format!("Volume: {}%", self.settings.volume));
            }
            Act::Scroll(rows) => self.scroll_to(self.first_row as i64 + i64::from(rows)),
            Act::Shuffle => {
                self.settings.shuffles = !self.settings.shuffles;
                self.list.shuffle(self.list.playing().map(|entry| entry.id));
                self.plan();
            }
            Act::Repeat => {
                self.settings.repeats = !self.settings.repeats;
                self.plan();
            }
            Act::Find(page) => self.find(page, cx),
            Act::Preferences => self.show_panel(cx),
            Act::Menu(_) => {}
            Act::About => cx.open_url(HOME),
            Act::MoreSkins => cx.open_url(SKINS),
            Act::Information => {
                if let Some(song) = self.meant() {
                    cx.open_url(&song.link());
                }
            }
            Act::CopyLinks => {
                let links: Vec<_> = self
                    .list
                    .selected()
                    .map(|entry| entry.song.link())
                    .collect();
                if !links.is_empty() {
                    cx.write_to_clipboard(ClipboardItem::new_string(links.join("\n")));
                    self.say(format!("Copied: {}", count(links.len(), "link")));
                }
            }
            Act::Paste => self.paste(window, cx),
            Act::SaveList => self.save_list(window, cx),
            Act::OpenList => self.open_file("Open a playlist", window, cx),
            Act::OpenSkin => self.open_file("Open a skin", window, cx),
            Act::Minimize => window.minimize_window(),
            Act::Quit => {
                self.save();
                cx.quit();
            }
            act => self.change(act, window),
        }
        self.status = self.services.deck.status();
        self.fit(window);
        cx.notify();
    }

    /// Changes the settings or the list.
    fn change(&mut self, act: Act, window: &mut Window) {
        let settings = &mut self.settings;
        let flip = |value: &mut bool| *value = !*value;
        match act {
            Act::CountDown => flip(&mut settings.counts_down),
            Act::Show(Pane::Equalizer) => flip(&mut settings.has_equalizer),
            Act::Show(_) => flip(&mut settings.has_list),
            Act::Shade(pane) => flip(&mut settings.shades[pane as usize]),
            Act::DoubleSize => settings.is_double = Some(settings.is_double == Some(false)),
            Act::EqualizerOn => flip(&mut settings.is_equalizer_on),
            Act::Automatic => flip(&mut settings.is_automatic),
            Act::Level(level) => settings.sliders.bands = [f32::from(level); equalizer::BANDS],
            Act::Preset(name) => {
                let mut usual = equalizer::presets();
                let usual = usual.find(|preset| preset.0 == name).map(|preset| preset.1);
                if let Some(sliders) = settings.presets.get(&name).copied().or(usual) {
                    settings.sliders = sliders;
                }
            }
            Act::ForgetPreset(name) => {
                settings.presets.remove(&name);
            }
            Act::KeepForSong | Act::ForgetForSong => {
                if let Some(entry) = self.list.playing() {
                    let song = entry.song.id.clone();
                    settings.songs_presets.remove(&song);
                    if act == Act::KeepForSong {
                        settings.songs_presets.insert(song, settings.sliders);
                        settings.is_automatic = true;
                    }
                }
            }
            Act::NextPicture => {
                settings.picture = match settings.picture {
                    Picture::Spectrum => Picture::Wave,
                    Picture::Wave => Picture::Nothing,
                    Picture::Nothing => Picture::Spectrum,
                };
            }
            Act::Picture(picture) => settings.picture = picture,
            Act::Bars(style) => settings.bars = style,
            Act::Wave(style) => settings.wave = style,
            Act::ThinBars => flip(&mut settings.has_thin_bars),
            Act::Peaks => flip(&mut settings.has_peaks),
            Act::Skin(path) => self.wear(path),
            Act::DesktopMenu => window.show_window_menu(window.mouse_position()),
            Act::SelectAll => self.list.select(|_| true),
            Act::SelectNone => self.list.select(|_| false),
            Act::SelectOthers => self.list.select(|entry| !entry.is_selected),
            act => self.edit(&act),
        }
        self.set_equalizer();
        self.scroll_to(self.first_row as i64);
        if !is_shown(self.active, &self.settings) {
            self.active = Pane::Main;
        }
    }

    /// Changes which songs are in the list, or their order.
    fn edit(&mut self, act: &Act) {
        match act {
            Act::Clear => self.list.remove(|_| true),
            Act::RemoveSelected => self.list.remove(|entry| entry.is_selected),
            Act::Crop => self.list.remove(|entry| !entry.is_selected),
            Act::RemoveRepeated => self.list.remove_repeated(),
            Act::RemoveFailed => self.list.remove(|entry| entry.has_failed),
            Act::Sort(order) => self.list.sort(*order),
            Act::Shift(down) => {
                self.list.shift(*down);
                self.show_row(self.list.row);
            }
            _ => return,
        }
        self.plan();
    }

    /// Changes the skin. Without a path it is the one of this app.
    fn wear(&mut self, path: Option<PathBuf>) {
        match path
            .as_deref()
            .map_or_else(|| Ok(Skin::usual()), Skin::load)
        {
            Ok(skin) => {
                self.skin = skin;
                self.settings.skin = path;
            }
            Err(error) => self.say(error),
        }
    }

    /// Opens a playlist or a skin from a file.
    pub fn open_path(&mut self, path: &Path, cx: &mut Context<Self>) {
        let kind = path
            .extension()
            .unwrap_or_default()
            .to_string_lossy()
            .to_lowercase();
        if ["m3u", "m3u8"].contains(&kind.as_str()) {
            match std::fs::read(path) {
                Ok(text) => {
                    let songs = list::from_m3u(&String::from_utf8_lossy(&text));
                    if songs.is_empty() {
                        self.say("This playlist has no songs from YouTube");
                    } else {
                        self.list.remove(|_| true);
                        self.first_row = 0;
                        self.add(songs, false, cx);
                    }
                }
                Err(error) => self.say(format!("Cannot open this playlist: {error}")),
            }
            return;
        }
        // Keeps a copy, so that it is still there tomorrow.
        let copy = self.services.places.skins.first().zip(path.file_name());
        let copy = copy.map(|(folder, name)| (folder, folder.join(name)));
        let result = Skin::load(path).and_then(|_| match copy {
            Some((folder, copy)) if path.is_file() && copy != path => {
                std::fs::create_dir_all(folder)
                    .and_then(|()| std::fs::copy(path, &copy))
                    .map(|_| copy)
                    .map_err(|error| format!("Cannot keep this skin: {error}"))
            }
            _ => Ok(path.to_owned()),
        });
        match result {
            Ok(path) => self.wear(Some(path)),
            Err(error) => self.say(error),
        }
        cx.notify();
    }

    /// Asks for a file and opens it.
    fn open_file(&mut self, question: &'static str, window: &Window, cx: &mut Context<Self>) {
        let answer = cx.prompt_for_paths(PathPromptOptions {
            files: true,
            directories: false,
            multiple: false,
            prompt: Some(question.into()),
        });
        cx.spawn_in(window, async move |this, cx| {
            let answer = answer.await;
            this.update(cx, |this, cx| match answer {
                Ok(Ok(Some(paths))) => {
                    for path in paths {
                        this.open_path(&path, cx);
                    }
                }
                Ok(Err(error)) => this.say(format!("Cannot ask for a file: {error}")),
                _ => {}
            })
        })
        .detach();
    }

    fn save_list(&mut self, window: &Window, cx: &mut Context<Self>) {
        let home = std::env::home_dir().unwrap_or_default();
        let answer = cx.prompt_for_new_path(&home, Some("playlist.m3u8"));
        cx.spawn_in(window, async move |this, cx| {
            let answer = answer.await;
            this.update(cx, |this, cx| {
                match answer {
                    Ok(Ok(Some(path))) => match std::fs::write(path, this.list.to_m3u()) {
                        Ok(()) => this.say("The playlist is saved"),
                        Err(error) => this.say(format!("Cannot save the playlist: {error}")),
                    },
                    Ok(Err(error)) => this.say(format!("Cannot ask for a file: {error}")),
                    _ => {}
                }
                cx.notify();
            })
        })
        .detach();
    }

    /// Adds what is behind a copied link.
    fn paste(&mut self, window: &Window, cx: &mut Context<Self>) {
        let text = cx.read_from_clipboard().and_then(|item| item.text());
        let links = text.unwrap_or_default();
        let links: Vec<_> = links
            .split_whitespace()
            .filter(|link| crate::sound::music::is_link(link))
            .map(str::to_owned)
            .collect();
        if links.is_empty() {
            self.say("Copy a link from YouTube Music first");
            return;
        }
        self.say("Looking for the songs…");
        let music = self.services.music.clone();
        let found = cx.background_spawn(async move {
            let songs = links.iter().map(|link| music.find(link));
            songs.collect::<Result<Vec<_>, _>>()
        });
        cx.spawn_in(window, async move |this, cx| {
            let found = found.await;
            this.update(cx, |this, cx| match found {
                Ok(songs) => {
                    let songs = songs.concat();
                    this.say(format!("Added: {}", count(songs.len(), "song")));
                    this.add(songs, false, cx);
                }
                Err(error) => this.say(error),
            })
        })
        .detach();
    }

    /// Opens the window that finds music.
    fn find(&mut self, page: Page, cx: &mut Context<Self>) {
        let is_open = self.finder.window.is_some_and(|finder| {
            let shown = finder.update(cx, |finder, window, cx| {
                finder.show(page, window, cx);
                window.activate_window();
            });
            shown.is_ok()
        });
        if is_open || std::mem::replace(&mut self.finder.is_opening, true) {
            return;
        }
        let (music, player) = (self.services.music.clone(), cx.entity());
        cx.spawn(async move |this, cx| {
            let finder = cx.update(|cx| crate::window::open_finder(page, music, &player, cx));
            let finder = finder.await;
            this.update(cx, |this, _| {
                this.finder.is_opening = false;
                match finder {
                    Ok(finder) => this.finder.window = Some(finder),
                    Err(error) => this.say(format!("Cannot open the window: {error}")),
                }
            })
        })
        .detach();
    }

    /// Opens the window with the mount, the cache and the browser.
    pub fn show_panel(&mut self, cx: &mut Context<Self>) {
        let is_open = self.panel.window.is_some_and(|panel| {
            let shown = panel.update(cx, |_, window, _| window.activate_window());
            shown.is_ok()
        });
        if is_open || std::mem::replace(&mut self.panel.is_opening, true) {
            return;
        }
        let services = self.services.clone();
        cx.spawn(async move |this, cx| {
            let (backend, music) = (services.backend, services.music);
            let panel = cx.update(|cx| crate::window::open_panel(backend, music, cx));
            let panel = panel.await;
            this.update(cx, |this, _| {
                this.panel.is_opening = false;
                match panel {
                    Ok(panel) => this.panel.window = Some(panel),
                    Err(error) => this.say(format!("Cannot open the window: {error}")),
                }
            })
        })
        .detach();
    }

    /// Opens a menu below this place.
    fn show_menu(
        &mut self,
        menu: Menu,
        place: Bounds<Pixels>,
        window: &Window,
        cx: &mut Context<Self>,
    ) {
        self.close_menu(cx);
        if menu == Menu::Skins {
            self.skins = self.services.places.find();
        }
        let song = self.list.playing().map(|entry| entry.song.id.as_str());
        let menu = menu::Open {
            kind: menu,
            items: menu::items(menu, &self.settings, &self.skins, song),
            place,
            row: None,
            window: None,
        };
        let opening = menu.show(&cx.weak_entity(), window, cx);
        self.menu = Some(menu);
        self.menus += 1;
        let number = self.menus;
        cx.spawn(async move |this, cx| {
            let window = opening.await;
            this.update(cx, |this, cx| {
                let is_wanted = this.menus == number && this.menu.is_some();
                match (window, &mut this.menu) {
                    (Ok(window), Some(menu)) if is_wanted => menu.window = Some(window),
                    // The user was faster than the desktop.
                    (Ok(window), _) => menu::close(window, cx),
                    (Err(error), _) => {
                        this.menu = None;
                        this.say(format!("Cannot open the menu: {error}"));
                    }
                }
            })
        })
        .detach();
        cx.notify();
    }

    fn close_menu(&mut self, cx: &mut Context<Self>) {
        let window = self.menu.take().and_then(|menu| menu.window);
        if let Some(window) = window {
            // The menu can be what calls this.
            cx.defer(move |cx| menu::close(window, cx));
        }
    }

    /// The text on the right of the main window.
    fn words(&self) -> String {
        if let Some((message, _)) = &self.message {
            return message.clone();
        }
        let Some(entry) = self.list.playing() else {
            return if self.list.is_empty() {
                "YTMusicFS: press L to find music".into()
            } else {
                format!("YTMusicFS {}", env!("CARGO_PKG_VERSION"))
            };
        };
        let row = self.list.current().unwrap_or(0) + 1;
        let time = entry
            .song
            .seconds
            .map(|seconds| format!(" ({})", draw::clock(seconds)));
        let is_loading = self.status.waits && self.status.seconds == 0.;
        let state = if is_loading { "[Loading] " } else { "" };
        format!(
            "{state}{row}. {}{}",
            entry.song.name(),
            time.unwrap_or_default()
        )
    }
}

/// "1 song" or "2 songs".
#[must_use]
pub fn count(count: usize, name: &str) -> String {
    format!("{count} {name}{}", if count == 1 { "" } else { "s" })
}

impl gpui::Focusable for Player {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}
