//! The player: its windows look and work like those of Winamp 2.
//!
//! The main window, the equalizer and the playlist are parts of one real window below each
//! other, because Wayland does not let a program place its windows.

pub mod controls;
pub mod draw;
mod layout;
pub mod list;
pub mod menu;
pub mod settings;
pub mod similar;
pub mod view;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use gpui::{
    AnyWindowHandle, App, AppContext as _, Bounds, ClipboardItem, Context, Entity, FocusHandle,
    PathPromptOptions, Pixels, PlatformDisplay, Point, Size, Task, Window, WindowHandle,
};
use tempfile::NamedTempFile;

use crate::backend::Backend;
use crate::desktop;
use crate::finder::Finder;
use crate::panel::Panel;
use crate::skin::{Original, Skin};
use crate::sound::deck::{Deck, End, State, Status};
use crate::sound::equalizer::{self, Sliders};
use crate::sound::music::{Music, Song};
use crate::sound::spectrum::{self, Bar, Spectrum};
use crate::visual::film::{Film, Search, Seen};
use crate::visual::show::{Start, Step};
use crate::visual::view::Visual;
use crate::window::open_finder;
use controls::{Act, Control, Key, Menu, PANES, Page, Pane, is_shown};
use list::List;
use menu::{Found, Known};
use settings::{ORIGINAL, Picture, Settings, USUAL, next_size};
use similar::{Similar, Which};
use view::{Held, Shown};

/// How often moving pictures change.
const TICK: Duration = Duration::from_millis(33);
/// A long title moves by one letter in this many ticks.
const LETTER: u32 = 7;
/// How long a paused clock is visible, and then hidden.
const BLINK: u32 = 30;
/// How long a message replaces the title.
const MESSAGE: u32 = 120;
const LOOKING: &str = "Looking for the video…";
/// How often the settings are saved.
const SAVE: u32 = 150;
/// After this many seconds, a song is probably played to its end.
const SETTLED: f64 = 2.;
/// How long after a window has moved nothing else happens to it.
const MOVE: Duration = Duration::from_millis(300);
/// How long nobody clicks before the size changes by itself. A slow double click is shorter.
const PAUSE: Duration = Duration::from_millis(600);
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
        let audacious = "usr/share/audacious/Skins";
        Self {
            settings: folder("XDG_CONFIG_HOME", ".config").join("ytmusicfs/player.json"),
            skins: vec![
                data.join("ytmusicfs/skins"),
                data.join("audacious/Skins"),
                // A Flatpak has its own data, and the skins stay where they are.
                home.join(".local/share/audacious/Skins"),
                Path::new("/").join(audacious),
                // Where a Flatpak sees the programs of the computer.
                Path::new("/run/host").join(audacious),
            ],
        }
    }

    /// Where new skins go.
    fn new_skins(&self) -> &Path {
        self.skins.first().map_or(Path::new(""), PathBuf::as_path)
    }

    /// The skins in all folders, by name.
    fn find(&self) -> Vec<Found> {
        let mut folders: Vec<_> = self.skins.iter().collect();
        // Usually, the data of the desktop is in the home folder.
        folders.dedup();
        let folders = folders.into_iter();
        let entries = folders.filter_map(|folder| folder.read_dir().ok());
        let skins = entries.flatten().flatten().filter_map(|entry| {
            let path = entry.path();
            let name = skin_name(&path);
            (is_packed(&path) || path.is_dir()).then_some(Found { name, path })
        });
        let mut skins: Vec<_> = skins.collect();
        skins.sort_by_key(|skin| skin.name.to_lowercase());
        skins
    }
}

/// Whether a skin is in one file. The others are folders.
fn is_packed(skin: &Path) -> bool {
    skin.extension()
        .is_some_and(|kind| kind.eq_ignore_ascii_case("wsz") || kind.eq_ignore_ascii_case("zip"))
}

/// The part of the screen with this window that is free for windows. Not every desktop says it.
fn screen_of(window: &Window, cx: &gpui::App) -> Option<Bounds<Pixels>> {
    let display = window.display(cx)?;
    let (scale, desktop) = (window.scale_factor(), cx.compositor_name());
    Some(free(&*display, scale, desktop))
}

/// The free part of a screen. Wayland rounds its scale up to a whole number, and only a window
/// knows the real one. GPUI does not say when a screen there stands on its side.
fn free(screen: &dyn PlatformDisplay, scale: f32, desktop: &str) -> Bounds<Pixels> {
    let screen = screen.visible_bounds();
    if desktop != "Wayland" {
        return screen;
    }
    let factor = scale.ceil() / scale;
    screen.map(|length| length * factor)
}

fn skin_name(skin: &Path) -> String {
    let name = if is_packed(skin) {
        skin.file_stem()
    } else {
        skin.file_name()
    };
    name.unwrap_or_default().to_string_lossy().into_owned()
}

/// Copies a file. Under its new name it is only there when it is complete.
fn copy_whole(from: &Path, to: &Path) -> std::io::Result<()> {
    let folder = to.parent().unwrap_or(to);
    std::fs::create_dir_all(folder)?;
    let mut new = NamedTempFile::new_in(folder)?;
    std::io::copy(&mut File::open(from)?, &mut new)?;
    new.as_file().sync_all()?;
    new.persist(to)?;
    Ok(())
}

/// Words that replace the title.
struct Message {
    words: String,
    /// The last tick with them.
    until: u32,
    /// Whether a screen reader already knows, because a control said it.
    is_known: bool,
}

/// What the player needs from the rest of the program.
#[derive(Clone)]
pub struct Services {
    pub backend: Backend,
    pub music: Music,
    pub deck: Arc<Deck>,
    pub places: Places,
    /// Starts MilkDrop.
    pub artist: Arc<Start>,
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
    /// Its window.
    main: AnyWindowHandle,
    pub settings: Settings,
    /// What the file with the settings has.
    saved: Settings,
    /// Why they were not saved.
    trouble: Option<String>,
    /// The sliders from before this song.
    earlier: Sliders,
    /// This song has its own, and after it the earlier ones come back.
    has_own_sliders: bool,
    pub list: List,
    similar: Similar,
    skin: Arc<Skin>,
    skins: Vec<Found>,
    /// The skins that are on their way.
    coming: Vec<&'static Original>,
    /// The one of them that is worn once it arrives.
    wanted: Option<&'static Original>,
    status: Status,
    /// See [`Self::last_end`]. This one is counted already.
    ended: Option<(u64, End)>,
    /// The number of the next song in the deck, and its ID in the list.
    next: Option<(u64, u64)>,
    /// The last song that the command got ready.
    prepared: Option<u64>,
    /// How many songs in a row did not play.
    failures: usize,
    ticks: u32,
    /// How many letters of a long title went by. Someone can also pull them back.
    letter: i32,
    message: Option<Message>,
    spectrum: Spectrum,
    bars: Vec<Bar>,
    wave: Vec<usize>,
    /// The window that was used last. It gets the keys that mean something else in each one.
    active: Pane,
    first_row: usize,
    held: Option<Held>,
    /// The key that asked YouTube Music for something, while someone holds it. See
    /// [`desktop::held_key`].
    key: Option<String>,
    /// Whether the desktop moves the player by its title. Nobody tells when that ends, but then the
    /// pointer moves without a button.
    is_dragged: bool,
    /// The control that was pressed last. It needs no tip until the pointer was elsewhere.
    pressed: Option<Key>,
    /// How far the wheel was turned since the last whole step.
    wheel: f32,
    open: Option<controls::Drawer>,
    pub(crate) menu: Option<menu::Open>,
    /// How many menus were opened.
    menus: u64,
    shown: [Shown; PANES.len()],
    /// The size that the window was asked to have.
    size: Size<Pixels>,
    /// How large it was at last.
    real_size: Size<Pixels>,
    /// Where the visible windows are in it.
    places: Vec<(Pane, Bounds<Pixels>)>,
    focus: FocusHandle,
    /// The controls that had the keyboard, or could have had it.
    focuses: Vec<(Key, FocusHandle)>,
    finder: Side<Finder>,
    panel: Side<Panel>,
    visual: Option<WindowHandle<Visual>>,
    /// MilkDrop, as long as someone sees it here or in its own window.
    film: Option<Entity<Film>>,
    /// The videos that are looked for, also for a panel that is gone.
    searches: Vec<Search>,
    seen: Seen,
    /// Waits until the desktop has moved the player to another screen.
    move_ends: Task<anyhow::Result<()>>,
    /// Waits for the click that brought the player to the front.
    wakes: Task<anyhow::Result<()>>,
    /// Whether it got larger, and can be over the edge of the screen now.
    has_grown: bool,
    /// The number of the last window that was opened for MilkDrop.
    openings: u32,
    _ticks: Task<anyhow::Result<()>>,
}

impl Player {
    pub fn new(
        services: Services,
        mut settings: Settings,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let saved = settings.clone();
        let mut list = List::default();
        list.add(std::mem::take(&mut settings.songs));
        let current = settings.current.take();
        let current = current.and_then(|row| list.entries().get(row));
        let current = current.map(|entry| entry.id);
        list.set_current(current);
        list.shuffle(current);
        let mut similar = Similar::default();
        similar.other.swap(&mut list);
        list.add(std::mem::take(&mut settings.other_songs));
        similar.other.swap(&mut list);
        let skin = settings
            .skin
            .as_ref()
            .and_then(|path| Skin::load(path).ok());
        let focus = cx.focus_handle();
        focus.focus(window, cx);
        cx.observe_window_activation(window, |this, window, cx| {
            if window.is_window_active() {
                this.wake(window, cx);
            } else {
                this.wakes = Task::ready(Ok(()));
                desktop::follow();
                // Another window sees how it goes up.
                this.key = None;
                Self::leave(window.window_handle(), cx);
            }
            cx.notify();
        })
        .detach();
        cx.on_app_quit(|this, _| {
            this.save();
            std::future::ready(())
        })
        .detach();
        cx.observe_window_display(window, |this, window, cx| this.notice_screen(window, cx))
            .detach();
        cx.observe_window_bounds(window, |this, window, cx| {
            // It can have another scale now.
            this.notice_screen(window, cx);
            let new = window.viewport_size();
            let old = std::mem::replace(&mut this.real_size, new);
            // Someone can still move it over the edge.
            this.has_grown |= new.width > old.width || new.height > old.height;
            this.stay_on_screen();
        })
        .detach();
        let ticks = cx.spawn_in(window, async move |this, cx| {
            loop {
                let wait = this.update(cx, Self::tick)?;
                cx.background_executor().timer(wait).await;
            }
        });
        let mut this = Self {
            services,
            main: window.window_handle(),
            saved,
            trouble: None,
            earlier: Sliders::default(),
            has_own_sliders: false,
            settings,
            list,
            similar,
            skin: skin.unwrap_or_else(Skin::usual),
            skins: Vec::new(),
            coming: Vec::new(),
            wanted: None,
            status: Status::default(),
            ended: None,
            next: None,
            prepared: None,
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
            key: None,
            is_dragged: false,
            pressed: None,
            wheel: 0.,
            open: None,
            menu: None,
            menus: 0,
            shown: Default::default(),
            size: window.viewport_size(),
            real_size: window.viewport_size(),
            places: Vec::new(),
            focus,
            focuses: Vec::new(),
            finder: Side::default(),
            panel: Side::default(),
            visual: None,
            film: None,
            searches: Vec::new(),
            seen: Seen::default(),
            move_ends: Task::ready(Ok(())),
            wakes: Task::ready(Ok(())),
            has_grown: false,
            openings: 0,
            _ticks: ticks,
        };
        this.set_volume();
        this.set_equalizer();
        this.show_current();
        this.accept_pointer(window);
        this
    }

    /// True once the windows were drawn.
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        self.shown[0].is_drawn()
    }

    /// Asks the command for its status, and starts MilkDrop once.
    pub fn check(&self, cx: &gpui::App) -> Task<Result<(), String>> {
        let backend = self.services.backend.clone();
        let start = Arc::clone(&self.services.artist);
        cx.background_spawn(async move {
            backend.report()?;
            let started = start().map(drop);
            started.map_err(|error| format!("MilkDrop does not start: {error:#}"))
        })
    }

    /// Makes the real window as large as those in it.
    fn fit(&mut self, window: &mut Window) {
        let whole = controls::whole(&self.settings);
        if self.size != whole {
            self.size = whole;
            window.resize(whole);
        }
        self.accept_pointer(window);
    }

    /// Finds out where the pointer does something, and lets it through everywhere else. X11
    /// does not do the second part.
    fn accept_pointer(&mut self, window: &mut Window) {
        self.places = controls::places(&self.settings).collect();
        let places: Vec<_> = self.places.iter().map(|(_, place)| *place).collect();
        window.set_input_region(Some(&places));
    }

    /// The window below the pointer.
    fn pane_at(&self, pointer: Point<Pixels>) -> Option<Pane> {
        let mut places = self.places.iter();
        let (pane, _) = places.find(|(_, place)| place.contains(&pointer))?;
        Some(*pane)
    }

    /// Looks what the deck does, and moves the pictures. Returns when to do it again.
    fn tick(&mut self, cx: &mut Context<Self>) -> Duration {
        self.follow();
        self.follow_account(cx);
        self.go_on(cx);
        self.watch(cx);
        let is_moving = self.status.state == State::Playing;
        // Without music, only the title moves.
        let steps = if is_moving { 1 } else { LETTER };
        let before = self.ticks;
        self.ticks = self.ticks.wrapping_add(steps);
        let passed = |every: u32| before / every != self.ticks / every;
        let is_pulled = |held: &Held| held.what.1 == Control::Words;
        if passed(LETTER) && !self.held.as_ref().is_some_and(is_pulled) {
            self.letter = self.letter.wrapping_add(1);
        }
        if self
            .message
            .as_ref()
            .is_some_and(|message| before > message.until)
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
        let heard = self.services.deck.heard(Instant::now());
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

    /// Asks the deck what it does. The sliders of a song end with the music.
    fn ask_deck(&mut self) {
        self.status = self.services.deck.status();
        if self.status.state == State::Stopped {
            self.give_sliders_back();
        }
    }

    fn give_sliders_back(&mut self) {
        if std::mem::take(&mut self.has_own_sliders) {
            self.set_sliders(self.earlier);
        }
    }

    /// Goes to a time in the song.
    fn seek(&mut self, seconds: f64) {
        self.services.deck.seek(seconds);
        self.ask_deck();
    }

    /// Finds out what happened in the deck.
    fn follow(&mut self) {
        self.ask_deck();
        if let Some((_, id)) = self.next.filter(|next| next.0 == self.status.turn) {
            self.begin(id);
        }
        if self.status.seconds > 0. {
            self.failures = 0;
        }
        self.prepare();
        let ended = self.last_end();
        if ended == self.ended {
            return;
        }
        self.ended.clone_from(&ended);
        let Some((_, end)) = ended else {
            return;
        };
        let stops = std::mem::take(&mut self.settings.stops_after);
        if stops {
            self.similar.stopped = Some(self.status.turn);
        }
        match end {
            End::Finished if !stops => self.go(true),
            End::Finished => {}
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
                if !stops && self.failures < MOST_FAILURES.min(self.list.entries().len()) {
                    self.go(true);
                }
            }
        }
    }

    /// The turn of the last song that ended by itself, and how.
    fn last_end(&self) -> Option<(u64, End)> {
        let end = self.status.end.clone();
        end.map(|end| (self.status.turn, end))
    }

    /// Shows a message instead of the title for some time.
    pub fn say(&mut self, message: impl Into<String>) {
        self.say_until(self.ticks.wrapping_add(MESSAGE), message.into());
    }

    /// Like [`Self::say`], until there is something else to say.
    fn say_for_long(&mut self, message: impl Into<String>) {
        self.say_until(u32::MAX, message.into());
    }

    fn say_until(&mut self, until: u32, words: String) {
        self.message = Some(Message {
            words,
            until,
            is_known: false,
        });
        self.letter = 0;
    }

    /// Lets the command download the next song, as soon as it seems that it will be played.
    fn prepare(&mut self) {
        let next = self.next.map(|(_, id)| id);
        if self.status.seconds < SETTLED || next == self.prepared {
            return;
        }
        self.prepared = next;
        if let Some(entry) = next.and_then(|id| self.list.find(id)) {
            self.services.music.prepare(&entry.song);
        }
    }

    /// Plays the song in the list that someone has chosen. A shuffled list goes on with all the
    /// others.
    pub fn play(&mut self, id: u64) {
        // A mix that someone wanted before comes too late now.
        self.wish();
        self.list.shuffle(Some(id));
        self.start(id);
    }

    /// Plays a song in the list.
    fn start(&mut self, id: u64) {
        let Some(entry) = self.list.find(id) else {
            return;
        };
        let song = entry.song.clone();
        self.list.set_failed(id, false);
        self.services.deck.play(&song);
        self.ask_deck();
        self.begin(id);
    }

    /// The deck plays this song now.
    fn begin(&mut self, id: u64) {
        self.list.set_current(Some(id));
        self.similar.plays = self.list.playing().map(|entry| entry.song.clone());
        self.letter = 0;
        self.show_current();
        self.plan();
        self.give_sliders_back();
        self.earlier = self.settings.sliders;
        let song = self.similar.plays.as_ref();
        let own = song.and_then(|song| self.settings.songs_presets.get(&song.id));
        if let Some(own) = own.copied().filter(|_| self.settings.is_automatic) {
            self.set_sliders(own);
            self.has_own_sliders = true;
        }
    }

    /// The song that comes after the current one, or before it.
    fn neighbor(&self, forward: bool) -> Option<u64> {
        let settings = &self.settings;
        self.list
            .neighbor(forward, settings.shuffles, settings.repeats)
    }

    /// Tells the deck what comes next, so that there is no gap.
    fn plan(&mut self) {
        let next = self.neighbor(true).and_then(|id| self.list.find(id));
        let goes_on = self.status.state != State::Stopped && !self.settings.stops_after;
        let next = next.filter(|_| goes_on);
        let song = next.map(|entry| entry.song.clone());
        // When the deck is already further, it says so soon, and what comes next is another song.
        if let Some(turn) = self.services.deck.set_next(self.status.turn, song) {
            self.next = next.map(|entry| (turn, entry.id));
        }
    }

    /// Goes to the next song or back.
    fn go(&mut self, forward: bool) {
        self.go_to(self.neighbor(forward));
    }

    /// Goes to a song in the list. Without music, it is only chosen.
    fn go_to(&mut self, id: Option<u64>) {
        let is_active = self.status.state != State::Stopped || self.status.end.is_some();
        match id {
            Some(id) if is_active => self.start(id),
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
        // While only the title is there, this is the first row that comes back.
        let count = controls::row_count(&self.settings).max(1);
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

    /// The song that plays, even when it is not in the playlist anymore, or that would play.
    fn now(&self) -> Option<&Song> {
        let plays = self.similar.plays.as_ref();
        let plays = plays.filter(|_| self.status.state != State::Stopped);
        plays.or_else(|| self.list.playing().map(|entry| &entry.song))
    }

    /// How long the current song is.
    fn length(&self) -> Option<f64> {
        let song = self.now()?;
        song.seconds
            .filter(|seconds| *seconds > 0)
            .map(|seconds| seconds as f64)
    }

    /// Goes to the time that someone wrote, or says why not.
    pub fn go_to_time(&mut self, words: &str) -> Result<(), String> {
        self.follow();
        let seconds = seconds(words).ok_or("Write a time, for example 1:30")?;
        if self.status.state == State::Stopped {
            return Err("No song plays now".into());
        }
        if let Some(length) = self.length().filter(|length| seconds > *length) {
            let length = draw::clock(length as u64);
            return Err(format!("The song has only {length}"));
        }
        self.seek(seconds);
        Ok(())
    }

    /// Goes to a part of the song, from 0 to 1.
    fn seek_part(&mut self, position: f64) {
        self.follow();
        if let Some(length) = self.length() {
            self.seek(position * length);
        }
    }

    /// Writes the settings, if there is something new.
    pub fn save(&mut self) {
        let mut settings = self.settings.clone();
        settings.songs = self.list.songs().cloned().collect();
        settings.current = self.list.current();
        settings.other_songs = self.similar.other.songs().cloned().collect();
        if self.has_own_sliders {
            settings.sliders = self.earlier;
        }
        // The file does not have these, and they come and go.
        (settings.place, settings.most, settings.clicked) = (None, None, None);
        if settings == self.saved {
            return;
        }
        let result = settings.save(&self.services.places.settings);
        let trouble = result.err().map(|error| error.to_string());
        if trouble.is_none() {
            self.saved = settings;
        }
        if trouble != self.trouble {
            if let Some(error) = &trouble {
                self.say(format!("Cannot save the settings: {error}"));
            }
            self.trouble = trouble;
        }
    }

    /// Adds songs, and can play the first one.
    pub fn add(&mut self, songs: Vec<Song>, plays: bool, cx: &mut Context<Self>) {
        self.forget_mix();
        let first = self.list.add(songs);
        self.plan();
        if let Some(id) = first.filter(|_| plays) {
            self.play(id);
        }
        cx.notify();
    }

    /// Adds songs that come after the current one.
    pub fn add_next(&mut self, songs: Vec<Song>, cx: &mut Context<Self>) {
        self.forget_mix();
        self.list.put_next(songs);
        self.plan();
        cx.notify();
    }

    /// The song that the user means: a selected one, or the current one.
    fn meant(&self, which: Which) -> Option<&Song> {
        let selected = self.list.selected().next();
        let selected = selected.filter(|_| which == Which::Selected);
        selected.map(|entry| &entry.song).or_else(|| self.now())
    }

    /// Does what the pointer means. Someone can click there again at once, so the player gets larger
    /// later. See [`Self::wake`].
    fn click(&mut self, act: Act, window: &mut Window, cx: &mut Context<Self>) {
        self.settings.hold();
        self.act(act, self.settings.size(), window, cx);
    }

    /// Does what a menu, a key or another window means. They do not need the pointer here.
    pub fn perform(&mut self, act: Act, window: &mut Window, cx: &mut Context<Self>) {
        let seen = self.settings.size();
        self.settings.clicked = None;
        self.act(act, seen, window, cx);
    }

    /// Does something for someone who sees the player in this size.
    fn act(&mut self, act: Act, seen: u16, window: &mut Window, cx: &mut Context<Self>) {
        // The next song can have begun since the last tick.
        self.follow();
        self.learn_screen(window, cx);
        let mut before = self.settings.size().min(seen);
        if act.chooses_music() {
            // A mix that someone wanted before comes too late now.
            self.wish();
        }
        match act {
            Act::Previous => self.go(false),
            Act::Next => self.go(true),
            Act::Play if self.status.state == State::Paused => self.services.deck.resume(),
            Act::Play => {
                self.wish();
                let settings = &self.settings;
                let first = || self.list.neighbor(true, settings.shuffles, false);
                match self.list.playing().map(|entry| entry.id).or_else(first) {
                    Some(id) => self.start(id),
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
            Act::Stop | Act::FadeOut => {
                self.settings.stops_after = false;
                self.similar.stopped = Some(self.status.turn);
                if act == Act::Stop {
                    self.services.deck.stop();
                } else {
                    self.services.deck.fade_out();
                }
            }
            Act::StopAfter => {
                self.settings.stops_after = !self.settings.stops_after;
                self.plan();
                self.say(if self.settings.stops_after {
                    "Stops after this song"
                } else {
                    "Goes on after this song"
                });
            }
            Act::First => self.go_to(self.list.entries().first().map(|entry| entry.id)),
            Act::Songs(count) => {
                let current = self.list.current();
                let row = current.unwrap_or(0).saturating_add_signed(count as isize);
                let row = row.min(self.list.entries().len().saturating_sub(1));
                let entry = self.list.entries().get(row);
                self.go_to(entry.filter(|_| current != Some(row)).map(|entry| entry.id));
            }
            Act::Skip(seconds) => self.seek(self.status.seconds + f64::from(seconds)),
            Act::Menu(_) | Act::Back => {}
            Act::Louder(step) => {
                self.settings.volume = (self.settings.volume + step).clamp(0, 100);
                self.set_volume();
                self.say(format!("Volume: {}%", self.settings.volume));
            }
            Act::Scroll(rows) => self.scroll_to(self.first_row as i64 + i64::from(rows)),
            Act::Shuffle => {
                self.settings.shuffles = !self.settings.shuffles;
                for list in [&mut self.list, &mut self.similar.other] {
                    list.shuffle(list.playing().map(|entry| entry.id));
                }
                self.plan();
            }
            Act::Repeat => {
                self.settings.repeats = !self.settings.repeats;
                self.plan();
            }
            Act::GoOn => {
                self.settings.goes_on = !self.settings.goes_on;
                self.say(if self.settings.goes_on {
                    "Goes on with similar songs after the playlist"
                } else {
                    "Stops after the playlist"
                });
            }
            Act::Mix(which) => self.mix(which, cx),
            Act::OtherList => self.change_list(),
            Act::Like => self.change_like(cx),
            Act::LikeSong(id, liked) => self.like_song(&id, liked, cx),
            Act::LikeSelected(liked) => self.like_selected(liked, cx),
            Act::Find(page) => self.find(page, cx),
            Act::Preferences => self.show_panel(cx),
            Act::Show(Pane::Milkdrop) if act.is_on(&self.settings) == Some(false) => {
                self.settings.show_milkdrop();
            }
            Act::Show(Pane::Milkdrop) | Act::CloseMilkdrop => {
                self.settings.has_milkdrop = false;
                // A window that is still opening closes then.
                self.settings.is_out = false;
                self.close_visual(cx);
            }
            Act::Video if self.settings.shows_video => self.settings.shows_video = false,
            Act::Video => {
                if !self.settings.is_out {
                    self.settings.show_milkdrop();
                }
                self.settings.shows_video = true;
                if let Some(film) = &self.film {
                    film.update(cx, |film, _| film.ask());
                }
                if self.status.state == State::Stopped {
                    self.say("Play a song to see its video");
                } else {
                    self.say_for_long(LOOKING);
                }
            }
            Act::OwnWindow if self.settings.is_out => {
                self.settings.show_milkdrop();
                self.close_visual(cx);
            }
            Act::OwnWindow => self.show_visual(false, window, cx),
            Act::FillScreen if self.settings.is_out => {
                if let Some(visual) = self.visual {
                    // One that is gone cannot fill anything.
                    let _gone = visual.update(cx, |visual, window, _| {
                        window.activate_window();
                        visual.fill_screen(window);
                    });
                }
            }
            Act::FillScreen => self.show_visual(true, window, cx),
            Act::Step(step) => self.step(step, cx),
            Act::HidePreset => {
                if let Some(film) = &self.film {
                    film.update(cx, |film, _| film.hide(&mut self.settings));
                }
            }
            Act::About => cx.open_url(HOME),
            Act::MoreSkins => cx.open_url(SKINS),
            Act::Information(which) => {
                if let Some(song) = self.meant(which) {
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
            Act::GetSkin(original) => self.get_skin(original, cx),
            Act::Minimize => window.minimize_window(),
            Act::Quit => {
                self.save();
                cx.quit();
            }
            Act::Large | Act::Size(_) | Act::Grow(_) => {
                before = 0;
                self.resize(&act, seen);
            }
            act => self.change(act, window),
        }
        if self.settings.size() < before {
            self.say_size(before);
        }
        if !is_shown(self.active, &self.settings) {
            self.active = Pane::Main;
        }
        self.ask_deck();
        self.forget_film();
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
            Act::Shade(pane) => {
                if let Some(shade) = settings.shades.get_mut(pane as usize) {
                    flip(shade);
                }
            }
            Act::ShowPresets => settings.hidden_presets.clear(),
            Act::Stay(stay) => settings.stay = stay,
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
                if let Some(song) = self.now().map(|song| song.id.clone()) {
                    let settings = &mut self.settings;
                    settings.songs_presets.remove(&song);
                    if act == Act::KeepForSong {
                        settings.songs_presets.insert(song, settings.sliders);
                        settings.is_automatic = true;
                        self.has_own_sliders = self.status.state != State::Stopped;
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
            Act::KeepAbove => desktop::keep_above(settings, window),
            Act::SelectAll => self.list.select(|_| true),
            Act::SelectNone => self.list.select(|_| false),
            Act::SelectOthers => self.list.select(|entry| !entry.is_selected),
            act => self.edit(&act),
        }
        self.set_equalizer();
        self.scroll_to(self.first_row as i64);
    }

    /// Finds out how large the player can be.
    fn learn_screen(&mut self, window: &Window, cx: &App) {
        let screen = screen_of(window, cx).map(|screen| screen.size);
        self.settings.use_screen(screen);
    }

    /// Someone uses the player, so it can have all the place of its screen.
    fn settle(&mut self, window: &mut Window, cx: &App) {
        self.settings.clicked = None;
        self.learn_screen(window, cx);
        self.fit(window);
    }

    /// Someone comes back to the player, which can be on another screen now, or does something with
    /// it. The size changes when they are done, so that nothing moves away from the pointer.
    fn wake(&mut self, window: &Window, cx: &Context<Self>) {
        self.wakes = cx.spawn_in(window, async move |this, cx| {
            loop {
                cx.background_executor().timer(PAUSE).await;
                let is_done = this.update_in(cx, |this, window, cx| {
                    let is_done = !this.is_dragged
                        && this.held.is_none()
                        && this.menu.is_none()
                        && this.open.is_none();
                    if is_done {
                        this.settle(window, cx);
                        cx.notify();
                    }
                    is_done
                })?;
                if is_done {
                    return Ok(());
                }
            }
        });
    }

    /// Moves the player back when it got larger than the place below it. Not while someone pulls its
    /// corner: that would go away from the pointer, and pull itself.
    fn stay_on_screen(&mut self) {
        let is_pulled = |held: &Held| held.what.1 == Control::Resize;
        if self.has_grown && !self.held.as_ref().is_some_and(is_pulled) {
            self.has_grown = false;
            desktop::stay_on_screen();
        }
    }

    /// Makes the player smaller when it is too large for its screen. It gets larger again when
    /// someone uses it. At once, it could reach the screen from before, and go back and forth.
    fn notice_screen(&mut self, window: &Window, cx: &Context<Self>) {
        self.move_ends = cx.spawn_in(window, async move |this, cx| {
            // Wayland tells which screen it is before it tells the scale of that one.
            cx.background_executor().timer(MOVE).await;
            this.update_in(cx, |this, window, cx| {
                let screen = screen_of(window, cx).map(|screen| screen.size);
                let now = this.size;
                let place = screen.map_or(now, |screen| screen.min(&now));
                if place != now {
                    this.settings.use_screen(screen);
                    this.settings.place = Some(place);
                    this.fit(window);
                    cx.notify();
                }
            })
        });
    }

    /// Changes the size of all windows, from the one that someone saw. They stay on the screen.
    fn resize(&mut self, act: &Act, seen: u16) {
        let settings = &mut self.settings;
        let now = seen.min(settings.size());
        let wanted = match act {
            Act::Size(size) => *size,
            Act::Grow(true) => {
                let next = next_size(now, true);
                if settings.has_place_for(next) {
                    next
                } else {
                    // The chosen one can be larger still, and comes when there is place for it.
                    next.max(settings.size.unwrap_or(USUAL))
                }
            }
            // Nobody sees it when the smallest one is not the chosen one.
            Act::Grow(false) if settings.size() == ORIGINAL => return self.say_size(0),
            Act::Grow(false) => next_size(now, false),
            _ if now > ORIGINAL => ORIGINAL,
            _ => settings.larger,
        };
        settings.set_size(wanted);
        self.say_size(wanted);
    }

    /// Says how large the player is, and why when it should be larger.
    fn say_size(&mut self, wanted: u16) {
        let size = self.settings.size();
        self.say(if size < wanted {
            format!("Size: {size}%, the largest for this screen")
        } else {
            format!("Size: {size}%")
        });
    }

    /// Makes place for another playlist.
    fn clear(&mut self) {
        self.list.remove(|_| true);
        self.forget_mix();
    }

    /// Without songs, nothing is left of a mix, and those that come now are a playlist.
    fn forget_mix(&mut self) {
        self.settings.is_mix &= !self.list.is_empty();
    }

    /// Changes which songs are in the list, or their order.
    fn edit(&mut self, act: &Act) {
        match act {
            Act::Clear => self.clear(),
            Act::RemoveSelected => self.list.remove(|entry| entry.is_selected),
            Act::Crop => self.list.remove(|entry| !entry.is_selected),
            Act::RemoveRepeated => self.list.remove_repeated(),
            Act::RemoveFailed => self.list.remove(|entry| entry.has_failed),
            Act::Sort(order) => self.list.sort(*order),
            Act::PlayNext => self.list.move_next(),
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
        self.wanted = None;
        match path
            .as_deref()
            .map_or_else(|| Ok(Skin::usual()), Skin::load)
        {
            Ok(skin) => {
                let name = path.as_deref().map_or("YTMusicFS".into(), skin_name);
                self.say(format!("Skin: {name}"));
                self.skin = skin;
                self.look_for_skins();
                // Others cannot be written into the settings.
                self.settings.skin = path.filter(|path| path.to_str().is_some());
            }
            Err(error) => self.say(error),
        }
    }

    /// Downloads a skin, and wears it if nobody chose another one meanwhile.
    fn get_skin(&mut self, original: &'static Original, cx: &mut Context<Self>) {
        let name = original.name;
        let file = original.file(self.services.places.new_skins());
        if file.exists() {
            // It arrived after the menu was opened.
            self.wear(Some(file));
            return;
        }
        self.say(format!("Downloading {name}…"));
        self.wanted = Some(original);
        if self.coming.contains(&original) {
            return;
        }
        self.coming.push(original);
        let arguments = [
            "skin".into(),
            original.id.into(),
            original.checksum.into(),
            file.clone().into(),
        ];
        let backend = self.services.backend.clone();
        let done = cx.background_spawn(async move { backend.run(&arguments, &drop) });
        cx.spawn(async move |this, cx| {
            let done = done.await;
            this.update(cx, |this, cx| {
                this.coming.retain(|other| *other != original);
                if this.wanted != Some(original) {
                    return;
                }
                this.wanted = None;
                match done {
                    // Another player can have been faster.
                    Err(error) if !file.exists() => this.say(error),
                    _ => this.wear(Some(file)),
                }
                cx.notify();
            })
        })
        .detach();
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
                        self.clear();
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
        let copy = copy.map(|(folder, name)| folder.join(name));
        let result = Skin::load(path).and_then(|_| match copy {
            Some(copy) if path.is_file() && copy != path => copy_whole(path, &copy)
                .map(|()| copy)
                .map_err(|error| format!("Cannot keep this skin: {error}")),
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
            this.update(cx, |this, cx| {
                for path in this.chosen(answer).into_iter().flatten() {
                    this.open_path(&path, cx);
                }
            })
        })
        .detach();
    }

    /// What the user chose in a dialog of the desktop. There may be no dialogs at all.
    fn chosen<T, E>(&mut self, answer: Result<anyhow::Result<Option<T>>, E>) -> Option<T> {
        match answer.ok()? {
            Ok(chosen) => chosen,
            Err(error) => {
                self.say(format!("Cannot ask for a file: {error}"));
                None
            }
        }
    }

    fn save_list(&mut self, window: &Window, cx: &mut Context<Self>) {
        let home = std::env::home_dir().unwrap_or_default();
        let answer = cx.prompt_for_new_path(&home, Some("playlist.m3u8"));
        cx.spawn_in(window, async move |this, cx| {
            let answer = answer.await;
            this.update(cx, |this, _| {
                let Some(path) = this.chosen(answer) else {
                    return;
                };
                match std::fs::write(path, this.list.to_m3u()) {
                    Ok(()) => this.say("The playlist is saved"),
                    Err(error) => this.say(format!("Cannot save the playlist: {error}")),
                }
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
                finder.turn_to(page, window, cx);
                window.activate_window();
            });
            shown.is_ok()
        });
        if is_open || std::mem::replace(&mut self.finder.is_opening, true) {
            return;
        }
        let (music, player) = (self.services.music.clone(), cx.entity());
        cx.spawn(async move |this, cx| {
            let finder = cx.update(|cx| open_finder(page, music, &player, cx));
            let finder = finder.await;
            this.update(cx, |this, _| {
                this.finder.is_opening = false;
                this.finder.window = this.opened(finder);
            })
        })
        .detach();
    }

    /// Opens the settings.
    pub fn show_panel(&mut self, cx: &mut Context<Self>) {
        let is_open = self.panel.window.is_some_and(|panel| {
            let shown = panel.update(cx, |_, window, _| window.activate_window());
            shown.is_ok()
        });
        if is_open || std::mem::replace(&mut self.panel.is_opening, true) {
            return;
        }
        let (services, player) = (self.services.clone(), cx.entity());
        cx.spawn(async move |this, cx| {
            let (backend, music) = (services.backend, services.music);
            let panel = cx.update(|cx| crate::window::open_panel(backend, music, player, cx));
            let panel = panel.await;
            this.update(cx, |this, _| {
                this.panel.is_opening = false;
                this.panel.window = this.opened(panel);
            })
        })
        .detach();
    }

    /// MilkDrop, which starts when someone wants to see it.
    fn film(&mut self, cx: &mut Context<Self>) -> Entity<Film> {
        if let Some(film) = &self.film {
            return film.clone();
        }
        let Services {
            artist,
            music,
            deck,
            ..
        } = self.services.clone();
        let film = cx.new(|cx| Film::new(artist, music, deck, cx));
        cx.observe(&film, |this, _, cx| {
            if is_shown(Pane::Milkdrop, &this.settings) {
                cx.notify();
            }
        })
        .detach();
        self.film = Some(film.clone());
        film
    }

    /// Ends MilkDrop when nobody sees it anymore.
    fn forget_film(&mut self) {
        if !self.settings.is_out && !is_shown(Pane::Milkdrop, &self.settings) {
            self.film = None;
            self.settings.shows_video = false;
        }
    }

    /// Whether a video is there now, and not MilkDrop.
    fn is_video(&self, cx: &App) -> bool {
        self.film
            .as_ref()
            .is_some_and(|film| film.read(cx).is_video())
    }

    /// Lets the videos come that someone wants to see.
    fn watch(&mut self, cx: &mut Context<Self>) {
        self.look_for_videos(cx);
        let is_stopped = self.status.state == State::Stopped;
        let film = self.film.as_ref();
        let is_looking = film.is_none_or(|film| film.read(cx).is_looking());
        if !is_looking || !self.settings.shows_video || is_stopped {
            // Nobody waits for it anymore.
            self.message.take_if(|message| message.words == LOOKING);
        }
    }

    /// Looks for the videos of this song and the next one.
    fn look_for_videos(&mut self, cx: &mut Context<Self>) {
        let Some(film) = &self.film else {
            // Nobody wants them anymore.
            self.searches.retain(|search| !search.is_over());
            return;
        };
        let next = self.next.and_then(|(_, id)| self.list.find(id));
        // The one that plays does not have to be in the playlist anymore.
        let songs = self.now().into_iter().chain(next.map(|entry| &entry.song));
        let songs = songs.filter(|_| self.settings.shows_video);
        let songs: Vec<_> = songs.map(|song| song.id.clone()).collect();
        let turn = self.status.turn;
        // Another message is more important, such as why a song was left out.
        let message = self.message.as_ref();
        let can_say = message.is_none_or(|message| message.words == LOOKING);
        let searches = &mut self.searches;
        let reason = film.update(cx, |film, _| {
            film.watch(turn, &songs, searches);
            if can_say { film.reason() } else { None }
        });
        if let Some(reason) = reason {
            self.say(reason);
        }
    }

    fn step(&self, step: Step, cx: &mut App) {
        if let Some(film) = &self.film {
            film.update(cx, |film, _| film.step = Some(step));
        }
    }

    /// Moves MilkDrop from the player to a window. When that is only there to fill the screen, the
    /// player shows it again after that.
    fn show_visual(&mut self, is_for_whole: bool, window: &Window, cx: &mut Context<Self>) {
        let main = WindowHandle::<Self>::new(window.window_handle().window_id());
        self.openings += 1;
        let number = self.openings;
        self.settings.is_out = true;
        self.settings.has_milkdrop &= is_for_whole;
        let (film, player) = (self.film(cx), cx.entity());
        cx.spawn(async move |_, cx| {
            let visual =
                cx.update(|cx| crate::window::open_visual(player, main, film, is_for_whole, cx));
            let visual = visual.await;
            main.update(cx, |this, window, cx| {
                this.visual_opened(number, visual, window, cx);
            })
        })
        .detach();
    }

    /// Waits until the window with MilkDrop is gone. Without a window, the player shows it.
    fn visual_opened(
        &mut self,
        number: u32,
        visual: anyhow::Result<WindowHandle<Visual>>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let visual = self.opened(visual);
        if !self.settings.is_out || number != self.openings {
            // Someone closed MilkDrop before the window was there, and can have opened it again.
            close(visual, cx);
            return;
        }
        self.visual = visual;
        let visual = self.visual.and_then(|visual| visual.entity(cx).ok());
        let Some(visual) = visual else {
            self.settings.has_milkdrop = true;
            return self.take_back(window, cx);
        };
        cx.observe_release_in(&visual, window, |this, _, window, cx| {
            this.take_back(window, cx);
        })
        .detach();
    }

    fn close_visual(&mut self, cx: &mut Context<Self>) {
        close(self.visual.take(), cx);
    }

    /// The window with MilkDrop is gone, and the player can show it again.
    fn take_back(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.visual = None;
        self.settings.is_out = false;
        if self.settings.has_milkdrop {
            self.settings.show_milkdrop();
            // Its keys go on there.
            self.active = Pane::Milkdrop;
        }
        self.forget_film();
        self.fit(window);
        cx.notify();
    }

    /// What the menus depend on.
    fn known(&self, cx: &App) -> Known<'_> {
        Known {
            settings: &self.settings,
            skins: &self.skins,
            folder: self.services.places.new_skins(),
            song: self.now().map(|song| song.id.as_str()),
            is_whole: self.visual.is_some_and(|visual| {
                // It can be closed already.
                visual.read(cx).is_ok_and(|visual| visual.is_whole)
            }),
            is_liked: self.now().is_some_and(|song| self.is_liked(&song.id)),
            selected: self.list.selected().count(),
            is_selected_liked: self
                .list
                .selected()
                .next()
                .is_some_and(|entry| self.is_liked(&entry.song.id)),
            other: self.other_name(),
            preset: self.film.as_ref().map_or("", |film| film.read(cx).preset),
            parent: None,
        }
    }

    /// What a menu has when another one leads there, for the menu bar of a Mac.
    #[must_use]
    pub fn menu_items(&self, menu: Menu, cx: &App) -> Vec<menu::Item> {
        let known = Known {
            parent: Some(Menu::Main),
            ..self.known(cx)
        };
        let mut items = menu::items(menu, &known);
        // The way back.
        items.remove(0);
        items
    }

    /// What can be chosen in the settings.
    #[must_use]
    pub fn cards(&self, cx: &App) -> Vec<menu::Card> {
        menu::cards(&self.known(cx))
    }

    pub fn look_for_skins(&mut self) {
        self.skins = self.services.places.find();
    }

    /// Does something for another window or the menu bar.
    pub fn ask(player: &Entity<Self>, act: Act, cx: &mut App) {
        let (player, main) = (player.clone(), player.read(cx).main);
        // One of these windows can be what calls this.
        cx.defer(move |cx| {
            // The player can be closed already.
            let _gone = main.update(cx, |_, window, cx| {
                player.update(cx, |player, cx| player.perform(act, window, cx));
            });
        });
    }

    /// Opens a menu below this place.
    fn show_menu(
        &mut self,
        menu: Menu,
        place: Bounds<Pixels>,
        window: &Window,
        cx: &mut Context<Self>,
    ) {
        self.open_menu(menu, Vec::new(), place, window, cx);
    }

    /// Opens a menu. The others led here.
    fn open_menu(
        &mut self,
        menu: Menu,
        trail: Vec<Menu>,
        place: Bounds<Pixels>,
        window: &Window,
        cx: &mut Context<Self>,
    ) {
        self.close_menu(cx);
        if menu == Menu::Skins {
            self.look_for_skins();
        }
        // It has the sizes for this screen. The player itself waits until someone chooses one.
        let mut settings = self.settings.clone();
        settings.clicked = None;
        settings.use_screen(screen_of(window, cx).map(|screen| screen.size));
        let known = Known {
            parent: trail.last().copied(),
            settings: &settings,
            ..self.known(cx)
        };
        let menu = menu::Open {
            kind: menu,
            items: menu::items(menu, &known),
            trail,
            place,
            row: None,
            window: None,
            pointer: None,
            is_pointing: false,
        };
        let opening = menu.show(&cx.weak_entity(), window, cx);
        self.menu = Some(menu);
        self.menus += 1;
        let number = self.menus;
        cx.spawn(async move |this, cx| {
            let window = opening.await;
            this.update(cx, |this, cx| this.menu_opened(number, window, cx))
        })
        .detach();
        cx.notify();
    }

    /// The desktop has opened the window of a menu, or not.
    fn menu_opened(
        &mut self,
        number: u64,
        window: anyhow::Result<WindowHandle<menu::View>>,
        cx: &mut Context<Self>,
    ) {
        let Some(window) = self.opened(window) else {
            self.menu = None;
            return;
        };
        match &mut self.menu {
            Some(menu) if self.menus == number => menu.window = Some(window),
            // The user was faster than the desktop.
            _ => menu::close(window, cx),
        }
    }

    /// Takes care of a new window, or says why it did not open.
    fn opened<T>(&mut self, window: anyhow::Result<T>) -> Option<T> {
        desktop::follow();
        window
            .map_err(|error| self.say(format!("Cannot open the window: {error}")))
            .ok()
    }

    /// The menu closes when the user goes to another program. On a Mac, a click gives the
    /// keyboard to the menu for a moment, which can be known only after the player lost it.
    fn leave(player: AnyWindowHandle, cx: &mut Context<Self>) {
        cx.spawn(async move |this, cx| {
            this.update(cx, |this, cx| {
                let menu = this.menu.as_ref().and_then(|menu| menu.window);
                let windows = [Some(player), menu.map(Into::into)];
                let is_here = windows.into_iter().flatten().any(|window| {
                    let is_active = window.update(cx, |_, window, _| window.is_window_active());
                    is_active.unwrap_or_default()
                });
                if !is_here {
                    this.close_menu(cx);
                }
            })
        })
        .detach();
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
        if let Some(words) = self.held.as_ref().and_then(|held| held.words()) {
            return words;
        }
        if let Some(message) = &self.message {
            return message.words.clone();
        }
        let Some(song) = self.now() else {
            return if self.list.is_empty() {
                "YTMusicFS: press L to find music".into()
            } else {
                format!("YTMusicFS {}", env!("CARGO_PKG_VERSION"))
            };
        };
        let row = self.list.current().map(|row| format!("{}. ", row + 1));
        let time = song.seconds;
        let time = time.map(|seconds| format!(" ({})", draw::clock(seconds)));
        let is_loading = self.status.waits && self.status.seconds == 0.;
        let state = if is_loading { "[Loading] " } else { "" };
        format!(
            "{state}{}{}{}",
            row.unwrap_or_default(),
            song.name(),
            time.unwrap_or_default()
        )
    }
}

fn close(visual: Option<WindowHandle<Visual>>, cx: &mut App) {
    if let Some(visual) = visual {
        // Nothing is left to do when it is already gone.
        let _gone = visual.update(cx, |_, window, _| window.remove_window());
    }
}

/// The seconds of a time like `90`, `1:30` or `1:02:03`.
fn seconds(words: &str) -> Option<f64> {
    let mut seconds = 0_u32;
    for (place, part) in words.trim().split(':').enumerate() {
        let part: u32 = part.trim().parse().ok()?;
        if place > 0 && part > 59 || place > 2 {
            return None;
        }
        seconds = seconds.checked_mul(60)?.checked_add(part)?;
    }
    Some(seconds.into())
}

/// "1 song" or "2 songs".
#[must_use]
pub fn count(count: usize, name: &str) -> String {
    format!("{count} {name}{}", if count == 1 { "" } else { "s" })
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests;
