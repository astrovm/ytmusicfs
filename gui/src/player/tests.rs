//! Uses the player like a person, with a fake command and without sound.

use super::controls::{Control, Drawer, Slider, controls};
use super::list::Order;
use super::settings::{BarStyle, WaveStyle};
use super::view::{act, act_in, hsla, key_name, play_with, step_with};
use super::*;
use crate::backend::tests::Fake;
use crate::skin::canvas::tests::{RED, encoded};
use crate::skin::canvas::{Canvas, Rect};
use crate::skin::{ORIGINALS, Skin};
use crate::sound::deck::tests::{Shelf, hear, listen, song, take_at};
use crate::visual::show::tests::Easel;
use fake_youtube::eventually;
use futures::FutureExt as _;
use gpui::{
    AccessibleAction, AnyWindowHandle, DisplayId, Entity, ExternalPaths, FileDropEvent,
    KeyDownEvent, KeyUpEvent, Keystroke, Modifiers, MouseButton, MouseDownEvent, MouseExitEvent,
    Point, ScrollDelta, ScrollEvent, TestAppContext, VisualContext as _, VisualTestContext, point,
    px, size,
};
use serde_json::{Value, json};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;

mod milkdrop;
mod similar;
mod video;

/// What the player says while nothing plays.
const TITLE: &str = concat!("YTMusicFS ", env!("CARGO_PKG_VERSION"));

/// A player with songs that it can play: `tone` lasts three seconds and `mono` one second. Others
/// do not exist. A test takes the sound from the deck.
pub struct Stage {
    pub fake: Fake,
    pub shelf: Arc<Shelf>,
    pub deck: Arc<Deck>,
    pub easel: Arc<Easel>,
    pub player: Entity<Player>,
    pub cx: &'static mut VisualTestContext,
}

/// Settings of a player in the size of Winamp, with these songs.
pub fn settings(songs: &str) -> Settings {
    Settings {
        size: Some(ORIGINAL),
        songs: tunes(songs),
        // Most tests end with their last song.
        goes_on: false,
        ..Settings::default()
    }
}

/// Songs of three seconds with these IDs.
pub fn tunes(ids: &str) -> Vec<Song> {
    let songs = ids.split_whitespace().map(|id| Song {
        seconds: Some(3),
        ..song(id)
    });
    songs.collect()
}

/// A skin that is red.
fn red() -> Vec<u8> {
    let mut canvas = Canvas::new(275, 116);
    canvas.fill(Rect::new(0, 0, 275, 116), RED);
    encoded(&canvas, image::ImageFormat::Bmp)
}

/// Writes a skin as a folder.
fn write_skin(folder: &Path) {
    std::fs::create_dir_all(folder).unwrap();
    std::fs::write(folder.join("main.bmp"), red()).unwrap();
}

/// Writes a skin as a file.
fn write_skin_file(path: &Path) {
    let mut archive = zip::ZipWriter::new(std::fs::File::create(path).unwrap());
    let options = zip::write::SimpleFileOptions::default();
    archive.start_file("main.bmp", options).unwrap();
    std::io::Write::write_all(&mut archive, &red()).unwrap();
    archive.finish().unwrap();
}

/// Opens the player for another window.
pub fn open_player(fake: &Fake, cx: &TestAppContext) -> Entity<Player> {
    let deck = Deck::new(Arc::new(Shelf::default()));
    let window = open_with(fake, deck, &Arc::new(Easel::default()), cx);
    window
        .update(&mut cx.to_async(), |_, _, cx| cx.entity())
        .unwrap()
}

fn open_with(
    fake: &Fake,
    deck: Arc<Deck>,
    easel: &Arc<Easel>,
    cx: &TestAppContext,
) -> WindowHandle<Player> {
    let services = Services {
        backend: fake.backend(),
        music: Music::new(fake.backend()),
        deck,
        places: Places {
            settings: fake.path("player.json"),
            skins: vec![fake.path("skins"), fake.path("more skins")],
        },
        artist: Arc::clone(easel).start(),
    };
    let window = cx.update(|cx| crate::window::open_player(services, cx));
    cx.run_until_parked();
    window.now_or_never().unwrap().unwrap()
}

impl Stage {
    pub fn new(settings: &Settings, cx: &TestAppContext) -> Self {
        Self::with(Fake::default(), settings, cx)
    }

    fn with(fake: Fake, settings: &Settings, cx: &TestAppContext) -> Self {
        fake.set_player();
        settings.save(&fake.path("player.json")).unwrap();
        let shelf = Arc::new(Shelf::default());
        let deck = Deck::new(Arc::clone(&shelf) as Arc<_>);
        let easel = Arc::new(Easel::default());
        let window = open_with(&fake, Arc::clone(&deck), &easel, cx);
        let player = window.update(&mut cx.to_async(), |_, _, cx| cx.entity());
        let cx = VisualTestContext::from_window(window.into(), cx).into_mut();
        let mut stage = Self {
            fake,
            shelf,
            deck,
            easel,
            player: player.unwrap(),
            cx,
        };
        stage.settle();
        stage
    }

    /// Draws everything. The desktop gives the window the size that it asked for.
    pub fn settle(&mut self) {
        self.cx.run_until_parked();
        let sizes =
            |window: &mut Window, _: &mut gpui::App| (window.bounds().size, window.viewport_size());
        let (wanted, old) = self.cx.update(sizes);
        if wanted != old {
            self.cx.simulate_resize(wanted);
            self.cx.run_until_parked();
        }
    }

    pub fn read<R>(&self, read: impl FnOnce(&Player) -> R) -> R {
        self.player.read_with(self.cx, |player, _| read(player))
    }

    pub fn update<R>(
        &mut self,
        update: impl FnOnce(&mut Player, &mut Window, &mut Context<Player>) -> R,
    ) -> R {
        let player = self.player.clone();
        let result = self
            .cx
            .update(|window, cx| player.update(cx, |player, cx| update(player, window, cx)));
        self.settle();
        result
    }

    pub fn perform(&mut self, act: Act) {
        self.update(|player, window, cx| player.perform(act, window, cx));
    }

    /// Lets the player look at the deck this many times.
    fn tick(&mut self, count: u32) {
        for _ in 0..count {
            self.cx.executor().advance_clock(TICK * LETTER);
            self.settle();
        }
    }

    fn until(&mut self, what: &str, check: impl Fn(&Player) -> bool) {
        eventually(what, || {
            self.tick(1);
            self.read(&check)
        });
    }

    /// Someone listens for this many seconds, and then the player looks at the deck.
    pub fn listen(&mut self, seconds: f64) {
        self.hear(seconds);
        self.tick(1);
    }

    /// Listens without a look of the player at the deck.
    fn hear(&self, seconds: f64) {
        listen(&self.deck, seconds);
        take_at(&self.deck, self.cx.executor().now());
    }

    /// The middle of this pixel of a skin in the real window.
    fn at(&self, pane: Pane, (x, y): (i32, i32)) -> Point<Pixels> {
        self.read(|player| {
            let mut places = controls::places(&player.settings);
            let (_, area) = places.find(|place| place.0 == pane).unwrap();
            let pixel = |place: i32| px((place as f32 + 0.5) * controls::zoom(&player.settings));
            area.origin + point(pixel(x), pixel(y))
        })
    }

    fn place(&self, pane: Pane, control: &Control) -> (i32, i32) {
        self.read(|player| {
            let controls = controls(pane, &player.settings, player.open);
            let found = controls.into_iter().find(|placed| placed.0 == *control);
            let (_, place) = found.unwrap();
            (place.x + place.width / 2, place.y + place.height / 2)
        })
    }

    /// Presses a button of the pointer, with changes to what usually happens.
    fn down(&mut self, pane: Pane, spot: (i32, i32), change: impl FnOnce(&mut MouseDownEvent)) {
        let mut event = MouseDownEvent {
            button: MouseButton::Left,
            position: self.at(pane, spot),
            modifiers: Modifiers::none(),
            click_count: 1,
            first_mouse: false,
        };
        change(&mut event);
        self.cx.simulate_event(event);
        self.settle();
    }

    fn drag(&mut self, pane: Pane, spot: (i32, i32)) {
        let position = self.at(pane, spot);
        self.cx
            .simulate_mouse_move(position, MouseButton::Left, Modifiers::none());
        self.settle();
    }

    fn up(&mut self) {
        let position = Point::default();
        self.cx
            .simulate_mouse_up(position, MouseButton::Left, Modifiers::none());
        self.settle();
    }

    fn click(&mut self, pane: Pane, spot: (i32, i32)) {
        self.down(pane, spot, |_| {});
        self.up();
    }

    fn press(&mut self, pane: Pane, act: Act) {
        self.click(pane, self.place(pane, &Control::Button(act)));
    }

    /// Clicks on an item of the open menu.
    pub fn pick(&mut self, name: &'static str) {
        let menu = self.other();
        let item = menu.debug_bounds(name).unwrap();
        menu.simulate_click(item.center(), Modifiers::none());
        self.settle();
    }

    /// A pixel in a visible row of the playlist.
    fn row(&self, index: usize) -> (i32, i32) {
        self.read(|player| {
            let row = controls::row(&player.settings, index);
            (row.x + 10, row.y + 5)
        })
    }

    pub fn keys(&mut self, keys: &'static str) {
        for key in keys.split(' ') {
            self.cx.simulate_keystrokes(key);
            self.let_go(key);
        }
    }

    /// Presses a key, or says that the keyboard repeats it.
    pub fn hold(&mut self, key: &'static str, is_held: bool) {
        self.cx.simulate_event(KeyDownEvent {
            keystroke: Keystroke::parse(key).unwrap(),
            is_held,
            prefer_character_input: false,
        });
        self.settle();
    }

    pub fn let_go(&mut self, key: &'static str) {
        let keystroke = Keystroke::parse(key).unwrap();
        self.cx.simulate_event(KeyUpEvent { keystroke });
        self.settle();
    }

    /// How often this was asked since the last time.
    pub fn asked(&self, what: &str) -> usize {
        let requests = self.fake.all_requests().into_iter();
        requests.filter(|request| request["do"] == what).count()
    }

    fn wheel(&mut self, pane: Pane, spot: (i32, i32), up: f32) {
        let event = ScrollEvent {
            position: self.at(pane, spot),
            // As many lines as GPUI makes of one step of a wheel.
            delta: ScrollDelta::Lines(point(0., up * 3.)),
            ..ScrollEvent::default()
        };
        self.cx.simulate_event(event);
        self.settle();
    }

    pub fn words(&self) -> String {
        self.read(Player::words)
    }

    /// The titles in the playlist: `>` is the current one, `*` is selected and `!` has failed.
    pub fn list(&self) -> String {
        self.read(|player| {
            let current = player.list.current();
            let entries = player.list.entries().iter().enumerate();
            let titles = entries.map(|(row, entry)| {
                let mark = |is_on, mark| if is_on { mark } else { "" };
                format!(
                    "{}{}{}{}",
                    mark(current == Some(row), ">"),
                    entry.song.title,
                    mark(entry.is_selected, "*"),
                    mark(entry.has_failed, "!"),
                )
            });
            titles.collect::<Vec<_>>().join(" ")
        })
    }

    pub fn music(&self) -> Music {
        self.read(|player| player.services.music.clone())
    }

    /// Someone chooses another browser each time that this is called, and the command starts again.
    pub fn browser_change(&self) -> impl Fn() + use<> {
        let (music, chosen) = (self.music(), self.fake.path("browser"));
        move || {
            std::fs::write(&chosen, format!("other{}", music.account())).unwrap();
            music.restart();
        }
    }

    /// As if nothing was on the screen yet.
    pub fn forget_pictures(&mut self) {
        self.player
            .update(self.cx, |player, _| player.shown = Default::default());
    }

    /// Makes the player draw its windows again.
    pub fn draw(&mut self) {
        self.update(|_, _, cx| cx.notify());
    }

    pub fn state(&self) -> State {
        self.deck.status().state
    }

    pub fn seconds(&self) -> f64 {
        self.deck.status().seconds
    }

    /// The other windows that are open now.
    pub fn others(&self) -> Vec<AnyWindowHandle> {
        let own = self.cx.window_handle();
        let windows = self.cx.windows().into_iter();
        windows.filter(|window| *window != own).collect()
    }

    /// The only other window.
    pub fn other(&self) -> &'static mut VisualTestContext {
        let others = self.others();
        assert_eq!(others.len(), 1);
        VisualTestContext::from_window(others[0], self.cx).into_mut()
    }

    fn saved(&self) -> Settings {
        Settings::load(&self.fake.path("player.json"))
    }
}

/// Where a file can never be written.
fn impossible(stage: &Stage) -> PathBuf {
    stage.fake.path("song").join("below a file")
}

#[gpui::test]
fn the_player_comes_back_as_it_was(cx: &TestAppContext) {
    let fake = Fake::default();
    write_skin(&fake.path("skins/Red"));
    let before = Settings {
        current: Some(9),
        skin: Some(fake.path("skins/Red")),
        ..settings("a b c d e f g h i j k l")
    };
    let mut stage = Stage::with(fake, &before, cx);
    assert_eq!(stage.list(), "a b c d e f g h i >j k l");
    assert_eq!(stage.words(), "10. j (0:03)");
    // Eight rows fit, and the current one is the last of them.
    assert_eq!(stage.read(|player| player.first_row), 2);
    assert!(!stage.read(|player| Arc::ptr_eq(&player.skin, &Skin::usual())));
    assert!(stage.read(Player::is_ready));
    let bounds = stage.cx.update(|window, _| window.bounds());
    assert_eq!(bounds.size, size(px(275.), px(116. + 116. + 174.)));
    assert_eq!(stage.state(), State::Stopped);
    // There is nothing new to save, also not while a click holds the size.
    std::fs::remove_file(stage.fake.path("player.json")).unwrap();
    stage.tick(30);
    assert!(!stage.fake.path("player.json").exists());
    stage.update(|player, _, _| {
        player.settings.hold();
        (player.settings.most, player.settings.place) = (Some(400), Some(Size::default()));
        player.save();
    });
    assert!(!stage.fake.path("player.json").exists());
}

#[gpui::test]
fn the_current_song_is_visible_after_the_title_was_opened(cx: &TestAppContext) {
    let before = Settings {
        current: Some(9),
        shades: [false, false, true],
        ..settings("a b c d e f g h i j k l m n o p q r s t")
    };
    let mut stage = Stage::new(&before, cx);
    stage.press(Pane::List, Act::Shade(Pane::List));
    assert_eq!(stage.read(|player| player.first_row), 9);
}

#[gpui::test]
fn a_skin_that_is_gone_is_replaced(cx: &TestAppContext) {
    let before = Settings {
        skin: Some("/missing.wsz".into()),
        current: Some(5),
        ..settings("a b")
    };
    let stage = Stage::new(&before, cx);
    assert!(stage.read(|player| Arc::ptr_eq(&player.skin, &Skin::usual())));
    assert_eq!(stage.list(), "a b");
}

#[gpui::test]
fn the_title_says_what_happens(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    assert_eq!(stage.words(), "YTMusicFS: press L to find music");
    stage.update(|player, _, cx| player.add(vec![song("tone")], false, cx));
    assert_eq!(stage.words(), TITLE);
    stage.shelf.is_slow.store(true, Ordering::Relaxed);
    stage.press(Pane::Main, Act::Play);
    assert_eq!(stage.words(), "[Loading] 1. tone");
    stage.shelf.is_slow.store(false, Ordering::Relaxed);
    stage.listen(0.5);
    assert_eq!(stage.words(), "1. tone");

    // A message goes away after some time, and a long title moves.
    stage.press(Pane::Main, Act::Stop);
    stage.update(|player, _, _| {
        player.ticks = 0;
        player.say("Hello");
    });
    assert_eq!(stage.read(|player| player.letter), 0);
    stage.tick(18);
    assert_eq!(
        (stage.words(), stage.read(|p| p.letter)),
        ("Hello".into(), 18)
    );
    stage.tick(1);
    assert_eq!(stage.words(), "1. tone");
}

#[gpui::test]
fn a_message_stays_for_its_whole_time(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.update(|player, _, _| {
        player.ticks = 0;
        player.say("Hello");
        player.ticks = MESSAGE;
    });
    stage.tick(1);
    assert_eq!(stage.words(), "Hello");
    stage.tick(1);
    assert_ne!(stage.words(), "Hello");
}

#[gpui::test]
fn a_song_without_a_length_has_none(cx: &TestAppContext) {
    let mut before = settings("tone");
    before.songs[0].seconds = Some(0);
    let mut stage = Stage::new(&before, cx);
    stage.press(Pane::Main, Act::Play);
    assert!(stage.read(|player| player.list.playing().is_some()));
    assert_eq!(stage.read(Player::length), None);
}

#[gpui::test]
fn a_moving_player_looks_more_often(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let wait = |stage: &mut Stage| stage.update(|player, _, cx| player.tick(cx));
    assert_eq!(wait(&mut stage), TICK * LETTER);
    stage.press(Pane::Main, Act::Play);
    stage.update(|player, _, _| (player.ticks, player.letter) = (0, 0));
    for letter in [0, 0, 0, 0, 0, 0, 1] {
        assert_eq!(wait(&mut stage), TICK);
        assert_eq!(stage.read(|player| player.letter), letter);
    }
}

#[gpui::test]
fn the_buttons_play_and_stop(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.press(Pane::Main, Act::Play);
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Playing, ">tone mono".into())
    );
    stage.listen(1.);
    assert!((stage.seconds() - 1.).abs() < 0.02);
    stage.press(Pane::Main, Act::Pause);
    assert_eq!(stage.state(), State::Paused);
    stage.press(Pane::Main, Act::Pause);
    assert_eq!(stage.state(), State::Playing);
    stage.press(Pane::Main, Act::Pause);
    stage.press(Pane::Main, Act::Play);
    assert_eq!(stage.state(), State::Playing);
    // It went on instead of playing from the start.
    assert!(stage.seconds() > 0.9);
    stage.press(Pane::Main, Act::Play);
    assert!(stage.seconds() < 0.1);
    stage.press(Pane::List, Act::Next);
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Playing, "tone >mono".into())
    );
    stage.press(Pane::List, Act::Previous);
    assert_eq!(stage.list(), ">tone mono");
    stage.press(Pane::List, Act::Stop);
    assert_eq!(stage.state(), State::Stopped);
    // Without music, a song is only chosen.
    stage.press(Pane::Main, Act::Next);
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Stopped, "tone >mono".into())
    );
    stage.press(Pane::Main, Act::Next);
    assert_eq!(stage.list(), "tone >mono");
    stage.press(Pane::Main, Act::Repeat);
    stage.press(Pane::Main, Act::Next);
    assert_eq!(stage.list(), ">tone mono");
}

#[gpui::test]
fn songs_follow_each_other_without_a_gap(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono tone"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.listen(3.5);
    assert_eq!(stage.list(), "tone >mono tone");
    stage.listen(1.);
    assert_eq!(stage.list(), "tone mono >tone");
    stage.listen(4.);
    assert_eq!(stage.state(), State::Stopped);
    assert_eq!(stage.list(), "tone mono >tone");
    // The last song is over. Play starts it again, and the first one follows.
    stage.press(Pane::Main, Act::Repeat);
    stage.press(Pane::Main, Act::Play);
    stage.listen(3.5);
    assert_eq!(stage.list(), ">tone mono tone");
}

#[gpui::test]
fn the_music_can_stop_after_this_song(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono tone"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.keys("ctrl-shift-v");
    assert_eq!(stage.words(), "Stops after this song");
    stage.listen(3.5);
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Stopped, ">tone mono tone".into())
    );
    // That was for one song only.
    stage.press(Pane::Main, Act::Play);
    stage.listen(3.5);
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Playing, "tone >mono tone".into())
    );
    // It can be taken back, and a stop does that too.
    stage.keys("ctrl-shift-v ctrl-shift-v");
    assert_eq!(stage.words(), "Goes on after this song");
    stage.listen(1.);
    assert_eq!(stage.list(), "tone mono >tone");
    for stop in [Act::Stop, Act::FadeOut] {
        stage.perform(Act::StopAfter);
        assert!(stage.read(|player| player.settings.stops_after));
        stage.perform(stop);
        assert!(!stage.read(|player| player.settings.stops_after));
    }
}

#[gpui::test]
fn the_music_stops_after_a_song_that_does_not_play(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a tone"), cx);
    stage.perform(Act::StopAfter);
    stage.press(Pane::Main, Act::Play);
    stage.until("a failure", |player| player.failures == 1);
    stage.tick(3);
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Stopped, ">a! tone".into())
    );
}

#[gpui::test]
fn the_music_can_stop_slowly(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.listen(0.5);
    stage.keys("shift-v");
    stage.listen(1.);
    assert_eq!(stage.state(), State::Playing);
    stage.listen(1.2);
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Stopped, ">tone mono".into())
    );
}

#[gpui::test]
fn ten_songs_are_one_step(cx: &TestAppContext) {
    let songs = ["tone"; 25].join(" ");
    let mut stage = Stage::new(&settings(&songs), cx);
    let current = |stage: &Stage| stage.read(|player| player.list.current());
    // Without music, a song is only chosen.
    stage.keys("3");
    assert_eq!((stage.state(), current(&stage)), (State::Stopped, Some(10)));
    stage.press(Pane::Main, Act::Play);
    stage.keys("3");
    assert_eq!(current(&stage), Some(20));
    stage.keys("3");
    assert_eq!((stage.state(), current(&stage)), (State::Playing, Some(24)));
    // At the end, the song goes on.
    stage.listen(1.);
    stage.keys("3");
    assert!(stage.seconds() > 0.9);
    stage.keys("1");
    assert_eq!(current(&stage), Some(14));
    stage.keys("1 1");
    assert_eq!(current(&stage), Some(0));
    stage.perform(Act::Songs(5));
    stage.listen(1.);
    stage.keys("ctrl-z");
    assert_eq!(current(&stage), Some(0));
    assert!(stage.seconds() < 0.1);
    // Without a current song, it counts from the first one.
    stage.update(|player, _, _| player.list.set_current(None));
    stage.keys("1");
    assert_eq!(current(&stage), Some(0));
    stage.perform(Act::Clear);
    stage.keys("1 3 ctrl-z");
    assert_eq!(stage.list(), "");
}

#[test]
fn times_are_understood() {
    for (words, expected) in [
        ("90", Some(90.)),
        (" 1:30 ", Some(90.)),
        ("0:59", Some(59.)),
        ("1: 05", Some(65.)),
        ("1:02:03", Some(3723.)),
        ("", None),
        ("1:60", None),
        ("1:75:00", None),
        ("1:2:3:4", None),
        ("a:10", None),
        ("-5", None),
        ("99999999:00", None),
        ("71582788:59", None),
    ] {
        assert_eq!(seconds(words), expected, "{words}");
    }
}

#[gpui::test]
fn a_song_that_comes_just_after_the_end_is_played(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.press(Pane::Main, Act::Play);
    hear(&stage.deck, 3.5, 44_100);
    stage.update(|player, _, cx| player.add(tunes("mono"), false, cx));
    stage.tick(1);
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Playing, "tone >mono".into())
    );
}

#[gpui::test]
fn songs_that_do_not_play_are_left_out(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b tone"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.until("a song that plays", |player| {
        player.list.current() == Some(2)
    });
    assert_eq!(stage.list(), "a! b! >tone");
    assert_eq!(stage.words(), "b: There is no b");
    stage.listen(0.1);
    assert_eq!(stage.read(|player| player.failures), 0);
    // Another try can work.
    stage.press(Pane::Main, Act::Previous);
    assert_eq!(stage.list(), "a! >b tone");
}

#[gpui::test]
fn many_failures_are_not_the_fault_of_the_songs(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c d e f g"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.until("five failures", |player| player.failures == 5);
    stage.tick(3);
    assert_eq!(stage.list(), "a! b! c! d! >e! f g");
    assert_eq!(stage.words(), "e: There is no e");
    // Two songs that repeat do not fail forever.
    let mut stage = Stage::new(
        &Settings {
            repeats: true,
            ..settings("a b")
        },
        cx,
    );
    stage.press(Pane::Main, Act::Play);
    stage.until("two failures", |player| player.failures == 2);
    stage.tick(3);
    assert_eq!(stage.list(), "a! >b!");
}

#[gpui::test]
fn a_missing_sound_server_is_named(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.deck.fail("There is no sound".into());
    stage.tick(1);
    assert_eq!(stage.words(), "There is no sound");
    // It is said once.
    stage.update(|player, _, _| player.message = None);
    stage.tick(1);
    assert_eq!(stage.words(), "1. tone (0:03)");
}

#[gpui::test]
fn shuffle_plays_every_song_once(cx: &TestAppContext) {
    let mut stage = Stage::new(
        &Settings {
            current: Some(3),
            ..settings("a b c d e f")
        },
        cx,
    );
    stage.press(Pane::Main, Act::Shuffle);
    let mut seen = vec![stage.read(|player| player.list.current())];
    for _ in 0..5 {
        stage.press(Pane::Main, Act::Next);
        seen.push(stage.read(|player| player.list.current()));
    }
    seen.sort();
    assert_eq!(seen, (0..6).map(Some).collect::<Vec<_>>());
    // Without a song that plays, all of them are still to come.
    stage.update(|player, _, _| player.list.set_current(None));
    stage.press(Pane::Main, Act::Play);
    let first = stage.read(|player| player.list.neighbor(false, true, false));
    assert_eq!(first, None);
}

#[gpui::test]
fn a_shuffled_list_starts_with_the_chosen_song(cx: &TestAppContext) {
    let before = Settings {
        shuffles: true,
        current: Some(2),
        ..settings("a b c d e f g h")
    };
    let mut stage = Stage::new(&before, cx);
    let is_first = |stage: &Stage| {
        stage
            .read(|player| player.list.neighbor(false, true, false))
            .is_none()
    };
    assert!(is_first(&stage));
    stage.update(|player, _, cx| player.add(tunes("i j k l m n o p"), true, cx));
    assert!(is_first(&stage));
    stage.press(Pane::Main, Act::Next);
    assert!(!is_first(&stage));
    stage.click(Pane::List, stage.row(3));
    stage.keys("enter");
    assert!(is_first(&stage));
}

#[gpui::test]
fn seconds_are_skipped_only_while_there_is_music(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.keys("right");
    assert_eq!(stage.state(), State::Stopped);
    stage.press(Pane::Main, Act::Play);
    stage.listen(1.);
    stage.perform(Act::Skip(1));
    assert!((stage.seconds() - 2.).abs() < 0.02);
    stage.keys("left");
    assert_eq!(stage.seconds(), 0.);
    stage.press(Pane::Main, Act::Pause);
    stage.perform(Act::Skip(1));
    assert_eq!((stage.state(), stage.seconds()), (State::Paused, 1.));
}

/// How loud each ear is.
fn loudness(stage: &Stage) -> [f32; 2] {
    let frames = hear(&stage.deck, 0.2, 44_100);
    [0, 1].map(|ear| {
        frames
            .iter()
            .map(|frame| frame[ear].abs())
            .fold(0., f32::max)
    })
}

#[gpui::test]
fn the_sliders_change_the_sound(cx: &TestAppContext) {
    let mut stage = Stage::new(
        &Settings {
            volume: 50,
            is_equalizer_on: false,
            ..settings("tone")
        },
        cx,
    );
    stage.press(Pane::Main, Act::Play);
    let near = |[left, right]: [f32; 2], other: [f32; 2]| {
        let is_near = (left - other[0]).abs() < 0.01 && (right - other[1]).abs() < 0.01;
        assert!(is_near, "{left} {right} {other:?}");
    };
    // The start is not as loud.
    loudness(&stage);
    let half = loudness(&stage);
    assert!(half[0] > 0.05);
    // Ears need more than twice the sound for twice the volume.
    stage.drag_slider(Slider::Volume, 1.);
    let whole = loudness(&stage);
    near(whole, half.map(|half| half * 4.));
    stage.drag_slider(Slider::Balance, 0.);
    near(loudness(&stage), [whole[0], 0.]);
    stage.drag_slider(Slider::Balance, 0.5);
    stage.drag_slider(Slider::Volume, 0.);
    near(loudness(&stage), [0., 0.]);
    stage.drag_slider(Slider::Volume, 0.5);
    let half = whole.map(|whole| whole * 0.53 * 0.53);
    // The preamplifier works only when the equalizer is on.
    stage.drag_slider(Slider::Band(0), 1.);
    near(loudness(&stage), half);
    stage.press(Pane::Equalizer, Act::EqualizerOn);
    loudness(&stage);
    let quiet = 10_f32.powf(-12. / 20.);
    near(loudness(&stage), half.map(|half| half * quiet));
}

impl Stage {
    fn slider(&self, slider: Slider) -> (Pane, Rect) {
        self.read(|player| {
            controls::PANES
                .into_iter()
                .flat_map(|pane| {
                    let controls = controls(pane, &player.settings, None).into_iter();
                    controls.map(move |placed| (pane, placed))
                })
                .find(|(_, placed)| placed.0 == Control::Slider(slider))
                .map(|(pane, placed)| (pane, placed.1))
                .unwrap()
        })
    }

    /// Takes a slider and moves it to a value from 0 to 1.
    fn hold_slider(&mut self, slider: Slider, value: f64) {
        let (pane, place) = self.slider(slider);
        let middle = (place.x + place.width / 2, place.y + place.height / 2);
        self.down(pane, middle, |_| {});
        // The knob follows the pointer everywhere, even outside of the window.
        let is_upright = place.height > place.width;
        let target = |start: i32, length: i32| {
            if value == 0. {
                -300
            } else if value == 1. {
                900
            } else {
                start + (f64::from(length) * value) as i32
            }
        };
        let spot = if is_upright {
            (-300, target(place.y, place.height))
        } else {
            (target(place.x, place.width), 900)
        };
        self.drag(pane, spot);
    }

    fn drag_slider(&mut self, slider: Slider, value: f64) {
        self.hold_slider(slider, value);
        self.up();
    }
}

#[gpui::test]
fn sliders_say_their_value_while_they_are_held(cx: &TestAppContext) {
    let mut stage = Stage::new(
        &Settings {
            rows: 0,
            ..settings("tone mono c d e f g h i j")
        },
        cx,
    );
    for (slider, value, words) in [
        (Slider::Volume, 1., "Volume: 100%"),
        (Slider::Volume, 0.5, "Volume: 53%"),
        (Slider::Balance, 1., "Balance: 100% right"),
        (Slider::Balance, 0., "Balance: 100% left"),
        (Slider::Balance, 0.52, "Balance: center"),
        (Slider::Band(0), 0., "Preamp: +12.0 dB"),
        (Slider::Band(0), 1., "Preamp: -12.0 dB"),
        (Slider::Band(1), 0., "60 Hz: +12.0 dB"),
        (Slider::Band(1), 0.5, "60 Hz: +0.0 dB"),
        (Slider::Band(10), 1., "16 kHz: -12.0 dB"),
    ] {
        stage.hold_slider(slider, value);
        assert_eq!(stage.words(), words);
        // The message is there only while the slider is held.
        stage.up();
        assert_eq!(stage.words(), TITLE, "{words}");
    }
    let sliders = stage.read(|player| player.settings.sliders);
    assert_eq!((sliders.preamp, sliders.bands[0]), (-12., 0.));
    assert_eq!(sliders.bands[9], -12.);
    let settings = stage.read(|player| player.settings.clone());
    assert_eq!((settings.volume, settings.balance), (53, 0));

    // Four songs fit.
    stage.drag_slider(Slider::Scroll, 1.);
    assert_eq!(stage.read(|player| player.first_row), 6);
    stage.drag_slider(Slider::Scroll, 0.5);
    assert_eq!(stage.read(|player| player.first_row), 3);
    stage.drag_slider(Slider::Scroll, 0.);
    assert_eq!(stage.read(|player| player.first_row), 0);
}

#[gpui::test]
fn a_song_goes_on_where_the_knob_is_left(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    // Nothing plays.
    stage.hold_slider(Slider::Position, 0.5);
    assert_eq!(stage.words(), TITLE);
    stage.up();
    assert_eq!(
        (stage.state(), stage.words()),
        (State::Stopped, TITLE.into())
    );
    stage.press(Pane::Main, Act::Play);
    stage.listen(1.);
    let value = |stage: &Stage| stage.read(|player| player.value(Slider::Position));
    assert!((value(&stage) - 1. / 3.).abs() < 0.01);
    stage.hold_slider(Slider::Position, 0.5);
    let words = stage.words();
    assert!(words.starts_with("Seek to: 0:01/0:03 ("), "{words}");
    // Another knob says nothing about the position.
    stage.up();
    stage.press(Pane::Main, Act::Stop);
    stage.press(Pane::Main, Act::Play);
    stage.listen(1.);
    stage.hold_slider(Slider::Volume, 1.);
    assert!((value(&stage) - 1. / 3.).abs() < 0.01);
    stage.up();
    stage.hold_slider(Slider::Position, 0.5);
    // The knob is in the hand, and the music goes on until it is left.
    assert!((value(&stage) - 0.5).abs() < 0.02, "{}", value(&stage));
    assert!((stage.seconds() - 1.).abs() < 0.02);
    stage.up();
    assert!((stage.seconds() - 1.5).abs() < 0.05, "{}", stage.seconds());
    assert!((value(&stage) - 0.5).abs() < 0.02);
    stage.hold_slider(Slider::Position, 1.);
    assert_eq!(stage.words(), "Seek to: 0:03/0:03 (100%)");
    stage.up();
    // The file is a bit longer than what YouTube says.
    assert_eq!(value(&stage), 1.);
    // Nor does a stopped song go anywhere.
    stage.press(Pane::Main, Act::Stop);
    stage.hold_slider(Slider::Position, 0.5);
    assert_eq!(stage.words(), "1. tone (0:03)");
    stage.up();
    assert_eq!((stage.state(), stage.seconds()), (State::Stopped, 0.));

    // Without a length there is nowhere to go.
    stage.update(|player, _, cx| {
        player.list.remove(|_| true);
        player.add(vec![song("tone")], true, cx);
    });
    stage.listen(1.);
    stage.drag_slider(Slider::Position, 0.);
    assert!((stage.seconds() - 1.).abs() < 0.02);
    assert_eq!((value(&stage), stage.words()), (0., "1. tone".into()));
}

#[gpui::test]
fn each_song_can_have_its_own_sound(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    let bands = |stage: &Stage| stage.read(|player| player.settings.sliders.bands);
    // Nothing plays yet.
    stage.perform(Act::KeepForSong);
    assert!(stage.read(|player| player.settings.songs_presets.is_empty()));
    stage.press(Pane::Main, Act::Play);
    stage.press(Pane::Equalizer, Act::Level(12));
    assert_eq!(bands(&stage), [12.; 10]);
    stage.perform(Act::KeepForSong);
    assert!(stage.read(|player| player.settings.is_automatic));
    stage.press(Pane::Main, Act::Next);
    assert_eq!(bands(&stage), [0.; 10]);
    stage.press(Pane::Equalizer, Act::Level(-12));
    assert_eq!(bands(&stage), [-12.; 10]);
    stage.press(Pane::Main, Act::Previous);
    assert_eq!(bands(&stage), [12.; 10]);
    // The other song has none, so it gets what was there before.
    stage.press(Pane::Equalizer, Act::Level(0));
    stage.update(|player, _, _| player.save());
    assert_eq!(stage.saved().sliders.bands, [-12.; 10]);
    stage.press(Pane::Main, Act::Next);
    assert_eq!(bands(&stage), [-12.; 10]);
    stage.press(Pane::Equalizer, Act::Level(0));
    stage.press(Pane::Equalizer, Act::Automatic);
    stage.press(Pane::Main, Act::Previous);
    assert_eq!(bands(&stage), [0.; 10]);
    stage.perform(Act::ForgetForSong);
    let settings = stage.read(|player| player.settings.clone());
    assert!(settings.songs_presets.is_empty() && !settings.is_automatic);
}

#[gpui::test]
fn the_sound_of_a_song_ends_with_the_music(cx: &TestAppContext) {
    let mine = Sliders {
        preamp: 0.,
        bands: [6.; equalizer::BANDS],
    };
    let before = Settings {
        sliders: mine,
        current: Some(0),
        ..settings("tone mono")
    };
    let mut stage = Stage::new(&before, cx);
    let sliders = |stage: &Stage| stage.read(|player| player.settings.sliders.bands[0]);
    let saved = |stage: &mut Stage| {
        stage.update(|player, _, _| player.save());
        stage.saved().sliders.bands[0]
    };
    // Nothing plays yet.
    stage.perform(Act::KeepForSong);
    assert_eq!((sliders(&stage), saved(&mut stage)), (6., 6.));

    stage.update(|player, _, _| {
        let own = player.settings.songs_presets.get_mut("tone").unwrap();
        own.bands = [3.; equalizer::BANDS];
    });
    stage.press(Pane::Main, Act::Play);
    assert_eq!((sliders(&stage), saved(&mut stage)), (3., 6.));
    stage.press(Pane::Main, Act::Stop);
    assert_eq!((sliders(&stage), saved(&mut stage)), (6., 6.));
    // From now on, this is for all songs.
    stage.perform(Act::Level(-12));
    assert_eq!(saved(&mut stage), -12.);
    stage.press(Pane::Main, Act::Play);
    assert_eq!(sliders(&stage), 3.);
    // The end of the list is also an end.
    stage.update(|player, _, _| player.list.remove(|entry| entry.song.id == "mono"));
    stage.perform(Act::Repeat);
    stage.perform(Act::Repeat);
    stage.listen(3.5);
    stage.tick(1);
    assert_eq!((stage.state(), sliders(&stage)), (State::Stopped, -12.));
}

#[gpui::test]
fn a_jump_after_the_end_of_a_song_is_in_the_next_one(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone tone mono"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.listen(2.9);
    // The window has not seen yet that this is the next song.
    stage.hear(0.3);
    stage.perform(Act::Skip(1));
    assert_eq!(stage.list(), "tone >tone mono");
    assert!((1. ..1.4).contains(&stage.seconds()), "{}", stage.seconds());
    stage.listen(1.6);
    stage.hear(0.5);
    // That one is over as well.
    stage.click(Pane::List, stage.row(2));
    stage.keys("delete");
    assert_eq!(
        (stage.list(), stage.state()),
        ("tone tone".into(), State::Playing)
    );
}

#[gpui::test]
fn the_position_is_about_the_song_that_is_heard(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let short = Song {
        seconds: Some(2),
        ..song("tone")
    };
    stage.update(|player, _, cx| player.add(vec![short], false, cx));
    let moves: [fn(&mut Player); 2] = [
        |player| player.seek_part(0.5),
        |player| player.adjust(Slider::Position, 0),
    ];
    for (change, expected) in moves.into_iter().zip([1., 0.3]) {
        stage.update(|player, window, cx| {
            player.list.set_current(None);
            player.perform(Act::Stop, window, cx);
            player.perform(Act::Play, window, cx);
        });
        stage.listen(2.9);
        assert_eq!(stage.list(), ">tone tone");
        // The next song begins, and the window has not looked since.
        stage.hear(0.4);
        stage.update(|player, _, _| change(player));
        assert_eq!(stage.list(), "tone >tone");
        let seconds = stage.seconds();
        assert!((seconds - expected).abs() < 0.15, "{seconds} {expected}");
    }
}

#[gpui::test]
fn presets_have_names(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let rock = equalizer::presets().find(|preset| preset.0 == "Rock");
    stage.perform(Act::Preset("Rock".into()));
    let sliders = |stage: &Stage| stage.read(|player| player.settings.sliders);
    assert_eq!(sliders(&stage), rock.unwrap().1);
    stage.perform(Act::Preset("Unknown".into()));
    assert_eq!(sliders(&stage), rock.unwrap().1);
    // An own one comes before a usual one with the same name.
    stage.update(|player, _, _| {
        let own = Sliders::default();
        player.settings.presets.insert("Rock".into(), own);
    });
    stage.perform(Act::Preset("Rock".into()));
    assert_eq!(sliders(&stage), Sliders::default());
    stage.perform(Act::ForgetPreset("Rock".into()));
    assert!(stage.read(|player| player.settings.presets.is_empty()));
}

#[gpui::test]
fn everything_can_be_turned_on_and_off(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let mut twice = |act: Act, read: fn(&Settings) -> bool| {
        let before = stage.read(|player| read(&player.settings));
        stage.perform(act.clone());
        assert_eq!(
            stage.read(|player| read(&player.settings)),
            !before,
            "{act:?}"
        );
        stage.perform(act.clone());
        assert_eq!(
            stage.read(|player| read(&player.settings)),
            before,
            "{act:?}"
        );
    };
    twice(Act::CountDown, |settings| settings.counts_down);
    twice(Act::Show(Pane::Equalizer), |settings| {
        settings.has_equalizer
    });
    twice(Act::Show(Pane::List), |settings| settings.has_list);
    twice(Act::Shade(Pane::Main), |settings| settings.shades[0]);
    twice(Act::Shade(Pane::Equalizer), |settings| settings.shades[1]);
    twice(Act::Shade(Pane::List), |settings| settings.shades[2]);
    twice(Act::Large, |settings| settings.size == Some(200));
    twice(Act::EqualizerOn, |settings| settings.is_equalizer_on);
    twice(Act::Automatic, |settings| settings.is_automatic);
    twice(Act::ThinBars, |settings| settings.has_thin_bars);
    twice(Act::Peaks, |settings| settings.has_peaks);
    twice(Act::Shuffle, |settings| settings.shuffles);
    twice(Act::Repeat, |settings| settings.repeats);

    for picture in [Picture::Wave, Picture::Nothing, Picture::Spectrum] {
        stage.press(Pane::Main, Act::NextPicture);
        assert_eq!(stage.read(|player| player.settings.picture), picture);
    }
    stage.perform(Act::Picture(Picture::Nothing));
    stage.perform(Act::Bars(BarStyle::Fire));
    stage.perform(Act::Wave(WaveStyle::Dots));
    let settings = stage.read(|player| player.settings.clone());
    assert_eq!(settings.picture, Picture::Nothing);
    assert_eq!(
        (settings.bars, settings.wave),
        (BarStyle::Fire, WaveStyle::Dots)
    );
}

#[gpui::test]
fn the_window_is_as_large_as_what_it_shows(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let size_of = |stage: &mut Stage| {
        let size = stage.cx.update(|window, _| window.viewport_size());
        (f32::from(size.width), f32::from(size.height))
    };
    stage.press(Pane::Equalizer, Act::Show(Pane::Equalizer));
    assert_eq!(size_of(&mut stage), (275., 290.));
    stage.press(Pane::Main, Act::Show(Pane::Equalizer));
    stage.press(Pane::Equalizer, Act::Shade(Pane::Equalizer));
    assert_eq!(size_of(&mut stage), (275., 304.));
    stage.keys("ctrl-d");
    assert_eq!(size_of(&mut stage), (550., 608.));
    // The buttons are where they look to be.
    stage.press(Pane::List, Act::Play);
    assert_eq!(stage.state(), State::Playing);
    stage.press(Pane::List, Act::Show(Pane::List));
    assert_eq!(size_of(&mut stage), (550., 260.));
    // The keyboard goes back to a window that is there.
    assert_eq!(stage.read(|player| player.active), Pane::Main);
}

#[gpui::test]
fn the_pictures_follow_the_sound(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.press(Pane::Main, Act::Play);
    let count = |stage: &Stage| stage.read(|player| (player.bars.len(), player.wave.len()));
    stage.update(|player, _, _| player.bars.clear());
    stage.perform(Act::Picture(Picture::Nothing));
    stage.listen(0.5);
    assert_eq!(count(&stage), (0, 0));
    stage.perform(Act::Picture(Picture::Spectrum));
    stage.listen(0.5);
    assert_eq!(count(&stage), (draw::BARS, 0));
    stage.perform(Act::ThinBars);
    stage.listen(0.1);
    assert_eq!(count(&stage).0, draw::COLUMNS);
    stage.perform(Act::Picture(Picture::Wave));
    stage.listen(0.1);
    assert_eq!(count(&stage).1, draw::COLUMNS);
}

#[gpui::test]
fn a_picture_is_made_again_only_when_it_changes(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let images = |stage: &Stage| {
        stage.read(|player| {
            let images = player.shown.iter().map(|shown| {
                let image = shown.image.as_ref()?;
                let size = image.size(0);
                let size = (size.width.0, size.height.0);
                Some((size, Arc::as_ptr(image) as usize))
            });
            images.collect::<Vec<_>>()
        })
    };
    let before = images(&stage);
    let sizes = |images: &[Option<((i32, i32), usize)>]| -> Vec<_> {
        images
            .iter()
            .map(|image| image.map(|image| image.0))
            .collect()
    };
    let (large, larger) = (Some((550, 232)), Some((550, 348)));
    assert_eq!(sizes(&before), [large, large, larger, None]);
    stage.tick(2);
    assert_eq!(images(&stage), before);
    // Only the main window shows this.
    stage.update(|player, _, cx| {
        player.settings.counts_down = true;
        player.settings.volume = 0;
        cx.notify();
    });
    let after = images(&stage);
    assert_ne!(after[0], before[0]);
    assert_eq!(after[1..], before[1..]);
    stage.cx.simulate_scale_factor_change(1.5);
    stage.settle();
    let (large, larger) = (Some((413, 174)), Some((413, 261)));
    assert_eq!(sizes(&images(&stage)), [large, large, larger, None]);
}

#[gpui::test]
fn a_picture_shows_what_is_held_and_which_window_has_the_keyboard(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let images = |stage: &Stage| {
        stage.read(|player| {
            let images = player.shown.iter().filter_map(|shown| shown.image.as_ref());
            let pixels = images.map(|image| image.as_bytes(0).unwrap().to_vec());
            pixels.collect::<Vec<_>>()
        })
    };
    // A window of a Mac has it from its start.
    stage.cx.deactivate_window();
    stage.settle();
    let still = images(&stage);
    stage.cx.update(|window, _| window.activate_window());
    stage.settle();
    let active = images(&stage);
    assert!(active[0] != still[0]);
    assert!(active[1..] == still[1..]);

    let play = stage.place(Pane::Main, &Control::Button(Act::Play));
    stage.down(Pane::Main, play, |_| {});
    let held = images(&stage);
    assert!(held[0] != active[0]);
    stage.drag(Pane::Main, (150, 30));
    assert!(images(&stage) == active);
    stage.up();
    // A slider follows the pointer everywhere.
    let (pane, place) = stage.slider(Slider::Volume);
    stage.down(pane, (place.x + 30, place.y + 5), |_| {});
    let held = images(&stage);
    stage.drag(pane, (place.x + 30, place.y + 35));
    assert!(images(&stage) == held);
    stage.up();
    assert!(images(&stage) != held);
}

#[gpui::test]
fn a_picture_shows_the_time(cx: &TestAppContext) {
    // Without a length, there is no other place that says it.
    let mut stage = Stage::new(&settings(""), cx);
    stage.perform(Act::Picture(Picture::Nothing));
    stage.update(|player, _, cx| player.add(vec![song("tone")], true, cx));
    stage.listen(0.5);
    let mut image = |seconds| {
        stage.update(|player, _, cx| {
            player.status.seconds = seconds;
            cx.notify();
        });
        stage.read(|player| player.shown[0].image.clone()).unwrap()
    };
    let first = image(1.1);
    assert!(Arc::ptr_eq(&first, &image(1.9)));
    assert!(!Arc::ptr_eq(&first, &image(2.)));

    // It comes and goes during a pause.
    stage.press(Pane::Main, Act::Pause);
    let mut brightness = |ticks| {
        stage.update(|player, _, cx| {
            player.ticks = ticks;
            cx.notify();
        });
        let image = stage.read(|player| player.shown[0].image.clone()).unwrap();
        let bytes = image.as_bytes(0).unwrap().iter();
        bytes.map(|byte| u64::from(*byte)).sum::<u64>()
    };
    let (shown, hidden) = (brightness(0), brightness(BLINK));
    assert!(shown > hidden);
    assert_eq!(brightness(BLINK - 1), shown);
    assert_eq!(brightness(2 * BLINK - 1), hidden);
    assert_eq!(brightness(2 * BLINK), shown);
}

#[gpui::test]
fn settings_are_saved_by_themselves(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.update(|player, _, _| player.ticks = 0);
    stage.press(Pane::Main, Act::Next);
    stage.drag_slider(Slider::Volume, 0.);
    // After five seconds.
    stage.tick(21);
    assert_eq!(stage.saved().volume, 80);
    stage.tick(1);
    let saved = stage.saved();
    assert_eq!(
        (saved.volume, saved.current, saved.songs.len()),
        (0, Some(0), 2)
    );

    stage.drag_slider(Slider::Volume, 1.);
    assert!(stage.cx.simulate_close());
    assert_eq!(stage.saved().volume, 100);
    stage.perform(Act::Clear);
    stage.keys("ctrl-q");
    assert_eq!(stage.saved().songs, []);

    let path = impossible(&stage);
    stage.update(|player, _, _| {
        player.services.places.settings = path;
        player.settings.volume = 5;
        player.save();
    });
    let words = stage.words();
    assert!(words.starts_with("Cannot save the settings: "), "{words}");
    // It does not say so every five seconds.
    stage.update(|player, _, _| {
        player.message = None;
        player.save();
    });
    assert_eq!(stage.words(), "YTMusicFS: press L to find music");
    // But it goes on trying.
    let path = stage.fake.path("player.json");
    stage.update(|player, _, _| {
        player.services.places.settings = path;
        player.save();
    });
    assert_eq!(stage.saved().volume, 5);
    let path = impossible(&stage);
    stage.update(|player, _, _| {
        player.services.places.settings = path;
        player.settings.volume = 6;
        player.save();
    });
    assert_eq!(stage.words(), words);
}

#[test]
fn text_has_the_colors_of_the_skin() {
    // Blue comes first in a picture.
    let half_red = gpui::hsla(0., 1., 0.5, 0.2);
    assert_eq!(hsla([0, 0, 255, 51]), half_red);
    assert_eq!(hsla([255, 255, 255, 255]), gpui::white());
}

#[gpui::test]
fn whoever_quits_the_player_saves_it(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.drag_slider(Slider::Volume, 0.);
    assert_eq!(stage.saved().volume, 80);
    // For example in the window that finds music. This frees `stage.cx`.
    cx.quit();
    assert_eq!(stage.saved().volume, 0);
}

/// A Mac has no such names.
#[gpui::test]
#[cfg(target_os = "linux")]
fn a_skin_with_a_strange_name_is_only_worn(cx: &TestAppContext) {
    use std::os::unix::ffi::OsStrExt as _;
    let mut stage = Stage::new(&settings("tone"), cx);
    let name = std::ffi::OsStr::from_bytes(b"R\xffd.wsz");
    let path = stage.fake.path("skins").join(name);
    std::fs::create_dir_all(stage.fake.path("skins")).unwrap();
    write_skin_file(&path);
    stage.update(|player, _, cx| player.open_path(&path, cx));
    assert!(!stage.read(|player| Arc::ptr_eq(&player.skin, &Skin::usual())));
    stage.update(|player, _, _| {
        player.settings.volume = 7;
        player.save();
    });
    let saved = stage.saved();
    assert_eq!((saved.volume, saved.skin), (7, None));
}

#[gpui::test]
fn the_playlist_can_be_edited(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("b a c a"), cx);
    stage.perform(Act::Sort(Order::Title));
    assert_eq!(stage.list(), "a a b c");
    stage.perform(Act::RemoveRepeated);
    assert_eq!(stage.list(), "a b c");
    stage.perform(Act::SelectAll);
    assert_eq!(stage.list(), "a* b* c*");
    stage.perform(Act::SelectNone);
    assert_eq!(stage.list(), "a b c");
    stage.click(Pane::List, stage.row(0));
    stage.perform(Act::SelectOthers);
    assert_eq!(stage.list(), "a b* c*");
    stage.perform(Act::Shift(false));
    assert_eq!(stage.list(), "b* c* a");
    stage.perform(Act::Shift(true));
    assert_eq!(stage.list(), "a b* c*");
    stage.perform(Act::Crop);
    assert_eq!(stage.list(), "b* c*");
    stage.click(Pane::List, stage.row(0));
    stage.perform(Act::RemoveSelected);
    assert_eq!(stage.list(), "c");
    stage.update(|player, _, _| {
        let id = player.list.entries()[0].id;
        player.list.set_failed(id, true);
    });
    stage.perform(Act::RemoveFailed);
    assert_eq!(stage.list(), "");
}

#[gpui::test]
fn the_deck_knows_when_the_next_song_changes(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone c mono"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.click(Pane::List, stage.row(1));
    stage.keys("delete");
    stage.listen(3.5);
    assert_eq!(stage.list(), "tone >mono");
}

#[gpui::test]
fn the_list_can_change_in_the_last_seconds_of_a_song(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.press(Pane::Main, Act::Play);
    // The deck has decoded the next song by now.
    stage.listen(2.5);
    stage.update(|player, _, cx| player.add(tunes("tone"), false, cx));
    stage.listen(1.);
    assert_eq!(stage.list(), "tone >mono tone");
    stage.listen(1.5);
    assert_eq!(stage.list(), "tone mono >tone");
    stage.update(|player, _, _| player.seek_part(0.));
    stage.listen(0.2);
    assert_eq!(stage.read(|player| player.status.channels), 2);
    stage.press(Pane::Main, Act::Previous);
    stage.press(Pane::Main, Act::Previous);
    stage.listen(2.5);
    stage.click(Pane::List, stage.row(1));
    stage.keys("delete");
    stage.listen(1.);
    assert_eq!(stage.list(), "tone >tone");
}

#[gpui::test]
fn the_end_of_the_position_is_the_end_of_the_song(cx: &TestAppContext) {
    // YouTube says that it is longer than it is.
    let longer = Settings {
        songs: vec![
            Song {
                seconds: Some(9),
                ..song("tone")
            },
            song("mono"),
        ],
        ..settings("")
    };
    let mut stage = Stage::new(&longer, cx);
    stage.press(Pane::Main, Act::Play);
    stage.update(|player, _, _| player.seek_part(1.));
    stage.listen(0.5);
    assert_eq!(stage.list(), "tone >mono");
}

#[gpui::test]
fn the_next_song_is_prepared_while_this_one_plays(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono tone"), cx);
    let prepared = |stage: &Stage| {
        let requests = stage.fake.requests().into_iter();
        let prepared = requests.filter(|request| request["do"] == "prepare");
        prepared
            .map(|request| request["song"].clone())
            .collect::<Vec<_>>()
    };
    // Whoever skips many songs waits for none of them.
    stage.press(Pane::Main, Act::Play);
    stage.press(Pane::Main, Act::Next);
    stage.press(Pane::Main, Act::Previous);
    stage.listen(1.9);
    assert_eq!(prepared(&stage), Vec::<Value>::new());
    stage.listen(0.2);
    stage.tick(3);
    eventually("the next song", || prepared(&stage) == [json!("mono")]);
    // Now another one is the next, and after that one comes nothing.
    stage.click(Pane::List, stage.row(1));
    stage.keys("delete");
    stage.press(Pane::Main, Act::Next);
    stage.listen(2.5);
    eventually("the other song", || prepared(&stage) == [json!("tone")]);
    stage.music().prepare(&song("last"));
    eventually("the last request", || prepared(&stage) == [json!("last")]);
}

#[gpui::test]
fn the_next_song_is_prepared_after_two_seconds(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.press(Pane::Main, Act::Play);
    let next = stage.read(|player| player.list.entries()[1].id);
    for (seconds, expected) in [(1.99, None), (2., Some(next))] {
        stage.update(|player, _, _| {
            player.status.seconds = seconds;
            player.prepare();
            assert_eq!(player.prepared, expected);
        });
    }
}

#[gpui::test]
fn a_change_does_not_stop_a_song_that_has_just_started(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.listen(2.);
    // The window has not seen yet that this is the next song.
    stage.hear(1.5);
    stage.update(|player, _, cx| player.add(tunes("tone"), false, cx));
    assert_eq!(stage.list(), ">tone mono tone");
    stage.listen(0.1);
    assert_eq!(stage.list(), "tone >mono tone");
    stage.listen(0.9);
    assert_eq!(stage.list(), "tone mono >tone");
}

#[gpui::test]
fn songs_are_not_added_twice_or_played_without_being_asked(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.update(|player, _, cx| player.add(tunes("mono"), false, cx));
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Stopped, "tone mono".into())
    );
    stage.update(|player, _, cx| player.add(tunes("tone c"), true, cx));
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Playing, "tone mono >tone c".into())
    );
    // A song that is not there does nothing.
    stage.update(|player, _, _| player.play(99));
    assert_eq!(stage.list(), "tone mono >tone c");
    stage.update(|player, _, cx| player.add(Vec::new(), true, cx));
    assert_eq!(stage.list(), "tone mono >tone c");
}

#[gpui::test]
fn skins_are_kept(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let skin = |stage: &Stage| stage.read(|player| player.settings.skin.clone());
    let file = stage.fake.path("Blue.WSZ");
    write_skin_file(&file);
    let copy = stage.fake.path("skins/Blue.WSZ");
    for _ in 0..2 {
        // The second one is there already.
        let path = if skin(&stage).is_some() { &copy } else { &file };
        stage.update(|player, _, cx| player.open_path(path, cx));
        assert_eq!(skin(&stage), Some(copy.clone()));
        assert!(!stage.read(|player| Arc::ptr_eq(&player.skin, &Skin::usual())));
        assert!(copy.exists());
    }
    assert_eq!(stage.words(), "Skin: Blue");
    // Nothing else is left there.
    let kept = stage.fake.path("skins").read_dir().unwrap().count();
    assert_eq!(kept, 1);
    // A folder stays where it is.
    let folder = stage.fake.path("Red 5.5");
    write_skin(&folder);
    stage.update(|player, _, cx| player.open_path(&folder, cx));
    assert_eq!(skin(&stage), Some(folder));
    assert_eq!(stage.words(), "Skin: Red 5.5");

    let song = stage.fake.path("song");
    stage.update(|player, _, cx| player.open_path(&song, cx));
    assert_eq!(stage.words(), "This is not a Winamp skin");
    let blocked = impossible(&stage);
    stage.update(|player, _, cx| {
        player.services.places.skins = vec![blocked];
        player.open_path(&file, cx);
    });
    let words = stage.words();
    assert!(words.starts_with("Cannot keep this skin: "), "{words}");

    stage.perform(Act::Skin(Some("/missing.wsz".into())));
    let words = stage.words();
    assert!(words.starts_with("Cannot open this skin: "), "{words}");
    stage.perform(Act::Skin(None));
    assert_eq!(skin(&stage), None);
    assert!(stage.read(|player| Arc::ptr_eq(&player.skin, &Skin::usual())));
}

#[gpui::test]
fn the_original_skins_come_from_the_museum(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let skin = |stage: &Stage| stage.read(|player| player.settings.skin.clone());
    let [two, three, five, bento] = &ORIGINALS;
    write_skin_file(&stage.fake.path("Red.wsz"));
    let get = "mkdir -p \"${4%/*}\"; cp \"$here/Red.wsz\" \"$4\"";
    let folder = stage.fake.path("skins");
    stage.fake.answer("skin", get);
    stage.perform(Act::GetSkin(two));
    let worn = two.file(&folder);
    assert_eq!(worn, folder.join("Winamp 2.wsz"));
    assert_eq!(skin(&stage), Some(worn.clone()));
    assert_eq!(stage.words(), "Skin: Winamp 2");
    assert!(!stage.read(|player| Arc::ptr_eq(&player.skin, &Skin::usual())));
    let call = format!("skin {} {} {}", two.id, two.checksum, worn.display());
    assert_eq!(stage.fake.calls(), [call]);

    let mut perform = |acts: &[(Act, &str)]| {
        let player = stage.player.clone();
        stage.cx.update(|window, cx| {
            player.update(cx, |player, cx| {
                for (act, words) in acts {
                    player.perform(act.clone(), window, cx);
                    assert_eq!(player.words(), *words, "{act:?}");
                }
            });
        });
        stage.settle();
        (skin(&stage), stage.words(), stage.fake.calls().len())
    };
    // A menu that was opened before does not download it again.
    let usual = "Skin: YTMusicFS";
    let again = [
        (Act::Skin(None), usual),
        (Act::GetSkin(two), "Skin: Winamp 2"),
    ];
    assert_eq!(perform(&again), (Some(worn), "Skin: Winamp 2".into(), 0));
    // Another choice is newer than a slow download.
    let late = [
        (Act::GetSkin(three), "Downloading Winamp3 Classified…"),
        (Act::Skin(None), usual),
    ];
    assert_eq!(perform(&late), (None, usual.into(), 1));
    assert!(three.file(&folder).exists());
    // It is still the same download, also after another choice.
    let words = "Downloading Winamp5 Classified…";
    let twice = [
        (Act::GetSkin(five), words),
        (Act::GetSkin(five), words),
        (Act::Skin(None), usual),
        (Act::GetSkin(five), words),
    ];
    let worn = Some(five.file(&folder));
    assert_eq!(
        perform(&twice),
        (worn.clone(), "Skin: Winamp5 Classified".into(), 1)
    );

    stage.fake.answer("skin", "echo 'No network'; exit 1");
    // Without a network, the next try is a new download.
    for _ in 0..2 {
        stage.perform(Act::GetSkin(bento));
        assert_eq!(
            (skin(&stage), stage.words()),
            (worn.clone(), "No network".into())
        );
        assert_eq!(stage.fake.calls().len(), 1);
    }
    // Another player got it first.
    stage
        .fake
        .answer("skin", &format!("{get}; echo 'File exists'; exit 1"));
    stage.perform(Act::GetSkin(bento));
    assert_eq!(skin(&stage), Some(bento.file(&folder)));
    assert_eq!(stage.words(), "Skin: Bento Classified");
}

#[gpui::test]
fn playlists_are_files(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b"), cx);
    let path = stage.fake.path("list.M3U8");
    let open = |stage: &mut Stage, path: &Path| {
        stage.perform(Act::OpenList);
        let path = path.to_owned();
        stage.cx.simulate_path_prompt_response(|options| {
            assert_eq!(options.prompt.as_deref(), Some("Open a playlist"));
            assert!(options.files && !options.directories && !options.multiple);
            Some(vec![path])
        });
        stage.settle();
    };
    open(&mut stage, &path);
    let words = stage.words();
    assert!(words.starts_with("Cannot open this playlist: "), "{words}");
    std::fs::write(&path, "#EXTM3U\n/music/one.mp3\n").unwrap();
    open(&mut stage, &path);
    assert_eq!(stage.words(), "This playlist has no songs from YouTube");
    assert_eq!(stage.list(), "a b");
    let link = "https://music.youtube.com/watch?v=abcdefghijk";
    let text = format!("#EXTM3U\n#EXTINF:3,Ana - One\n{link}\n");
    std::fs::write(&path, &text).unwrap();
    open(&mut stage, &path);
    assert_eq!(
        (stage.list(), stage.state()),
        ("One".into(), State::Stopped)
    );

    let new = stage.fake.path("new.m3u8");
    stage.perform(Act::SaveList);
    stage.cx.simulate_new_path_selection(|_| Some(new.clone()));
    stage.settle();
    assert_eq!(stage.words(), "The playlist is saved");
    assert_eq!(std::fs::read_to_string(new).unwrap(), text);
    let blocked = impossible(&stage);
    stage.perform(Act::SaveList);
    stage.cx.simulate_new_path_selection(|_| Some(blocked));
    stage.settle();
    let words = stage.words();
    assert!(words.starts_with("Cannot save the playlist: "), "{words}");
}

#[gpui::test]
fn dialogs_can_be_closed_or_missing(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.perform(Act::OpenSkin);
    stage.cx.simulate_path_prompt_response(|options| {
        assert_eq!(options.prompt.as_deref(), Some("Open a skin"));
        None
    });
    stage.settle();
    stage.perform(Act::SaveList);
    stage.cx.simulate_new_path_selection(|_| None);
    stage.settle();
    assert_eq!(stage.words(), TITLE);
    stage.update(|player, _, _| {
        assert_eq!(player.chosen::<u8, _>(Err("the dialog is gone")), None);
        assert!(player.message.is_none());
        let missing = Ok::<_, ()>(Err(anyhow::anyhow!("no portal")));
        assert_eq!(player.chosen::<u8, _>(missing), None);
    });
    assert_eq!(stage.words(), "Cannot ask for a file: no portal");
}

#[gpui::test]
fn links_are_pasted(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.keys("ctrl-v");
    assert_eq!(stage.words(), "Copy a link from YouTube Music first");
    let copy = |stage: &Stage, text: &str| {
        let text = ClipboardItem::new_string(text.to_owned());
        stage.cx.write_to_clipboard(text);
    };
    let found = json!([{"id": "b", "title": "b"}, {"id": "c", "title": "c"}]);
    std::fs::write(stage.fake.path("link.json"), found.to_string()).unwrap();
    copy(&stage, "see https://youtu.be/1\nhttps://youtu.be/2");
    stage.keys("ctrl-v");
    assert_eq!(stage.words(), "Added: 4 songs");
    assert_eq!(
        (stage.list(), stage.state()),
        ("a b c b c".into(), State::Stopped)
    );
    let links = stage.fake.requests().into_iter();
    let links: Vec<_> = links.map(|request| request["link"].clone()).collect();
    assert_eq!(links, ["https://youtu.be/1", "https://youtu.be/2"]);
    std::fs::write(stage.fake.path("link.error"), "This link is wrong").unwrap();
    stage.keys("ctrl-v");
    assert_eq!(stage.words(), "This link is wrong");
}

#[gpui::test]
fn links_are_copied_and_opened(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c"), cx);
    let link = |id: &str| Some(format!("https://music.youtube.com/watch?v={id}"));
    stage.keys("alt-3");
    assert_eq!(stage.cx.opened_url(), None);
    stage.keys("ctrl-c");
    assert!(stage.cx.read_from_clipboard().is_none());
    stage.press(Pane::Main, Act::Next);
    stage.press(Pane::Main, Act::Information(Which::Playing));
    assert_eq!(stage.cx.opened_url(), link("a"));
    // The selected song comes before the one that plays.
    stage.click(Pane::List, stage.row(1));
    stage.keys("alt-3");
    assert_eq!(stage.cx.opened_url(), link("b"));
    stage.keys("ctrl-c");
    assert_eq!(stage.words(), "Copied: 1 link");
    stage.keys("ctrl-a ctrl-c");
    assert_eq!(stage.words(), "Copied: 3 links");
    let copied = stage.cx.read_from_clipboard().and_then(|item| item.text());
    let links = ["a", "b", "c"].map(|id| link(id).unwrap());
    assert_eq!(copied, Some(links.join("\n")));
    stage.press(Pane::Main, Act::About);
    assert_eq!(stage.cx.opened_url().as_deref(), Some(HOME));
    stage.perform(Act::MoreSkins);
    assert_eq!(stage.cx.opened_url().as_deref(), Some(SKINS));
}

#[gpui::test]
fn other_windows_open_once(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let is_finder = |stage: &Stage| stage.others()[0].downcast::<Finder>().is_some();
    // Twice before the desktop has opened it.
    stage.update(|player, window, cx| {
        player.perform(Act::Find(Page::Search), window, cx);
        player.perform(Act::Find(Page::Search), window, cx);
    });
    assert!(stage.others().len() == 1 && is_finder(&stage));
    stage.keys("j");
    assert_eq!(stage.others().len(), 1);
    let is_active = stage.other().update(|window, _| window.is_window_active());
    assert!(is_active);
    stage.other().update(|window, _| window.remove_window());
    stage.keys("l");
    assert_eq!(stage.others().len(), 1);
    // A window with one question is small, also when it was another one before.
    let height = |stage: &Stage| {
        stage
            .other()
            .update(|window, _| window.bounds().size.height)
    };
    assert_eq!(height(&stage), px(640.));
    stage.keys("ctrl-j");
    assert_eq!(height(&stage), px(160.));
    stage.other().simulate_resize(size(px(500.), px(200.)));
    stage.perform(Act::Find(Page::Preset));
    assert_eq!(height(&stage), px(200.));
    stage.keys("j");
    assert_eq!(height(&stage), px(640.));
    stage.other().update(|window, _| window.remove_window());
    stage.keys("ctrl-j");
    assert_eq!(height(&stage), px(160.));
    stage.other().update(|window, _| window.remove_window());

    stage.update(|player, _, cx| {
        player.show_panel(cx);
        player.show_panel(cx);
    });
    assert!(stage.others().len() == 1 && !is_finder(&stage));
    stage.keys("ctrl-p");
    let is_active = stage.other().update(|window, _| window.is_window_active());
    assert!(is_active);
    stage.other().update(|window, _| window.remove_window());
    stage.keys("ctrl-p");
    assert_eq!(stage.others().len(), 1);

    let mut result = stage.update(|player, _, _| player.opened::<()>(Err(anyhow::anyhow!("no"))));
    assert_eq!(result.take(), None);
    assert_eq!(stage.words(), "Cannot open the window: no");
    // Without songs, Play asks for some.
    stage.other().update(|window, _| window.remove_window());
    stage.perform(Act::Clear);
    stage.press(Pane::Main, Act::Play);
    assert!(is_finder(&stage));
}

#[gpui::test]
fn the_places_are_those_of_the_desktop() {
    let variables = |given: &'static [(&str, &str)]| {
        Places::new(move |name| {
            let found = given.iter().find(|variable| variable.0 == name);
            found.map(|variable| variable.1.into())
        })
    };
    let places = variables(&[("HOME", "/home/ana"), ("XDG_CONFIG_HOME", "relative")]);
    let path = |path: &str| PathBuf::from(path);
    assert_eq!(
        places.settings,
        path("/home/ana/.config/ytmusicfs/player.json")
    );
    assert_eq!(
        places.skins,
        [
            path("/home/ana/.local/share/ytmusicfs/skins"),
            path("/home/ana/.local/share/audacious/Skins"),
            path("/home/ana/.local/share/audacious/Skins"),
            path("/usr/share/audacious/Skins"),
            path("/run/host/usr/share/audacious/Skins"),
        ]
    );
    let places = variables(&[("XDG_CONFIG_HOME", "/config"), ("XDG_DATA_HOME", "/data")]);
    assert_eq!(places.settings, path("/config/ytmusicfs/player.json"));
    assert_eq!(places.skins[0], path("/data/ytmusicfs/skins"));
    // A Flatpak has its own data, and the skins of Audacious stay where they are.
    let places = variables(&[("HOME", "/home/ana"), ("XDG_DATA_HOME", "/data")]);
    assert_eq!(places.skins[1], path("/data/audacious/Skins"));
    assert_eq!(
        places.skins[2],
        path("/home/ana/.local/share/audacious/Skins")
    );
}

#[test]
fn skins_are_found_by_name() {
    let fake = Fake::default();
    write_skin(&fake.path("one/b folder"));
    write_skin(&fake.path("two/C folder"));
    for name in ["one/A.wsz", "one/d.ZIP", "one/readme.txt"] {
        std::fs::write(fake.path(name), "").unwrap();
    }
    // The usual desktop has two names for the same folder.
    let skins = ["one", "missing", "two", "two"].map(|name| fake.path(name));
    let places = Places {
        settings: PathBuf::new(),
        skins: skins.into(),
    };
    let found = places.find();
    let names: Vec<_> = found.iter().map(|skin| skin.name.as_str()).collect();
    assert_eq!(names, ["A", "b folder", "C folder", "d"]);
    assert_eq!(found[0].path, fake.path("one/A.wsz"));
}

#[test]
fn things_are_counted() {
    assert_eq!(count(0, "song"), "0 songs");
    assert_eq!(count(1, "song"), "1 song");
    assert_eq!(count(2, "song"), "2 songs");
}

#[gpui::test]
fn menus_open_below_their_button(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.press(Pane::Main, Act::Menu(Menu::Main));
    let kind = |stage: &Stage| stage.read(|player| player.menu.as_ref().map(|menu| menu.kind));
    assert_eq!(kind(&stage), Some(Menu::Main));
    let place = stage.read(|player| player.menu.as_ref().map(|menu| menu.place));
    let expected = Bounds::new(point(px(6.), px(3.)), size(px(9.), px(9.)));
    assert_eq!(place, Some(expected));
    let menu = stage.other();
    let bounds = menu.update(|window, _| window.bounds());
    // Between its groups are three lines.
    let height = 17. * 48. + 3. * 9. + 16.;
    assert_eq!(bounds.size, size(px(340.), px(height)));
    let last = menu.debug_bounds("Close").unwrap();
    assert_eq!(last.bottom(), px(height - 8.));
    // The same button closes it.
    stage.press(Pane::Main, Act::Menu(Menu::Main));
    assert_eq!((kind(&stage), stage.others().len()), (None, 0));

    // An item opens another menu at the same place, or does something.
    stage.press(Pane::Main, Act::Menu(Menu::Main));
    stage.pick("Options");
    assert_eq!(kind(&stage), Some(Menu::Options));
    let new = stage.read(|player| player.menu.as_ref().map(|menu| menu.place));
    assert_eq!(new, place);
    stage.pick("Show only the title");
    assert_eq!((kind(&stage), stage.others().len()), (None, 0));
    assert!(stage.read(|player| player.settings.shades[0]));
    // A menu that is closed does nothing more.
    stage.update(|player, window, cx| {
        player.point_at_item(1, None, cx);
        player.point_at_nothing(cx);
        player.pick(Act::Shade(Pane::Main), window, cx);
    });
    assert_eq!(kind(&stage), None);
    assert!(stage.read(|player| player.settings.shades[0]));
}

#[gpui::test]
fn menus_follow_the_pointer_and_the_keyboard(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let row = |stage: &Stage| stage.read(|player| player.menu.as_ref().and_then(|menu| menu.row));
    stage.keys("alt-f");
    // Nothing is chosen yet.
    stage.keys("enter");
    assert_eq!(stage.others().len(), 1);
    stage.keys("up");
    assert_eq!(row(&stage), Some(16));
    stage.keys("down down");
    assert_eq!(row(&stage), Some(1));
    stage.keys("up");
    assert_eq!(row(&stage), Some(0));
    stage.keys("up");
    assert_eq!(row(&stage), Some(16));
    let menu = stage.other();
    let item = menu.debug_bounds("Playback").unwrap();
    for place in [item.origin, item.center()] {
        menu.simulate_mouse_move(place, None, Modifiers::none());
    }
    assert_eq!(row(&stage), Some(9));
    menu.simulate_mouse_move(point(px(-5.), px(-5.)), None, Modifiers::none());
    assert_eq!(row(&stage), None);
    stage.keys("down down down down down down down down down down enter");
    let kind = stage.read(|player| player.menu.as_ref().map(|menu| menu.kind));
    assert_eq!(kind, Some(Menu::Playback));
    // Other keys work as always.
    stage.keys("r");
    assert!(stage.read(|player| player.settings.repeats));
    stage.keys("escape escape");
    assert_eq!(stage.others().len(), 0);

    stage.keys("alt-s");
    assert_eq!(stage.others().len(), 1);
    // The menu closes when the user goes to another program.
    stage.cx.update(|window, _| window.activate_window());
    stage.settle();
    assert_eq!(stage.others().len(), 1);
    stage.cx.deactivate_window();
    stage.settle();
    assert_eq!(stage.others().len(), 0);
}

#[gpui::test]
fn the_keyboard_and_the_pointer_do_not_disturb_each_other(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let row = |stage: &Stage| stage.read(|player| player.menu.as_ref().and_then(|menu| menu.row));
    let to = |menu: &mut VisualTestContext, place| {
        menu.simulate_mouse_move(place, None, Modifiers::none());
    };
    stage.keys("alt-f");
    let menu = stage.other();
    let place = |menu: &mut VisualTestContext, name| menu.debug_bounds(name).unwrap().center();
    menu.simulate_accessibility_activation();
    stage.settle();
    // The menu has opened below a pointer that rests.
    let library = place(menu, "Your library…");
    to(menu, library);
    to(menu, library);
    assert_eq!(row(&stage), None);
    stage.keys("up");
    let last = row(&stage).unwrap();
    assert!(last > 5);
    to(menu, library);
    assert_eq!(row(&stage), Some(last));
    // Now it moves, in both directions.
    to(menu, library + point(px(1.), px(0.)));
    assert_eq!(row(&stage), Some(1));
    for (name, index) in [("Add copied links", 3), ("Your library…", 1)] {
        let item = place(menu, name);
        to(menu, item);
        assert_eq!(row(&stage), Some(index), "{name}");
        assert_eq!(nodes(menu, name)[0]["selected"], true);
    }
    // It takes the item back from the keyboard.
    stage.keys("down down");
    assert_eq!(row(&stage), Some(3));
    to(menu, library + point(px(1.), px(0.)));
    assert_eq!(row(&stage), Some(1));
    assert_eq!(nodes(menu, "Your library…")[0]["selected"], true);
    // Linux only says that it has left, and not where it is then.
    menu.simulate_event(MouseExitEvent {
        position: library,
        ..MouseExitEvent::default()
    });
    menu.update(|window, _| window.refresh());
    stage.settle();
    assert_eq!(row(&stage), None);
    assert_ne!(nodes(menu, "Your library…")[0]["selected"], true);
    to(menu, library);
    assert_eq!(row(&stage), Some(1));
    stage.keys("escape");

    // The keyboard moves other items below the pointer.
    stage.update(|player, _, _| {
        let own = (0..20).map(|number| (format!("Own {number}"), Sliders::default()));
        player.settings.presets.extend(own);
    });
    stage.press(Pane::Equalizer, Act::Menu(Menu::Presets));
    let menu = stage.other();
    let last = stage.read(|player| player.menu.as_ref().unwrap().items.len()) - 1;
    let rest = point(px(100.), px(200.));
    to(menu, rest + point(px(1.), px(0.)));
    to(menu, rest);
    let first = row(&stage).unwrap();
    for index in first + 1..=last {
        stage.keys("down");
        assert_eq!(row(&stage), Some(index));
    }
    // So does the wheel, and then it is the pointer that chooses.
    for distance in [1., 2.] {
        to(menu, rest + point(px(distance), px(0.)));
    }
    let below = row(&stage).unwrap();
    assert!((first + 2..last).contains(&below), "{below} {last}");
    menu.simulate_event(ScrollEvent {
        position: rest + point(px(2.), px(0.)),
        delta: ScrollDelta::Pixels(point(px(0.), px(96.))),
        ..ScrollEvent::default()
    });
    stage.settle();
    assert_eq!(row(&stage), Some(below - 2));
}

#[gpui::test]
fn menus_have_a_way_back(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.listen(1.);
    let open = |stage: &Stage| {
        stage.read(|player| {
            let menu = player.menu.as_ref();
            menu.map(|menu| (menu.kind, menu.row, menu.trail.clone()))
        })
    };
    stage.keys("alt-f");
    // Only what opens another menu goes to the right, and there is nothing on the left.
    stage.keys("down right left");
    assert_eq!(open(&stage), Some((Menu::Main, Some(0), vec![])));
    assert!(stage.seconds() > 0.9);
    stage.pick("Options");
    let trail = vec![Menu::Main];
    assert_eq!(open(&stage), Some((Menu::Options, None, trail.clone())));
    // Someone who comes back is where they were.
    stage.pick("Back");
    assert_eq!(open(&stage), Some((Menu::Main, Some(13), vec![])));
    // The keyboard begins after the way back.
    stage.keys("right");
    assert_eq!(open(&stage), Some((Menu::Options, Some(1), trail.clone())));
    stage.keys("left");
    assert_eq!(open(&stage), Some((Menu::Main, Some(13), vec![])));
    stage.keys("up space");
    assert_eq!(open(&stage), Some((Menu::Size, Some(1), trail)));
    stage.keys("escape");
    assert_eq!(open(&stage), Some((Menu::Main, Some(12), vec![])));
    stage.keys("escape");
    assert_eq!((open(&stage), stage.others().len()), (None, 0));
}

/// The buttons of the playlist that opened are drawn again over its text.
#[gpui::test]
fn open_buttons_are_those_of_the_playlist(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let above = |stage: &Stage| {
        stage.read(|player| {
            let places: Vec<_> = controls::places(&player.settings).collect();
            let image = |index: usize| player.shown[index].image.clone().unwrap();
            let images: Vec<_> = places
                .iter()
                .enumerate()
                .map(|(index, (_, place))| (image(index), *place))
                .collect();
            let ((image, place), part) = player.above(&places, &images)?;
            Some((image.id == images[2].0.id, place == places[2].1, part))
        })
    };
    assert_eq!(above(&stage), None);
    stage.click(
        Pane::List,
        stage.place(Pane::List, &Control::Drawer(Drawer::Add)),
    );
    let (is_image, is_place, part) = above(&stage).unwrap();
    assert!(is_image && is_place);
    let list = stage.read(|player| controls::places(&player.settings).last().unwrap().1);
    assert!(list.contains(&part.origin) && part.size.height < list.size.height);
    stage.perform(Act::Show(Pane::List));
    assert_eq!(above(&stage), None);
}

/// The rows of the open menu that have a line above them.
fn lines(stage: &Stage) -> Vec<usize> {
    let menu = stage.other();
    let has_line = |row: &usize| menu.debug_bounds(format!("line {row}").leak()).is_some();
    (0..20).filter(has_line).collect()
}

#[gpui::test]
fn lines_are_between_the_groups_of_a_menu(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.keys("alt-f");
    assert_eq!(lines(&stage), [4, 8, 14]);
    // The way back is a group too.
    stage.pick("Options");
    assert_eq!(lines(&stage)[0], 1);
}

#[gpui::test]
fn the_player_has_many_sizes(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let sizes = |stage: &mut Stage| {
        let window = stage.cx.update(|window, _| window.viewport_size());
        stage.read(|player| {
            let image = player.shown[0].image.as_ref().unwrap().size(0);
            (
                player.settings.size(),
                window,
                (image.width.0, image.height.0),
            )
        })
    };
    // The picture has all pixels of a screen that has twice as many.
    assert_eq!(
        sizes(&mut stage),
        (100, size(px(275.), px(406.)), (550, 232))
    );
    stage.perform(Act::Menu(Menu::Main));
    stage.keys("ctrl-+ ctrl-=");
    assert_eq!(
        sizes(&mut stage),
        (150, size(px(413.), px(609.)), (826, 348))
    );
    assert_eq!(stage.words(), "Size: 150%");
    stage.keys("ctrl--");
    assert_eq!(
        sizes(&mut stage),
        (125, size(px(344.), px(508.)), (688, 290))
    );
    // The original one, and back.
    stage.keys("ctrl-0");
    assert_eq!(sizes(&mut stage).0, 100);
    stage.keys("ctrl-d");
    assert_eq!(sizes(&mut stage).0, 125);
    stage.press(Pane::Main, Act::Large);
    assert_eq!(sizes(&mut stage).0, 100);
    let spot = stage.place(Pane::Main, &Control::Button(Act::Large));
    stage.down(Pane::Main, spot, |event| event.button = MouseButton::Right);
    stage.pick("400%");
    let largest = (250, size(px(688.), px(1015.)), (1376, 580));
    assert_eq!(sizes(&mut stage), largest);
    assert_eq!(stage.words(), "Size: 250%, the largest for this screen");
    stage.keys("ctrl-+");
    assert_eq!(sizes(&mut stage), largest);
    // The chosen one comes when there is place for it.
    assert_eq!(stage.read(|player| player.settings.size), Some(400));
    stage.keys("ctrl--");
    assert_eq!(sizes(&mut stage).0, 200);
    stage.perform(Act::Size(400));
    stage.keys("ctrl-d ctrl-d");
    assert_eq!(sizes(&mut stage), largest);
    assert_eq!(stage.words(), "Size: 250%, the largest for this screen");
    // Buttons are where they look to be.
    stage.press(Pane::Main, Act::Shuffle);
    assert!(stage.read(|player| player.settings.shuffles));
    // There is no place for a third window in a size that two just fill.
    stage.perform(Act::Show(Pane::Equalizer));
    stage.perform(Act::Size(300));
    assert_eq!(stage.words(), "Size: 300%");
    stage.perform(Act::Show(Pane::Equalizer));
    assert_eq!(sizes(&mut stage), largest);
    assert_eq!(stage.words(), "Size: 250%, the largest for this screen");
    stage.keys("ctrl-+ ctrl-d ctrl-d");
    stage.perform(Act::Size(300));
    assert_eq!(sizes(&mut stage), largest);
    stage.perform(Act::Shade(Pane::Equalizer));
    assert_eq!(sizes(&mut stage).0, 300);
    stage.perform(Act::Shade(Pane::Equalizer));
    assert_eq!(sizes(&mut stage).0, 250);
    // Neither is there for a longer playlist.
    stage.keys("ctrl-tab ctrl-tab ctrl-shift-down");
    assert_eq!(sizes(&mut stage), largest);
    // Graphics cards do not show more than this.
    stage.update(|player, _, cx| {
        player.settings.columns = 40;
        player.settings.screen = None;
        cx.notify();
    });
    let list = stage.read(|player| player.shown[2].image.as_ref().unwrap().size(0));
    assert_eq!((list.width.0, list.height.0), (4096, 559));
}

#[gpui::test]
fn a_control_says_what_it_does_when_the_pointer_stays(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let tip = |stage: &mut Stage, act: Act, words: &'static str| {
        let position = stage.at(Pane::Main, stage.place(Pane::Main, &Control::Button(act)));
        stage
            .cx
            .simulate_mouse_move(position, None, Modifiers::none());
        stage
            .cx
            .executor()
            .advance_clock(Duration::from_millis(600));
        stage.settle();
        stage.cx.debug_bounds(words)
    };
    let play = "Tip: Play (X)";
    let place = tip(&mut stage, Act::Play, play).unwrap();
    assert!(place.size.width <= px(240.), "{place:?}");
    let about = "Tip: About YTMusicFS (Ctrl+F1)";
    let about = if cfg!(target_os = "macos") {
        "Tip: About YTMusicFS (⌘F1)"
    } else {
        about
    };
    assert!(tip(&mut stage, Act::About, about).is_some());
    assert!(stage.cx.debug_bounds(play).is_none());
    // Someone who has pressed it knows it, until the pointer was elsewhere.
    assert!(tip(&mut stage, Act::Play, play).is_some());
    stage.press(Pane::Main, Act::Play);
    for _ in 0..3 {
        assert!(tip(&mut stage, Act::Play, play).is_none());
    }
    assert!(tip(&mut stage, Act::About, about).is_some());
    assert!(tip(&mut stage, Act::Play, play).is_some());

    // The buttons that open are over others.
    let add = stage.place(Pane::List, &Control::Drawer(Drawer::Add));
    let hover = |stage: &mut Stage, spot, words| {
        let position = stage.at(Pane::List, spot);
        let elsewhere = point(px(0.), px(0.));
        for position in [elsewhere, position] {
            stage
                .cx
                .simulate_mouse_move(position, None, Modifiers::none());
        }
        stage
            .cx
            .executor()
            .advance_clock(Duration::from_millis(600));
        stage.settle();
        stage.cx.debug_bounds(words).is_some()
    };
    assert!(hover(&mut stage, add, "Tip: Add"));
    stage.click(Pane::List, add);
    assert!(!hover(&mut stage, add, "Tip: Add"));
    let paste = if cfg!(target_os = "macos") {
        "Tip: Add a copied link (⌘V)"
    } else {
        "Tip: Add a copied link (Ctrl+V)"
    };
    assert!(hover(&mut stage, add, paste));

    // A title has no space for it.
    stage.update(|player, _, _| {
        player.settings.has_equalizer = false;
        player.settings.has_list = false;
    });
    stage.perform(Act::Shade(Pane::Main));
    assert!(tip(&mut stage, Act::Play, play).is_none());
}

#[gpui::test]
fn the_title_can_be_pulled(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let words = Control::Words;
    let spot = stage.place(Pane::Main, &words);
    stage.down(Pane::Main, spot, |_| {});
    let letter = |stage: &Stage| stage.read(|player| player.letter);
    let start = letter(&stage);
    // A letter has five pixels. It does not move by itself meanwhile.
    stage.drag(Pane::Main, (spot.0 - 11, spot.1));
    stage.tick(3);
    assert_eq!(letter(&stage), start + 2);
    stage.drag(Pane::Main, (spot.0 + 15, spot.1 + 90));
    assert_eq!(letter(&stage), start - 3);
    stage.up();
    stage.tick(1);
    assert_eq!(letter(&stage), start - 2);
    // It goes on from there.
    stage.down(Pane::Main, spot, |_| {});
    stage.drag(Pane::Main, (spot.0 - 5, spot.1));
    assert_eq!(letter(&stage), start - 1);
}

#[gpui::test]
fn the_buttons_with_a_letter_say_what_they_do(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let usual = stage.words();
    for (act, words) in [
        (Act::Large, "Large player"),
        (
            Act::Information(Which::Playing),
            "Open the page of the song",
        ),
        (Act::KeepAbove, desktop::ABOVE[1]),
        (Act::Shuffle, &usual),
    ] {
        let spot = stage.place(Pane::Main, &Control::Button(act));
        stage.down(Pane::Main, spot, |_| {});
        assert_eq!(stage.words(), words);
        stage.drag(Pane::Main, (0, 0));
        stage.up();
        assert_eq!(stage.words(), usual);
    }
}

#[gpui::test]
fn a_menu_gives_the_keyboard_back(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let activate = |cx: &mut VisualTestContext| {
        cx.update(|window, _| window.activate_window());
        cx.run_until_parked();
    };
    let is_active = |cx: &mut VisualTestContext| cx.update(|window, _| window.is_window_active());
    activate(stage.cx);
    stage.keys("alt-f");
    // On a Mac, a click makes the menu the active window.
    let menu = stage.other();
    let item = menu.debug_bounds("Options").unwrap();
    activate(menu);
    assert!(!is_active(menu));
    menu.simulate_click(item.center(), Modifiers::none());
    stage.settle();
    assert!(is_active(stage.cx));
    let kind = stage.read(|player| player.menu.as_ref().map(|menu| menu.kind));
    assert_eq!(kind, Some(Menu::Options));

    // The user can go to another program before the player has it back.
    let menu = stage.other();
    menu.update(|window, _| window.activate_window());
    menu.deactivate_window();
    stage.settle();
    assert_eq!(stage.others().len(), 0);
}

#[gpui::test]
fn a_menu_can_be_too_late(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let place = Bounds::default();
    stage.update(|player, window, cx| {
        player.show_menu(Menu::Main, place, window, cx);
        player.show_menu(Menu::Options, place, window, cx);
    });
    assert_eq!(stage.others().len(), 1);
    assert!(stage.other().debug_bounds("Settings…").is_some());
    assert!(stage.other().debug_bounds("Playback").is_none());
    stage.update(|player, window, cx| {
        player.show_menu(Menu::Main, place, window, cx);
        player.close_menu(cx);
    });
    assert_eq!(stage.others().len(), 0);
    stage.update(|player, window, cx| {
        player.show_menu(Menu::Main, place, window, cx);
        player.menu_opened(9, Err(anyhow::anyhow!("no")), cx);
        assert!(player.menu.is_none());
    });
    assert_eq!(stage.words(), "Cannot open the window: no");
}

#[gpui::test]
fn a_first_menu_has_no_way_back(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let place = Bounds::default();
    stage.update(|player, window, cx| player.show_menu(Menu::Main, place, window, cx));
    assert_eq!(stage.others().len(), 1);
    stage.update(|player, window, cx| player.pick(Act::Back, window, cx));
    assert_eq!(stage.others().len(), 0);
    // The menu bar of a Mac shows what a menu has, which has no way back either.
    for (menu, first) in [
        (Menu::Main, Act::Find(Page::Search)),
        (Menu::Options, Act::CountDown),
        (Menu::Size, Act::Grow(true)),
    ] {
        let items = stage.update(|player, _, cx| player.menu_items(menu, cx));
        assert!(items.len() > 1);
        assert!(!items.iter().any(|item| item.act == Act::Back));
        assert_eq!(items[0].act, first);
    }
}

#[gpui::test]
fn the_menu_of_skins_has_those_on_this_computer(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    write_skin(&stage.fake.path("more skins/Red"));
    stage.keys("alt-s");
    let item = stage.other().debug_bounds("Red").unwrap();
    stage
        .other()
        .simulate_click(item.center(), Modifiers::none());
    stage.settle();
    let skin = stage.read(|player| player.settings.skin.clone());
    assert_eq!(skin, Some(stage.fake.path("more skins/Red")));
}

#[gpui::test]
fn songs_are_chosen_with_the_pointer(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone b c d"), cx);
    stage.click(Pane::List, stage.row(1));
    assert_eq!(
        (stage.list(), stage.state()),
        ("tone b* c d".into(), State::Stopped)
    );
    let with = |modifiers| move |event: &mut MouseDownEvent| event.modifiers = modifiers;
    stage.down(Pane::List, stage.row(3), with(Modifiers::control()));
    stage.up();
    assert_eq!(stage.list(), "tone b* c d*");
    stage.down(Pane::List, stage.row(1), with(Modifiers::shift()));
    stage.up();
    assert_eq!(stage.list(), "tone b* c* d*");
    // Nothing changes until the button goes up, because the songs could be moved.
    stage.down(Pane::List, stage.row(2), |_| {});
    assert_eq!(stage.list(), "tone b* c* d*");
    stage.up();
    assert_eq!(stage.list(), "tone b c* d");
    // Below the last song.
    stage.click(Pane::List, stage.row(4));
    assert_eq!(stage.list(), "tone b c d");
    stage.down(Pane::List, stage.row(0), |event| event.click_count = 2);
    assert_eq!(
        (stage.list(), stage.state()),
        (">tone* b c d".into(), State::Playing)
    );
    stage.up();
    // The middle button does nothing.
    stage.down(Pane::List, stage.row(2), |event| {
        event.button = MouseButton::Middle
    });
    stage.up();
    assert_eq!(stage.list(), ">tone* b c d");
}

#[gpui::test]
fn songs_are_moved_with_the_pointer(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c d e"), cx);
    stage.down(Pane::List, stage.row(1), |_| {});
    stage.drag(Pane::List, stage.row(1));
    assert_eq!(stage.list(), "a b* c d e");
    stage.drag(Pane::List, stage.row(3));
    assert_eq!(stage.list(), "a c d b* e");
    stage.drag(Pane::List, stage.row(2));
    assert_eq!(stage.list(), "a c b* d e");
    // Far outside, it stays at the edge.
    stage.drag(Pane::List, (-50, 900));
    assert_eq!(stage.list(), "a c d e b*");
    stage.drag(Pane::List, (-50, -900));
    assert_eq!(stage.list(), "b* a c d e");
    stage.up();
    assert_eq!(stage.list(), "b* a c d e");
    // Nothing is held any more.
    stage.drag(Pane::List, stage.row(3));
    assert_eq!(stage.list(), "b* a c d e");
    // Selected songs move together.
    stage.keys("ctrl-a");
    stage.down(Pane::List, stage.row(0), |event| {
        event.modifiers = Modifiers::control()
    });
    stage.up();
    stage.down(Pane::List, stage.row(2), |_| {});
    stage.drag(Pane::List, stage.row(1));
    stage.up();
    assert_eq!(stage.list(), "a* c* d* e* b");
}

#[gpui::test]
fn a_song_that_was_moved_is_the_next_one(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone x mono"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.down(Pane::List, stage.row(2), |_| {});
    stage.drag(Pane::List, stage.row(1));
    stage.up();
    assert_eq!(stage.list(), ">tone mono* x");
    stage.listen(3.5);
    assert_eq!(stage.list(), "tone >mono* x");
}

#[gpui::test]
fn the_right_button_opens_menus(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c"), cx);
    let kind = |stage: &Stage| stage.read(|player| player.menu.as_ref().map(|menu| menu.kind));
    let right = |event: &mut MouseDownEvent| event.button = MouseButton::Right;
    stage.down(Pane::List, stage.row(1), right);
    assert_eq!(
        (kind(&stage), stage.list()),
        (Some(Menu::Song), "a b* c".into())
    );
    let place = stage.read(|player| player.menu.as_ref().map(|menu| menu.place));
    let expected = Bounds::new(stage.at(Pane::List, stage.row(1)), size(px(1.), px(1.)));
    assert_eq!(place, Some(expected));
    // The menu is for all selected songs.
    stage.keys("escape ctrl-a");
    stage.down(Pane::List, stage.row(0), right);
    assert_eq!(
        (kind(&stage), stage.list()),
        (Some(Menu::Song), "a* b* c*".into())
    );
    stage.down(Pane::List, stage.row(5), right);
    assert_eq!(kind(&stage), Some(Menu::Main));
    stage.down(Pane::Main, (150, 5), right);
    assert_eq!(kind(&stage), Some(Menu::Main));
    stage.down(Pane::Main, (150, 30), right);
    assert_eq!(kind(&stage), Some(Menu::Now));
}

#[gpui::test]
fn a_button_works_when_the_pointer_leaves_it_there(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let play = stage.place(Pane::Main, &Control::Button(Act::Play));
    stage.down(Pane::Main, play, |_| {});
    assert_eq!(stage.state(), State::Stopped);
    stage.drag(Pane::Main, (150, 30));
    stage.up();
    assert_eq!(stage.state(), State::Stopped);
    stage.down(Pane::Main, play, |_| {});
    stage.drag(Pane::Main, (150, 30));
    stage.drag(Pane::Main, play);
    stage.up();
    assert_eq!(stage.state(), State::Playing);
    // Outside of everything.
    stage.down(Pane::Main, (400, 30), |_| {});
    stage.up();
    assert_eq!(stage.state(), State::Playing);
}

#[gpui::test]
fn two_clicks_on_a_title_shade_a_window(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let twice = |event: &mut MouseDownEvent| event.click_count = 2;
    for shades in [[false, true, false], [false; 3]] {
        stage.down(Pane::Equalizer, (30, 7), twice);
        stage.up();
        assert_eq!(stage.read(|player| player.settings.shades), shades);
    }
}

#[gpui::test]
fn the_playlist_has_drawers(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b"), cx);
    let open = |stage: &Stage| stage.read(|player| player.open);
    let drawer = |stage: &Stage, drawer| stage.place(Pane::List, &Control::Drawer(drawer));
    let select = drawer(&stage, Drawer::Select);
    stage.click(Pane::List, select);
    assert_eq!(open(&stage), Some(Drawer::Select));
    // One of its buttons stays open while it is held.
    let all = stage.place(Pane::List, &Control::Button(Act::SelectAll));
    let others = stage.place(Pane::List, &Control::Button(Act::SelectOthers));
    stage.down(Pane::List, others, |_| {});
    assert_eq!(open(&stage), Some(Drawer::Select));
    stage.up();
    assert_eq!((open(&stage), stage.list()), (None, "a* b*".into()));
    // The last button is where the drawer was opened.
    stage.click(Pane::List, select);
    stage.keys("escape");
    assert_eq!(open(&stage), None);
    stage.click(Pane::List, select);
    stage.click(Pane::List, all);
    assert_eq!((open(&stage), stage.list()), (None, "a* b*".into()));
    // Another button closes it.
    stage.click(Pane::List, select);
    let find = stage.place(Pane::List, &Control::Drawer(Drawer::Files));
    stage.click(Pane::List, find);
    assert_eq!(open(&stage), Some(Drawer::Files));
    let play = stage.place(Pane::Main, &Control::Button(Act::Repeat));
    stage.down(Pane::Main, play, |_| {});
    assert_eq!(open(&stage), None);
    stage.up();
    assert!(stage.read(|player| player.settings.repeats));
    // Even one that does the same as one of its buttons.
    let add = drawer(&stage, Drawer::Add);
    let search = Control::Button(Act::Find(Page::Search));
    for (pane, control) in [
        (Pane::List, Control::Button(Act::Play)),
        (Pane::Main, search),
    ] {
        let button = stage.place(pane, &control);
        stage.click(Pane::List, add);
        stage.down(pane, button, |_| {});
        assert_eq!(open(&stage), None);
        // Somewhere else, where it does nothing.
        stage.drag(pane, (0, 0));
        stage.up();
    }
    // A drawer can open a menu.
    stage.click(Pane::List, drawer(&stage, Drawer::Misc));
    stage.press(Pane::List, Act::Menu(Menu::Sort));
    let kind = stage.read(|player| player.menu.as_ref().map(|menu| menu.kind));
    assert_eq!(kind, Some(Menu::Sort));
}

#[gpui::test]
fn the_playlist_can_be_larger(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c d e f g h i j k l"), cx);
    let extra = |stage: &Stage| {
        stage.read(|player| {
            (
                player.settings.columns,
                player.settings.rows,
                player.first_row,
            )
        })
    };
    stage.perform(Act::Scroll(99));
    assert_eq!(extra(&stage), (0, 2, 4));
    let (x, y) = stage.place(Pane::List, &Control::Resize);
    stage.down(Pane::List, (x, y), |_| {});
    // The pointer has to go more than half of a step.
    stage.drag(Pane::List, (x + 12, y + 14));
    assert_eq!(extra(&stage), (0, 2, 4));
    stage.drag(Pane::List, (x + 60, y + 34));
    assert_eq!(extra(&stage), (2, 3, 2));
    let wide = stage.cx.update(|window, _| window.viewport_size());
    assert_eq!(wide, size(px(325.), px(232. + 203.)));
    stage.drag(Pane::List, (-900, -900));
    assert_eq!(extra(&stage), (0, 0, 2));
    // Another row would be below the edge of the screen.
    stage.drag(Pane::List, (9000, 9000));
    assert_eq!(extra(&stage), (settings::MOST_COLUMNS, 25, 0));
    stage.up();
    stage.drag(Pane::List, (0, 0));
    assert_eq!(extra(&stage).0, settings::MOST_COLUMNS);
}

#[gpui::test]
fn the_wheel_changes_what_is_below_it(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c d e f g h i j k l m"), cx);
    let volume = |stage: &Stage| stage.read(|player| player.settings.volume);
    stage.wheel(Pane::Main, (150, 30), 1.);
    assert_eq!((volume(&stage), stage.words()), (84, "Volume: 84%".into()));
    stage.wheel(Pane::Main, (150, 30), -3.);
    assert_eq!(volume(&stage), 72);
    stage.wheel(Pane::Main, (150, 30), 2.);
    assert_eq!(volume(&stage), 80);
    // A touchpad needs many small movements for one step.
    for (count, expected) in [(19, 80), (1, 76), (39, 72), (1, 68)] {
        (0..count).for_each(|_| stage.wheel(Pane::Main, (150, 30), -0.05));
        assert_eq!(volume(&stage), expected);
    }
    stage.wheel(Pane::Main, (150, 30), 3.);
    stage.wheel(Pane::Main, (150, 30), 0.);
    stage.wheel(Pane::Main, (400, 30), 1.);
    assert_eq!(volume(&stage), 80);
    let first = |stage: &Stage| stage.read(|player| player.first_row);
    stage.wheel(Pane::List, stage.row(2), -1.);
    assert_eq!(first(&stage), 3);
    stage.wheel(Pane::List, stage.row(2), -1.);
    assert_eq!(first(&stage), 5);
    stage.wheel(Pane::List, stage.row(2), 1.);
    assert_eq!(first(&stage), 2);
    stage.wheel(Pane::List, stage.row(2), -2.);
    assert_eq!(first(&stage), 5);
    let bands = |stage: &Stage| stage.read(|player| player.settings.sliders.bands);
    let band = |index| {
        let place = controls::band(index);
        (place.x + 5, place.y + 5)
    };
    stage.wheel(Pane::Equalizer, band(3), 1.);
    assert!((bands(&stage)[2] - 1.).abs() < 0.001);
    stage.wheel(Pane::Equalizer, (150, 25), 1.);
    assert_eq!(volume(&stage), 84);
    // There are no bands in the title.
    stage.press(Pane::Equalizer, Act::Shade(Pane::Equalizer));
    stage.wheel(Pane::Equalizer, (150, 7), -1.);
    assert_eq!(volume(&stage), 80);
}

#[gpui::test]
fn dropped_files_are_opened(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let path = stage.fake.path("list.m3u");
    std::fs::write(&path, "https://youtu.be/abcdefghijk").unwrap();
    let position = stage.at(Pane::Main, (150, 30));
    let paths = ExternalPaths([path].into_iter().collect());
    stage
        .cx
        .simulate_event(FileDropEvent::Entered { position, paths });
    stage.cx.simulate_event(FileDropEvent::Submit { position });
    stage.settle();
    assert_eq!(stage.list(), "abcdefghijk");
}

#[gpui::test]
fn the_keyboard_moves_through_the_playlist(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c d e f g h i j k l"), cx);
    let selected = |stage: &Stage| {
        stage.read(|player| {
            let titles = player.list.selected().map(|entry| entry.song.title.clone());
            (titles.collect::<String>(), player.first_row)
        })
    };
    stage.keys("ctrl-tab ctrl-tab");
    assert_eq!(stage.read(|player| player.active), Pane::List);
    for (keys, expected) in [
        // The first key shows where the keyboard is.
        ("down", ("a", 0)),
        ("down", ("b", 0)),
        ("up", ("a", 0)),
        ("up", ("a", 0)),
        ("pagedown", ("i", 1)),
        ("pagedown", ("l", 4)),
        ("down", ("l", 4)),
        ("pageup", ("d", 3)),
        ("home", ("a", 0)),
        ("end", ("l", 4)),
        ("shift-up", ("kl", 4)),
        ("shift-up", ("jkl", 4)),
        ("shift-down", ("kl", 4)),
        ("up", ("k", 4)),
        ("shift-down", ("kl", 4)),
        ("shift-home", ("abcdefghijk", 0)),
        ("ctrl-i", ("l", 0)),
    ] {
        stage.keys(keys);
        let (titles, first) = selected(&stage);
        assert_eq!((titles.as_str(), first), expected, "{keys}");
    }
    stage.keys("home ctrl-delete");
    assert_eq!(stage.list(), "a*");
    stage.keys("delete down");
    assert_eq!(stage.list(), "");
    // Other keys mean what they always do.
    stage.keys("r");
    assert!(stage.read(|player| player.settings.repeats));
    // In the title there is no list.
    stage.perform(Act::Shade(Pane::List));
    stage.keys("down");
    assert_eq!(stage.read(|player| player.settings.volume), 78);
}

#[gpui::test]
fn the_enter_key_plays_the_selected_song(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.perform(Act::PlaySelected);
    assert_eq!(stage.state(), State::Stopped);
    stage.click(Pane::List, stage.row(1));
    stage.keys("enter");
    assert_eq!(
        (stage.state(), stage.list()),
        (State::Playing, "tone >mono*".into())
    );
}

#[gpui::test]
fn the_keyboard_moves_the_equalizer(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    stage.keys("ctrl-tab");
    let sliders = |stage: &Stage| stage.read(|player| player.settings.sliders);
    stage.keys("` ` 1 0 0 p q q");
    let new = sliders(&stage);
    let near = |value: f32, other: f32| assert!((value - other).abs() < 0.001, "{value} {other}");
    near(new.preamp, 2.);
    near(new.bands[0], -1.);
    near(new.bands[9], 1.);
    assert_eq!(new.bands[1..9], [0.; 8]);
    assert_eq!(stage.words(), "60 Hz: -1.0 dB");
    let settings = |stage: &Stage| stage.read(|player| player.settings.clone());
    stage.keys("n a");
    let new = settings(&stage);
    assert!(!new.is_equalizer_on && new.is_automatic && !new.shuffles);
    stage.keys("s");
    let kind = stage.read(|player| player.menu.as_ref().map(|menu| menu.kind));
    assert_eq!(kind, Some(Menu::Presets));
    stage.keys("escape ctrl-s");
    assert!(stage.others()[0].downcast::<Finder>().is_some());
    // In the main window they mean something else.
    stage.keys("ctrl-tab ctrl-tab s");
    assert_eq!(stage.read(|player| player.active), Pane::Main);
    assert!(settings(&stage).shuffles);
}

#[gpui::test]
fn the_menu_key_opens_the_menu_of_the_window(cx: &TestAppContext) {
    let songs = Settings {
        has_milkdrop: true,
        ..settings("tone")
    };
    let mut stage = Stage::new(&songs, cx);
    for menu in [
        Menu::Main,
        Menu::Presets,
        Menu::Song,
        Menu::Milkdrop,
        Menu::Main,
    ] {
        for key in ["menu", "shift-f10"] {
            stage.keys(key);
            let kind = stage.read(|player| player.menu.as_ref().map(|menu| menu.kind));
            assert_eq!(kind, Some(menu), "{key}");
            stage.keys("escape");
        }
        stage.keys("ctrl-tab");
    }
}

#[gpui::test]
fn the_keyboard_can_pull_the_corners(cx: &TestAppContext) {
    let songs = Settings {
        has_milkdrop: true,
        panel: Some((1, 1)),
        ..settings("tone")
    };
    let mut stage = Stage::new(&songs, cx);
    let steps = |stage: &Stage| {
        let list = |player: &Player| (player.settings.columns, player.settings.rows);
        stage.read(|player| (list(player), player.settings.panel.unwrap()))
    };
    let start = ((0, 2), (1, 1));
    // The others have one size.
    stage.keys("ctrl-shift-right ctrl-tab ctrl-shift-down");
    assert_eq!(steps(&stage), start);
    stage.keys("ctrl-tab ctrl-shift-right ctrl-shift-down ctrl-shift-down");
    assert_eq!(steps(&stage), ((1, 4), (1, 1)));
    let window = stage.cx.update(|window, _| window.viewport_size());
    assert_eq!(window.height, px(464.));
    stage.keys("ctrl-shift-left ctrl-shift-left ctrl-shift-up");
    assert_eq!(steps(&stage), ((0, 3), (1, 1)));
    stage.keys("ctrl-tab ctrl-shift-left ctrl-shift-down");
    assert_eq!(steps(&stage), ((0, 3), (0, 2)));
    // Nobody sees how long a playlist is that shows only its title.
    stage.keys("ctrl-tab ctrl-tab ctrl-tab ctrl-w ctrl-shift-down ctrl-w");
    assert_eq!(steps(&stage), ((0, 3), (0, 2)));
    // A letter with the same keys means something else.
    stage.keys("ctrl-shift-k");
    assert!(!stage.read(|player| player.settings.has_milkdrop));
}

/// The desktop can move the player to another screen while nobody uses it.
#[gpui::test]
fn the_player_fits_on_the_screen_that_it_comes_to(cx: &TestAppContext) {
    let songs = Settings {
        size: Some(250),
        ..settings("a")
    };
    let mut stage = Stage::new(&songs, cx);
    let small = size(px(1366.), px(768.));
    stage.update(|player, window, cx| {
        assert_eq!(player.settings.size(), 250);
        // As if the last screen had been this one.
        player.settings.screen = Some(small);
        player.perform(Act::Shuffle, window, cx);
        assert_eq!(player.settings.size(), 250);
        player.settings.screen = Some(small);
        player.fit(window);
    });
    let height = |stage: &mut Stage| stage.cx.update(|window, _| window.viewport_size().height);
    assert_eq!(height(&mut stage), px(711.));
    stage.cx.deactivate_window();
    assert_eq!(height(&mut stage), px(711.));
    stage.cx.update(|window, _| window.activate_window());
    stage.tick(3);
    assert_eq!(height(&mut stage), px(1015.));

    // It comes from a larger screen. It is not too large for this one until someone uses it.
    let move_from = |stage: &mut Stage, screen, chosen| {
        stage.update(|player, window, _| {
            player.settings.screen = Some(screen);
            player.settings.size = Some(chosen);
            player.fit(window);
        });
        let size = controls::whole;
        let size = stage.read(|player| size(&player.settings));
        stage.cx.simulate_resize(size);
        stage.settle();
        // The desktop can still be at it.
        assert_eq!(height(stage), size.height);
        stage.tick(2);
        height(stage)
    };
    let large = size(px(3840.), px(2160.));
    assert_eq!(move_from(&mut stage, large, 400), px(1015.));
    assert_eq!(stage.read(|player| player.settings.size), Some(400));
    // It could reach the screen from before again if it got larger now.
    assert_eq!(move_from(&mut stage, small, 250), px(711.));
    assert_eq!(stage.read(|player| player.settings.screen), Some(small));
    stage.perform(Act::Shuffle);
    assert_eq!(height(&mut stage), px(1015.));
    assert_eq!(move_from(&mut stage, small, 100), px(406.));
}

/// Nobody used the player on this screen yet, so it still has less place than there is.
fn with_little_place(stage: &mut Stage, change: impl FnOnce(&mut Settings)) -> Size<Pixels> {
    stage.update(|player, window, _| {
        player.settings.place = Some(size(px(1366.), px(768.)));
        change(&mut player.settings);
        player.fit(window);
        player.size
    })
}

#[gpui::test]
fn a_menu_waits_with_a_larger_player(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let small = with_little_place(&mut stage, |settings| settings.size = Some(250));
    stage.update(|player, window, cx| {
        assert!(!player.settings.has_place_for(250));
        player.settings.hold();
        player.show_menu(Menu::Size, Bounds::default(), window, cx);
        // What someone sees is still what they click on.
        assert_eq!(controls::whole(&player.settings), small);
        let menu = player.menu.as_ref().unwrap();
        let mut items = menu.items.iter();
        let item = items.find(|item| item.act == Act::Size(250)).unwrap();
        assert_eq!((item.hint.as_ref(), item.is_on), ("", Some(true)));
    });
    stage.pick("250%");
    assert_eq!(stage.read(|player| player.settings.size()), 250);
    assert_eq!(stage.words(), "Size: 250%");
}

#[gpui::test]
fn a_corner_uses_the_whole_screen(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let shown = |stage: &Stage| {
        stage.read(|player| (player.settings.layout().list.1, player.settings.rows))
    };
    let little = |stage: &mut Stage| {
        with_little_place(stage, |settings| {
            (settings.size, settings.rows) = (Some(100), 20);
        });
        assert!(shown(stage).0 < 20);
    };
    little(&mut stage);
    stage.update(|player, _, _| player.active = Pane::List);
    stage.keys("ctrl-shift-down");
    assert_eq!(shown(&stage), (21, 21));
    little(&mut stage);
    let corner = stage.place(Pane::List, &Control::Resize);
    // The corner goes away from the pointer, which only has to move one step.
    let pointer = stage.at(Pane::List, corner) + point(px(0.), px(controls::STEP.1 as f32));
    stage.down(Pane::List, corner, |_| {});
    assert_eq!(shown(&stage), (20, 20));
    let none = Modifiers::none();
    stage
        .cx
        .simulate_mouse_move(pointer, MouseButton::Left, none);
    assert_eq!(shown(&stage), (21, 21));
    // A size in another scale begins at the pointer too.
    stage.up();
    with_little_place(&mut stage, |settings| {
        settings.size = Some(250);
        (settings.columns, settings.rows) = (1, 0);
    });
    assert_eq!(stage.read(|player| player.settings.size()), 200);
    let corner = stage.place(Pane::List, &Control::Resize);
    let pointer = stage.at(Pane::List, corner);
    stage.down(Pane::List, corner, |_| {});
    assert_eq!(stage.read(|player| player.settings.size()), 250);
    stage
        .cx
        .simulate_mouse_move(pointer, MouseButton::Left, none);
    let steps = stage.read(|player| (player.settings.columns, player.settings.rows));
    assert_eq!(steps, (1, 0));
}

/// All on the way does not count, only where the pointer ends.
#[gpui::test]
fn a_corner_that_comes_back_changes_nothing(cx: &TestAppContext) {
    let songs = Settings {
        rows: 60,
        ..settings("a")
    };
    let mut stage = Stage::new(&songs, cx);
    let rows = |stage: &Stage| {
        stage.read(|player| (player.settings.layout().list.1, player.settings.rows))
    };
    let before = rows(&stage);
    assert!(before.0 < 60);
    let (x, y) = stage.place(Pane::List, &Control::Resize);
    stage.down(Pane::List, (x, y), |_| {});
    stage.drag(Pane::List, (x, y - controls::STEP.1));
    assert_eq!(rows(&stage), (before.0 - 1, before.0 - 1));
    stage.drag(Pane::List, (x, y));
    stage.up();
    assert_eq!(rows(&stage), before);
}

/// The wheel makes the music louder meanwhile, as a click does.
#[gpui::test]
fn the_wheel_can_turn_while_someone_pulls_a_corner(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.perform(Act::Show(Pane::Milkdrop));
    let steps = |stage: &Stage| {
        let settings = |player: &Player| (player.settings.layout().panel, player.settings.panel);
        stage.read(settings)
    };
    let (columns, rows) = steps(&stage).0;
    assert_eq!(steps(&stage), ((columns, rows), None));
    let (x, y) = stage.place(Pane::Milkdrop, &Control::Resize);
    for (right, down) in [(-3, 0), (-3, -2), (2, 0), (0, 0)] {
        let expected = (columns + right, rows + down);
        let expected = (expected, ((right, down) != (0, 0)).then_some(expected));
        stage.down(Pane::Milkdrop, (x, y), |_| {});
        let end = (x + right * controls::STEP.0, y + down * controls::STEP.1);
        stage.drag(Pane::Milkdrop, (x - 2 * controls::STEP.0, y));
        stage.wheel(Pane::Milkdrop, (50, 50), 1.);
        stage.drag(Pane::Milkdrop, end);
        stage.wheel(Pane::Milkdrop, (50, 50), 1.);
        stage.drag(Pane::Milkdrop, (end.0 + 1, end.1));
        assert_eq!(steps(&stage), expected);
        stage.up();
        wait(&mut stage);
        assert_eq!(steps(&stage), expected);
        stage.update(|player, window, _| {
            player.settings.panel = None;
            player.fit(window);
        });
        stage.settle();
    }
}

/// Nobody has to move or change the window for that.
#[gpui::test]
fn a_screen_can_change_below_the_player(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let screen = size(px(3840.), px(2160.));
    let before = stage.update(|player, window, _| {
        player.settings.screen = Some(screen);
        player.settings.size = Some(400);
        player.fit(window);
        player.size
    });
    // Nobody moves it or comes back to it.
    stage.update(|player, _, _| {
        player.move_ends = Task::ready(Ok(()));
        player.wakes = Task::ready(Ok(()));
    });
    stage.tick(3);
    assert_eq!(stage.read(|player| player.size), before);
    let id = stage
        .cx
        .update(|window, cx| window.display(cx).unwrap().id());
    let rate = Some(Duration::from_millis(8));
    stage.cx.simulate_display_refresh_interval_change(id, rate);
    stage.tick(2);
    assert_eq!(stage.read(|player| player.settings.size()), 250);
    assert!(stage.read(|player| player.size.height) < before.height);
}

/// On a small screen, nobody sees whether the wish or the screen is smaller.
#[gpui::test]
fn a_size_that_does_not_change_is_no_wish(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let wish = |stage: &Stage| {
        let sizes = |player: &Player| (player.settings.size(), player.settings.size);
        (stage.read(sizes), stage.words())
    };
    with_little_place(&mut stage, |settings| {
        (settings.rows, settings.size) = (60, None);
    });
    stage.keys("ctrl-+");
    let words = "Size: 100%, the largest for this screen".to_owned();
    assert_eq!(wish(&stage), ((100, Some(200)), words));
    stage.update(|player, _, _| player.settings.size = Some(400));
    stage.keys("ctrl--");
    assert_eq!(wish(&stage), ((100, Some(400)), "Size: 100%".into()));
}

/// One step is one step, also when a longer playlist or another screen made the player smaller.
#[gpui::test]
fn sizes_change_from_what_someone_sees(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let sizes = |stage: &Stage| {
        let sizes = |player: &Player| (player.settings.size(), player.settings.size);
        stage.read(sizes)
    };
    stage.update(|player, _, _| {
        player.settings.size = None;
        player.settings.most = Some(100);
    });
    stage.keys("ctrl-+");
    assert_eq!(sizes(&stage), (125, Some(125)));
    for (keys, expected) in [
        ("ctrl-+", 200),
        ("ctrl--", 150),
        ("ctrl-d", 100),
        ("ctrl-0", 100),
    ] {
        with_little_place(&mut stage, |settings| settings.set_size(250));
        assert_eq!(sizes(&stage), (175, Some(250)));
        stage.keys(keys);
        assert_eq!(sizes(&stage), (expected, Some(expected)), "{keys}");
    }
    // The smallest one that someone sees stays, although there is place for more.
    for (keys, expected) in [("ctrl--", 100), ("ctrl-d", 250)] {
        with_little_place(&mut stage, |settings| {
            settings.set_size(250);
            settings.place = Some(size(px(600.), px(500.)));
        });
        assert_eq!(sizes(&stage), (100, Some(250)));
        stage.keys(keys);
        assert_eq!(sizes(&stage), (expected, Some(expected)), "{keys}");
    }
}

/// The player waits with the size that a click made possible. A key does not make it wait.
#[gpui::test]
fn sizes_change_from_what_someone_sees_after_a_click(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    for (keys, expected) in [("ctrl--", 200), ("ctrl-+", 300)] {
        stage.update(|player, window, cx| {
            player.settings.has_list = true;
            player.perform(Act::Size(400), window, cx);
        });
        assert_eq!(size_of(&stage), 250);
        stage.press(Pane::Main, Act::Show(Pane::List));
        assert_eq!(size_of(&stage), 250);
        stage.keys(keys);
        assert_eq!(size_of(&stage), expected, "{keys}");
    }
}

/// The size after a click that nobody has seen yet.
#[gpui::test]
fn only_a_smaller_size_is_said(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let words = |stage: &Stage| {
        stage.read(|player| player.message.as_ref().map(|message| message.words.clone()))
    };
    stage.perform(Act::Size(400));
    assert_eq!(size_of(&stage), 250);
    stage.press(Pane::Main, Act::Show(Pane::Equalizer));
    stage.update(|player, _, _| player.message = None);
    stage.keys("alt-g");
    assert_eq!((size_of(&stage), words(&stage)), (250, None));
    // Someone has seen the larger one now.
    stage.press(Pane::Main, Act::Show(Pane::Equalizer));
    wait(&mut stage);
    assert_eq!((size_of(&stage), words(&stage)), (300, None));
    stage.keys("alt-g");
    let expected = "Size: 250%, the largest for this screen";
    assert_eq!(words(&stage).unwrap(), expected);
    // Another screen makes it smaller, and not the key.
    stage.update(|player, _, _| {
        player.message = None;
        player.settings.screen = Some(size(px(9000.), px(9000.)));
    });
    assert_eq!(size_of(&stage), 400);
    stage.keys("alt-g");
    assert_eq!((size_of(&stage), words(&stage)), (300, None));
}

/// The player is in front again after a small screen, and there is place for its size now.
fn come_back(stage: &mut Stage) {
    stage.cx.deactivate_window();
    with_little_place(stage, |settings| settings.size = Some(250));
    stage.cx.update(|window, _| window.activate_window());
    stage.settle();
    assert_eq!(size_of(stage), 175);
}

fn size_of(stage: &Stage) -> u16 {
    stage.read(|player| player.settings.size())
}

/// Longer than the player waits before its size changes.
fn wait(stage: &mut Stage) {
    stage.cx.executor().advance_clock(PAUSE);
    stage.settle();
}

/// The click that brings the player to the front is for what was there.
#[gpui::test]
fn the_first_click_goes_where_it_points(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono x"), cx);
    // Also the second one of a slow double click. Some desktops wait half a second for it.
    let almost = Duration::from_millis(500);
    come_back(&mut stage);
    let row = stage.row(2);
    stage.cx.executor().advance_clock(almost);
    stage.click(Pane::List, row);
    stage.cx.executor().advance_clock(almost);
    stage.settle();
    assert_eq!(size_of(&stage), 175);
    stage.down(Pane::List, row, |event| event.click_count = 2);
    stage.up();
    assert_eq!(stage.read(|player| player.list.current()), Some(2));
    assert_eq!(size_of(&stage), 175);
    wait(&mut stage);
    assert_eq!(size_of(&stage), 250);
    // Someone can click fast on a button, and turn the wheel.
    stage.update(|player, _, _| player.play(1));
    come_back(&mut stage);
    let next = stage.place(Pane::Main, &Control::Button(Act::Next));
    for (count, row) in [(1, 1), (2, 2)] {
        stage.down(Pane::Main, next, |event| event.click_count = count);
        stage.up();
        assert_eq!(stage.read(|player| player.list.current()), Some(row));
        assert_eq!(size_of(&stage), 175);
        stage.cx.executor().advance_clock(almost);
    }
    let row = stage.row(1);
    for (pane, spot) in [(Pane::Main, next), (Pane::List, row), (Pane::List, row)] {
        stage.wheel(pane, spot, -1.);
        stage.cx.executor().advance_clock(almost);
        stage.settle();
        assert_eq!(size_of(&stage), 175);
    }
    wait(&mut stage);
    assert_eq!(size_of(&stage), 250);
    // The wheel does not need a click before it.
    with_little_place(&mut stage, |_| {});
    assert_eq!(size_of(&stage), 175);
    stage.wheel(Pane::Main, next, -1.);
    assert_eq!(size_of(&stage), 175);
    wait(&mut stage);
    assert_eq!(size_of(&stage), 250);
    // One window less makes place for a larger size.
    stage.perform(Act::Size(400));
    for (pane, act) in [
        (Pane::Main, Act::Show(Pane::List)),
        (Pane::List, Act::Shade(Pane::List)),
    ] {
        for _ in 0..3 {
            stage.press(pane, act.clone());
            assert_eq!(size_of(&stage), 250, "{act:?}");
        }
        wait(&mut stage);
        assert_eq!(size_of(&stage), 400, "{act:?}");
        stage.perform(act);
    }
    let title = stage.at(Pane::List, (100, 5));
    stage.update(|player, window, cx| {
        let event = MouseDownEvent {
            position: title,
            click_count: 2,
            ..MouseDownEvent::default()
        };
        player.press(&event, window, cx);
    });
    assert_eq!(size_of(&stage), 250);
    stage.perform(Act::Shade(Pane::List));
    // One window more needs more place, and there is more than the player knew.
    with_little_place(&mut stage, |settings| {
        settings.set_size(250);
        settings.has_list = false;
    });
    assert_eq!(size_of(&stage), 250);
    stage.press(Pane::Main, Act::Show(Pane::List));
    assert_eq!(size_of(&stage), 250);
    // The size is about the place that there is now.
    with_little_place(&mut stage, |settings| {
        settings.size = Some(ORIGINAL);
        settings.larger = 250;
    });
    stage.press(Pane::Main, Act::Large);
    assert_eq!(size_of(&stage), 250);
    assert_eq!(stage.words(), "Size: 250%");
    // Each press starts the wait again, also where nothing is held.
    come_back(&mut stage);
    let button = Control::Button(Act::Menu(Menu::Options));
    let button = stage.place(Pane::Main, &button);
    stage.click(Pane::Main, button);
    stage.cx.executor().advance_clock(almost);
    stage.down(Pane::Main, button, |_| {});
    assert!(stage.read(|player| player.menu.is_none()));
    stage.cx.executor().advance_clock(almost);
    stage.settle();
    assert_eq!(size_of(&stage), 175);
}

/// The playlist can also be shorter than someone chose, and MilkDrop narrower.
#[gpui::test]
fn a_click_does_not_make_a_window_longer(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b"), cx);
    let steps = |stage: &Stage| {
        let layout = stage.read(|player| player.settings.layout());
        (layout.size, layout.list, layout.panel)
    };
    let few = |stage: &mut Stage| {
        with_little_place(stage, |settings| {
            settings.set_size(ORIGINAL);
            (settings.columns, settings.rows) = (30, 30);
            settings.panel = Some((40, 30));
            settings.show_milkdrop();
        });
        steps(stage)
    };
    let before = few(&mut stage);
    assert!(before.1.1 < 30 && before.2.0 < 40, "{before:?}");
    for _ in 0..3 {
        stage.press(Pane::Main, Act::Next);
        assert_eq!(steps(&stage), before);
    }
    wait(&mut stage);
    let after = steps(&stage);
    assert!(
        after.1.1 > before.1.1 && after.2.0 > before.2.0,
        "{after:?}"
    );
    // Someone who uses the keyboard does not need the pointer.
    few(&mut stage);
    stage.press(Pane::Main, Act::Next);
    assert_eq!(steps(&stage), before);
    stage.perform(Act::Next);
    assert_eq!(steps(&stage), after);
}

/// Another window can change the player at any time.
#[gpui::test]
fn a_click_is_over_when_someone_has_left(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.perform(Act::Size(400));
    assert_eq!(size_of(&stage), 250);
    stage.press(Pane::Main, Act::Next);
    stage.cx.deactivate_window();
    stage.perform(Act::Show(Pane::List));
    assert_eq!(size_of(&stage), 400);
}

/// Without a click it takes a moment, and not when someone has left again.
#[gpui::test]
fn the_player_gets_its_size_back(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    for (leaves, expected) in [(true, 175), (false, 250)] {
        come_back(&mut stage);
        if leaves {
            stage.cx.deactivate_window();
        }
        wait(&mut stage);
        assert_eq!(size_of(&stage), expected);
    }
}

/// Nothing changes below the pointer while someone does something with it. Later it does.
#[gpui::test]
fn the_player_waits_until_nobody_holds_it(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let volume = Control::Slider(Slider::Volume);
    for (pane, control) in [(Pane::Main, volume), (Pane::Main, Control::Words)] {
        come_back(&mut stage);
        let place = stage.place(pane, &control);
        stage.down(pane, place, |_| {});
        for _ in 0..3 {
            wait(&mut stage);
        }
        assert_eq!(size_of(&stage), 175, "{control:?}");
        stage.up();
        assert_eq!(size_of(&stage), 175, "{control:?}");
        wait(&mut stage);
        assert_eq!(size_of(&stage), 250, "{control:?}");
    }
    // The desktop moves the window, and does not tell when it is done. Later, the pointer moves
    // without its button.
    let move_on: fn(&mut Stage) = |stage| {
        let position = stage.at(Pane::Main, (100, 20));
        let modifiers = Modifiers::none();
        stage.cx.simulate_mouse_move(position, None, modifiers);
        stage.settle();
    };
    for end in [move_on, Stage::up] {
        come_back(&mut stage);
        let title = MouseDownEvent {
            position: stage.at(Pane::Main, (100, 5)),
            ..MouseDownEvent::default()
        };
        stage.update(|player, window, cx| {
            let press = AssertUnwindSafe(|| player.press(&title, window, cx));
            // The desktop of the tests cannot do that.
            assert!(catch_unwind(press).is_err());
            // A Mac says only now that the player is in front.
            player.wake(window, cx);
        });
        stage.drag(Pane::Main, (100, 20));
        for _ in 0..3 {
            wait(&mut stage);
        }
        assert_eq!(size_of(&stage), 175);
        // The wait starts again then.
        stage.cx.executor().advance_clock(PAUSE / 2);
        end(&mut stage);
        stage.cx.executor().advance_clock(PAUSE * 3 / 4);
        stage.settle();
        assert_eq!(size_of(&stage), 175);
        wait(&mut stage);
        assert_eq!(size_of(&stage), 250);
    }
    // The pointer passes by later, while someone uses another program.
    come_back(&mut stage);
    stage.update(|player, _, _| player.is_dragged = true);
    stage.cx.deactivate_window();
    move_on(&mut stage);
    assert!(!stage.read(|player| player.is_dragged));
    wait(&mut stage);
    assert_eq!(size_of(&stage), 175);
    // Menus and drawers are open for longer than that.
    let menu: fn(&mut Stage) = |stage| {
        stage.down(Pane::Main, (100, 5), |event| {
            event.button = MouseButton::Right;
        });
        assert!(stage.read(|player| player.menu.is_some()));
    };
    let drawer: fn(&mut Stage) = |stage| {
        let place = stage.place(Pane::List, &Control::Drawer(Drawer::Add));
        stage.click(Pane::List, place);
        assert!(stage.read(|player| player.open.is_some()));
    };
    for open in [menu, drawer] {
        come_back(&mut stage);
        open(&mut stage);
        for _ in 0..3 {
            wait(&mut stage);
        }
        assert_eq!(size_of(&stage), 175);
        stage.update(|player, _, cx| {
            player.close_menu(cx);
            player.open = None;
        });
        wait(&mut stage);
        assert_eq!(size_of(&stage), 250);
    }
}

/// On a Mac, the player moves up when it is over the edge. Its corner would go away from the
/// pointer then, and pull itself.
#[gpui::test]
fn the_player_does_not_move_while_its_corner_is_pulled(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let has_grown = |stage: &Stage| stage.read(|player| player.has_grown);
    let grow = |stage: &mut Stage, more: f32| {
        let now = stage.cx.update(|window, _| window.viewport_size());
        stage
            .cx
            .simulate_resize(size(now.width, now.height + px(more)));
    };
    grow(&mut stage, 10.);
    assert!(!has_grown(&stage));
    let (x, y) = stage.place(Pane::List, &Control::Resize);
    stage.down(Pane::List, (x, y), |_| {});
    grow(&mut stage, -10.);
    assert!(!has_grown(&stage));
    grow(&mut stage, 10.);
    assert!(has_grown(&stage));
    stage.up();
    assert!(!has_grown(&stage));
    // Everything else that someone holds is no reason to wait.
    let place = stage.place(Pane::Main, &Control::Button(Act::Shuffle));
    stage.down(Pane::Main, place, |_| {});
    grow(&mut stage, 10.);
    assert!(!has_grown(&stage));
}

/// A screen can also be only shorter or only narrower than the last one.
#[gpui::test]
fn the_player_fits_on_a_screen_with_another_shape(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let shapes: [(_, fn(&mut Settings)); 2] = [
        (size(px(1920.), px(3000.)), |settings| settings.rows = 50),
        (size(px(5000.), px(1080.)), |settings| {
            settings.rows = 0;
            settings.has_milkdrop = true;
            settings.panel = Some((60, 0));
        }),
    ];
    for (screen, change) in shapes {
        let before = stage.update(|player, window, _| {
            player.settings.use_screen(Some(screen));
            change(&mut player.settings);
            player.fit(window);
            player.size
        });
        // The desktop makes it so large, and then smaller again.
        stage.tick(2);
        let now = stage.cx.update(|window, _| window.viewport_size());
        let is_short = screen.height > screen.width;
        assert_eq!(now.height < before.height, is_short, "{before:?} {now:?}");
        assert_eq!(now.width < before.width, !is_short, "{before:?} {now:?}");
        assert!(now.width <= px(1920.) && now.height <= px(1080.));
    }
}

/// A screen with a bar at the top, which no window covers.
#[derive(Debug)]
struct Screen(Bounds<Pixels>);

impl PlatformDisplay for Screen {
    fn id(&self) -> DisplayId {
        DisplayId::new(1)
    }

    fn uuid(&self) -> anyhow::Result<uuid::Uuid> {
        anyhow::bail!("nobody asks")
    }

    fn bounds(&self) -> Bounds<Pixels> {
        let bar = px(30.);
        let Bounds { origin, size } = self.0;
        let first = point(origin.x, origin.y - bar);
        Bounds::new(first, gpui::size(size.width, size.height + bar))
    }

    fn refresh_interval(&self) -> Option<Duration> {
        None
    }

    fn visible_bounds(&self) -> Bounds<Pixels> {
        self.0
    }
}

#[test]
fn wayland_rounds_the_scale_of_a_screen_up() {
    let screen = Bounds::new(point(px(960.), px(0.)), size(px(960.), px(540.)));
    let large = Bounds::new(point(px(1536.), px(0.)), size(px(1536.), px(864.)));
    for (scale, desktop, expected) in [
        (1.25, "Wayland", large),
        (1., "Wayland", screen),
        (2., "Wayland", screen),
        (1.25, "X11", screen),
        (1.25, "", screen),
    ] {
        assert_eq!(
            free(&Screen(screen), scale, desktop),
            expected,
            "{scale} {desktop}"
        );
    }
}

#[test]
fn keys_are_those_of_winamp() {
    let find = |pane, key: &'static str| {
        let name = key_name(&Keystroke::parse(key).unwrap());
        act_in(pane, &name).or_else(|| act(&name, pane))
    };
    for (key, expected) in [
        ("z", Act::Previous),
        ("4", Act::Previous),
        ("x", Act::Play),
        ("5", Act::Play),
        ("c", Act::Pause),
        ("v", Act::Stop),
        ("shift-v", Act::FadeOut),
        ("ctrl-shift-v", Act::StopAfter),
        ("b", Act::Next),
        ("6", Act::Next),
        ("left", Act::Skip(-5)),
        ("7", Act::Skip(-5)),
        ("right", Act::Skip(5)),
        ("9", Act::Skip(5)),
        ("ctrl-z", Act::First),
        ("1", Act::Songs(-10)),
        ("3", Act::Songs(10)),
        ("up", Act::Louder(2)),
        ("8", Act::Louder(2)),
        ("down", Act::Louder(-2)),
        ("2", Act::Louder(-2)),
        ("s", Act::Shuffle),
        ("r", Act::Repeat),
        ("l", Act::Find(Page::Search)),
        ("0", Act::Find(Page::Search)),
        ("ctrl-l", Act::Find(Page::Search)),
        ("shift-l", Act::Find(Page::Library)),
        ("j", Act::Find(Page::Jump)),
        ("ctrl-j", Act::Find(Page::Time)),
        ("alt-e", Act::Show(Pane::List)),
        ("alt-g", Act::Show(Pane::Equalizer)),
        ("alt-m", Act::Minimize),
        ("alt-3", Act::Information(Which::Playing)),
        ("ctrl-d", Act::Large),
        ("ctrl-+", Act::Grow(true)),
        ("ctrl-=", Act::Grow(true)),
        ("ctrl-shift-+", Act::Grow(true)),
        ("ctrl-shift-=", Act::Grow(true)),
        ("ctrl--", Act::Grow(false)),
        ("ctrl-0", Act::Size(ORIGINAL)),
        ("ctrl-w", Act::Shade(Pane::Main)),
        ("ctrl-t", Act::CountDown),
        ("ctrl-shift-k", Act::Show(Pane::Milkdrop)),
        ("ctrl-p", Act::Preferences),
        ("ctrl-f1", Act::About),
        ("ctrl-v", Act::Paste),
        ("ctrl-q", Act::Quit),
        ("ctrl-a", Act::SelectAll),
        ("ctrl-i", Act::SelectOthers),
        ("ctrl-n", Act::Clear),
        ("ctrl-c", Act::CopyLinks),
        ("ctrl-o", Act::OpenList),
        ("ctrl-s", Act::SaveList),
        ("ctrl-r", Act::Sort(Order::Reverse)),
        ("ctrl-shift-r", Act::Sort(Order::Random)),
        ("ctrl-shift-1", Act::Sort(Order::Title)),
        ("ctrl-shift-2", Act::Sort(Order::Artist)),
        ("ctrl-shift-3", Act::Sort(Order::Length)),
        // Real keyboards say what is written on the keys together with Shift.
        ("ctrl-!", Act::Sort(Order::Title)),
        ("ctrl-@", Act::Sort(Order::Artist)),
        ("ctrl-\"", Act::Sort(Order::Artist)),
        ("ctrl-#", Act::Sort(Order::Length)),
        ("ctrl-·", Act::Sort(Order::Length)),
        ("alt-up", Act::Shift(false)),
        ("alt-down", Act::Shift(true)),
    ] {
        assert_eq!(find(Pane::Main, key), Some(expected), "{key}");
    }
    for key in ["k", "enter", "delete", "n"] {
        assert_eq!(find(Pane::Main, key), None, "{key}");
    }
    // This is Command on a Mac.
    let expected = cfg!(target_os = "macos").then_some(Act::Sort(Order::Reverse));
    assert_eq!(find(Pane::Main, "super-r"), expected);
    for (pane, key, expected) in [
        (Pane::List, "enter", Act::PlaySelected),
        (Pane::List, "delete", Act::RemoveSelected),
        (Pane::List, "ctrl-delete", Act::Crop),
        (Pane::List, "ctrl-w", Act::Shade(Pane::List)),
        (Pane::Equalizer, "n", Act::EqualizerOn),
        (Pane::Equalizer, "a", Act::Automatic),
        (Pane::Equalizer, "ctrl-s", Act::Find(Page::Preset)),
    ] {
        assert_eq!(find(pane, key), Some(expected), "{key}");
    }
}

#[gpui::test]
fn every_control_can_be_used_without_a_pointer(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    // The first control is the menu of options.
    stage.keys("tab enter");
    let kind = |stage: &Stage| stage.read(|player| player.menu.as_ref().map(|menu| menu.kind));
    assert_eq!(kind(&stage), Some(Menu::Options));
    stage.keys("escape");
    assert_eq!(kind(&stage), None);
    // Nine controls later comes the button of the equalizer.
    let tabs = |stage: &mut Stage, count: usize| (0..count).for_each(|_| stage.keys("tab"));
    tabs(&mut stage, 9);
    assert!(stage.read(|player| player.settings.has_list));
    stage.keys("enter");
    let shown = |stage: &Stage| {
        stage.read(|player| (player.settings.has_equalizer, player.settings.has_list))
    };
    assert_eq!(shown(&stage), (false, true));
    stage.keys("shift-tab right");
    assert_eq!(stage.words(), "Balance: 10% right");
    stage.keys("left left down up up");
    assert_eq!(stage.words(), "Balance: center");
    // Other keys mean what they always do.
    stage.keys("r");
    assert!(stage.read(|player| player.settings.repeats));

    // The first drawer of the playlist.
    let first = "Add";
    let place = stage.cx.debug_bounds(first).unwrap();
    assert_eq!(place.origin, point(px(14.), px(116. + 144.)));
    // The pointer gives the keyboard back to the player.
    stage.click(Pane::Main, (400, 30));
    stage.keys("tab");
    let drawers = stage.read(|player| {
        let main = controls(Pane::Main, &player.settings, None);
        let names = main
            .iter()
            .filter_map(|placed| controls::describe(&placed.0, Pane::Main, &player.settings));
        names.count()
    });
    tabs(&mut stage, drawers);
    stage.keys("enter");
    assert_eq!(stage.read(|player| player.open), Some(Drawer::Add));
    stage.keys("enter");
    assert_eq!(stage.read(|player| player.open), None);
}

impl Stage {
    /// Moves the keyboard to a control.
    fn focus_on(&mut self, pane: Pane, control: &Control) {
        for _ in 0..150 {
            self.keys("tab");
            let player = self.player.clone();
            let is_there = |window: &mut Window, cx: &mut gpui::App| {
                let focused = player.read(cx).focused(window);
                focused.is_some_and(|key| key.pane == pane && key.control == *control)
            };
            if self.cx.update(is_there) {
                return;
            }
        }
        panic!("Tab does not get to {control:?}");
    }
}

#[gpui::test]
fn the_keyboard_stays_where_it_is_when_buttons_appear(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c"), cx);
    for _ in 0..2 {
        // Twice opens the drawer and closes it again, and presses nothing in it.
        stage.focus_on(Pane::List, &Control::Drawer(Drawer::Remove));
        stage.keys("enter enter");
        assert_eq!(stage.read(|player| player.open), None);
        assert_eq!(stage.list(), "a b c");
    }
    stage.keys("enter");
    stage.focus_on(Pane::List, &Control::Button(Act::Clear));
    stage.keys("enter");
    assert_eq!(
        (stage.list(), stage.read(|player| player.open)),
        ("".into(), None)
    );
    // Its button is gone, and the one that showed it has the keyboard again.
    stage.keys("enter");
    assert_eq!(stage.read(|player| player.open), Some(Drawer::Remove));
    stage.focus_on(Pane::List, &Control::Button(Act::Clear));
    stage.keys("escape enter");
    assert_eq!(stage.read(|player| player.open), Some(Drawer::Remove));
    // Elsewhere, the drawer closes and the keyboard stays.
    stage.focus_on(Pane::Main, &Control::Button(Act::Repeat));
    stage.keys("enter enter enter");
    assert!(stage.read(|player| player.settings.repeats && player.open.is_none()));
}

#[gpui::test]
fn the_keyboard_is_not_lost_with_a_control(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.focus_on(
        Pane::Equalizer,
        &Control::Button(Act::Show(Pane::Equalizer)),
    );
    assert_eq!(stage.read(|player| player.active), Pane::Equalizer);
    stage.keys("enter r");
    assert!(stage.read(|player| !player.settings.has_equalizer && player.settings.repeats));
    assert_eq!(stage.read(|player| player.active), Pane::Main);
}

#[gpui::test]
fn a_menu_gets_the_keys_before_the_controls(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    let volume = |stage: &Stage| stage.read(|player| player.settings.volume);
    let row = |stage: &Stage| stage.read(|player| player.menu.as_ref().map(|menu| menu.row));
    stage.focus_on(Pane::Main, &Control::Slider(Slider::Volume));
    stage.keys("alt-f down down");
    assert_eq!((row(&stage), volume(&stage)), (Some(Some(1)), 80));
    stage.keys("escape up");
    assert_eq!((row(&stage), volume(&stage)), (None, 85));
    stage.focus_on(Pane::Main, &Control::Button(Act::Repeat));
    // "Play a file" is not here: the second one searches.
    stage.keys("alt-f down enter");
    assert_eq!(row(&stage), None);
    assert!(!stage.read(|player| player.settings.repeats));
}

#[gpui::test]
fn the_enter_key_means_the_control_that_has_it(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.click(Pane::List, stage.row(1));
    stage.focus_on(Pane::List, &Control::Drawer(Drawer::Add));
    stage.keys("enter");
    assert_eq!(stage.read(|player| player.open), Some(Drawer::Add));
    assert_eq!(stage.state(), State::Stopped);
    // In the list, it is the selected song.
    stage.focus_on(Pane::List, &Control::Rows);
    stage.keys("enter");
    assert_eq!(stage.list(), "tone >mono*");
    // Another window gets the keyboard.
    stage.focus_on(Pane::Main, &Control::Button(Act::Repeat));
    stage.keys("ctrl-tab ctrl-tab up enter");
    assert_eq!(stage.list(), ">tone* mono");
    assert!(!stage.read(|player| player.settings.repeats));
}

/// What a screen reader finds in a window, by name.
pub fn nodes(cx: &mut VisualTestContext, name: &str) -> Vec<Value> {
    let tree = cx.update(|window, _| window.debug_a11y_tree_json());
    let tree: Value = serde_json::from_str(&tree.unwrap()).unwrap();
    let nodes = tree["nodes"].as_object().unwrap().values();
    let nodes = nodes.map(|node| node["aria"].clone());
    nodes.filter(|aria| aria["label"] == name).collect()
}

impl Stage {
    fn nodes(&mut self, name: &str) -> Vec<Value> {
        nodes(self.cx, name)
    }
}

fn slider(name: &str, words: &str, value: f64, ends: [f64; 2]) -> Value {
    json!({
        "role": "Slider",
        "on_action": ["Focus", "Decrement", "Increment"],
        "label": name,
        "value": words,
        "numeric_value": value,
        "min_numeric_value": ends[0],
        "max_numeric_value": ends[1],
    })
}

#[gpui::test]
fn a_screen_reader_finds_everything(cx: &TestAppContext) {
    let mut stage = Stage::new(
        &Settings {
            shuffles: true,
            current: Some(1),
            ..settings("a tone c")
        },
        cx,
    );
    stage.cx.simulate_accessibility_activation();
    stage.settle();
    let mut check = |name: &str, expected: &[Value]| {
        assert_eq!(stage.nodes(name), expected, "{name}");
    };
    check(
        "Volume",
        &[slider("Volume", "Volume: 80%", 80., [0., 100.])],
    );
    check(
        "Preamplifier",
        &[slider("Preamplifier", "Preamp: +0.0 dB", 0., [-12., 12.])],
    );
    let switch = |name: &str, is_on: &str| {
        json!({
            "role": "Switch", "on_action": ["Click", "Focus"], "label": name, "toggled": is_on,
        })
    };
    check("Shuffle", &[switch("Shuffle", "True")]);
    check("Repeat", &[switch("Repeat", "False")]);
    let drawer = |is_open: bool| {
        json!({
            "role": "Button", "on_action": ["Click", "Focus"], "label": "Add", "expanded": is_open,
        })
    };
    check("Add", &[drawer(false)]);
    let row = json!({
        "role": "ListBoxOption",
        "on_action": ["Click"],
        "label": "tone",
        "selected": false,
        "position_in_set": 2,
        "size_of_set": 3,
    });
    check("tone", &[row]);
    let lists = stage.nodes("Playlist").into_iter();
    let lists = lists.filter(|node| node["role"] == "ListBox");
    let playing: Vec<_> = lists.map(|node| node["description"].clone()).collect();
    assert_eq!(playing, ["tone"]);

    stage.click(Pane::List, stage.row(1));
    stage.click(
        Pane::List,
        stage.place(Pane::List, &Control::Drawer(Drawer::Add)),
    );
    assert_eq!(stage.nodes("tone")[0]["selected"], true);
    assert_eq!(stage.nodes("Add")[0]["expanded"], true);
    // So does what the main window says.
    assert!(stage.nodes("Hello").is_empty());
    stage.update(|player, _, cx| {
        player.say("Hello");
        cx.notify();
    });
    assert_eq!(
        stage.nodes("Hello"),
        [json!({"role": "Status", "label": "Hello"})]
    );
    // Only the visible rows are there.
    stage.update(|player, _, cx| player.add(tunes("d e f g h i"), false, cx));
    assert_eq!((stage.nodes("h").len(), stage.nodes("i").len()), (1, 0));
    stage.perform(Act::Scroll(1));
    assert_eq!((stage.nodes("a").len(), stage.nodes("i").len()), (0, 1));

    // What it asks for.
    let player = stage.player.clone();
    let id = stage.read(|player| player.list.entries()[1].id);
    stage.cx.update(|window, cx| {
        step_with(player.clone(), Slider::Volume, AccessibleAction::Increment)(None, window, cx);
        step_with(player.clone(), Slider::Band(0), AccessibleAction::Decrement)(None, window, cx);
        play_with(player, id)(None, window, cx);
    });
    let settings = stage.read(|player| player.settings.clone());
    assert_eq!(settings.volume, 85);
    assert!((settings.sliders.preamp + 1.).abs() < 0.001);
    assert_eq!(stage.state(), State::Playing);
}

#[gpui::test]
fn a_slider_says_its_value_itself(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.cx.simulate_accessibility_activation();
    stage.settle();
    let messages = |stage: &mut Stage, words: &str| {
        let nodes = stage.nodes(words).into_iter();
        nodes.filter(|node| node["role"] == "Status").count()
    };
    stage.keys("up");
    assert_eq!(messages(&mut stage, "Volume: 82%"), 1);

    let focus = |stage: &mut Stage, pane, slider| {
        let control = Control::Slider(slider);
        stage.update(|player, window, cx| {
            let focuses = &mut player.focuses.iter();
            let is_it = |key: &Key| key.pane == pane && key.control == control;
            let focus = &focuses.find(|(key, _)| is_it(key)).unwrap().1;
            focus.focus(window, cx);
        });
    };
    focus(&mut stage, Pane::Main, Slider::Position);
    stage.update(|player, _, _| player.message = None);
    stage.keys("up");
    assert_eq!(stage.words(), TITLE);
    focus(&mut stage, Pane::Main, Slider::Volume);
    stage.keys("up");
    assert_eq!(stage.words(), "Volume: 87%");
    assert_eq!(messages(&mut stage, "Volume: 87%"), 0);
    // Not when the keyboard goes away either.
    stage.keys("tab");
    assert_eq!(stage.words(), "Volume: 87%");
    assert_eq!(messages(&mut stage, "Volume: 87%"), 0);

    // On Linux it only has the number.
    focus(&mut stage, Pane::Main, Slider::Balance);
    stage.keys("down");
    let words = "Balance: 10% left";
    let expected = slider("Balance", words, -10., [-100., 100.]);
    assert_eq!(stage.nodes("Balance"), [expected]);
    focus(&mut stage, Pane::Equalizer, Slider::Band(1));
    stage.keys("up");
    let expected = slider("60 Hz", "60 Hz: +1.0 dB", 1., [-12., 12.]);
    assert_eq!(stage.nodes("60 Hz"), [expected]);

    // Other messages come back.
    stage.update(|player, _, cx| {
        player.say("Hello");
        cx.notify();
    });
    assert_eq!(messages(&mut stage, "Hello"), 1);
}

#[gpui::test]
fn the_middle_of_a_band_is_easy_to_find(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let mut slide = |value| {
        stage.update(|player, _, _| player.slide(Slider::Band(1), value));
        stage.read(|player| player.settings.sliders.bands[0])
    };
    assert_eq!(
        [slide(0.484375), slide(0.4875), slide(0.5125)],
        [0.375, 0., 0.]
    );
    assert_eq!(slide(0.515625), -0.375);
}

#[gpui::test]
fn every_step_of_a_slider_is_useful(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone b c d e f g h i j k l m"), cx);
    let mut step = |slider, step| {
        stage.update(|player, _, _| player.adjust(slider, step));
        stage.words()
    };
    assert_eq!(step(Slider::Volume, 1), "Volume: 85%");
    assert_eq!(step(Slider::Volume, -1), "Volume: 80%");
    assert_eq!(step(Slider::Balance, -1), "Balance: 10% left");
    assert_eq!(step(Slider::Band(10), 1), "16 kHz: +1.0 dB");
    for _ in 0..30 {
        step(Slider::Volume, 1);
        step(Slider::Band(10), 1);
    }
    let settings = stage.read(|player| player.settings.clone());
    assert_eq!((settings.volume, settings.sliders.bands[9]), (100, 12.));
    stage.update(|player, _, _| player.adjust(Slider::Scroll, -1));
    assert_eq!(stage.read(|player| player.first_row), 3);
    assert_eq!(
        stage.read(|player| player.say_value(Slider::Scroll)),
        "Song 4"
    );
    assert_eq!(stage.read(|player| player.value(Slider::Scroll)), 0.6);
    // Two steps are twice as far, up to the first song.
    stage.update(|player, _, _| player.adjust(Slider::Scroll, 2));
    assert_eq!(stage.read(|player| player.first_row), 0);
    // Nothing arrives, and it does not get to the end.
    stage.shelf.is_slow.store(true, Ordering::Relaxed);
    stage.press(Pane::Main, Act::Play);
    stage.update(|player, _, _| player.adjust(Slider::Position, 1));
    assert_eq!(stage.read(|player| player.status.seconds), 5.);
    stage.update(|player, _, _| player.adjust(Slider::Position, -1));
    assert_eq!(stage.read(|player| player.status.seconds), 0.);
    stage.shelf.is_slow.store(false, Ordering::Relaxed);
}

#[gpui::test]
fn some_acts_belong_to_others(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    let before = stage.read(|player| player.settings.clone());
    stage.perform(Act::Menu(Menu::Main));
    stage.perform(Act::Skip(5));
    stage.update(|player, _, _| player.edit(&Act::Quit));
    assert_eq!(stage.list(), "tone mono");
    assert!(stage.read(|player| player.settings == before && player.menu.is_none()));
    assert_eq!(stage.state(), State::Stopped);
}

#[gpui::test]
fn songs_are_written_with_the_letters_of_the_desktop(cx: &TestAppContext) {
    let before = Settings {
        current: Some(1),
        ..settings("a tone c d e f g h i j")
    };
    let mut stage = Stage::new(&before, cx);
    stage.update(|player, _, _| {
        let id = player.list.entries()[2].id;
        player.list.set_failed(id, true);
    });
    let texts = |stage: &Stage| {
        stage.read(|player| {
            let texts = player.texts().into_iter();
            let texts = texts.map(|text| {
                let Rect {
                    x,
                    y,
                    width,
                    height,
                } = text.place;
                (text.words, (x, y, width, height), text.color, text.is_time)
            });
            texts.collect::<Vec<_>>()
        })
    };
    let (usual, playing) = stage.read(|player| (player.skin.list.usual, player.skin.list.playing));
    let shown = texts(&stage);
    let expected = |words: &str, place, color, is_time| (words.to_owned(), place, color, is_time);
    assert_eq!(shown.len(), 16);
    assert_eq!(shown[0], expected("1. a", (14, 23, 215, 13), usual, false));
    assert_eq!(shown[1], expected("0:03", (229, 23, 24, 13), usual, true));
    assert_eq!(
        shown[2],
        expected("2. tone", (14, 36, 215, 13), playing, false)
    );
    assert_eq!(shown[4].0, "✗ 3. c");
    // They are where the pointer finds the rows, also with double size.
    for zoom in [1., 2.] {
        let bounds = stage.cx.debug_bounds("2. tone").unwrap();
        let place = |x: f32, y: f32| point(px(x * zoom), px(y * zoom));
        assert_eq!(bounds.origin, place(14., 232. + 36.));
        assert_eq!(bounds.bottom_right(), place(229., 232. + 49.));
        stage.perform(Act::Large);
    }
    stage.perform(Act::Scroll(1));
    assert_eq!(texts(&stage)[0].0, "2. tone");
    // A long song has a wider column.
    stage.perform(Act::Clear);
    stage.update(|player, _, cx| {
        let songs = [Some(36_000), Some(3599), None].map(|seconds| Song {
            seconds,
            ..song("x")
        });
        player.add(songs.into(), false, cx);
    });
    let places = texts(&stage)
        .into_iter()
        .map(|text| (text.0, text.1.0, text.1.2));
    let expected = [
        ("1. x", 14, 205),
        ("10:00:00", 219, 34),
        ("2. x", 14, 215),
        ("59:59", 229, 24),
    ];
    let expected = expected.map(|(words, x, width)| (words.to_owned(), x, width));
    assert_eq!(places.take(4).collect::<Vec<_>>(), expected);
    assert_eq!(texts(&stage)[5].0, "");

    // The skin has only the letters of English for the title.
    stage.update(|player, _, _| player.say("日本"));
    let title = &texts(&stage)[0];
    let color = stage.read(|player| player.skin.text_color());
    assert_eq!(*title, expected_title("日本", color));
    stage.perform(Act::Shade(Pane::Main));
    assert_eq!(texts(&stage)[0].0, "1. x");
    stage.perform(Act::Shade(Pane::List));
    assert_eq!(texts(&stage), []);
    stage.perform(Act::Shade(Pane::List));
    stage.perform(Act::Show(Pane::List));
    assert_eq!(texts(&stage), []);
}

type Written = (
    String,
    (i32, i32, i32, i32),
    crate::skin::canvas::Color,
    bool,
);

fn expected_title(words: &str, color: crate::skin::canvas::Color) -> Written {
    let place = draw::WORDS;
    let place = (place.x, place.y - 3, place.width, place.height + 6);
    (words.to_owned(), place, color, false)
}

#[gpui::test]
fn the_picture_blinks_while_it_is_paused(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.press(Pane::Main, Act::Play);
    stage.listen(1.);
    let image = |stage: &mut Stage, ticks| {
        stage.update(|player, _, cx| {
            player.ticks = ticks;
            cx.notify();
        });
        stage.read(|player| player.shown[0].image.clone()).unwrap()
    };
    let playing = image(&mut stage, 0);
    assert!(Arc::ptr_eq(&playing, &image(&mut stage, 30)));
    stage.press(Pane::Main, Act::Pause);
    let shown = image(&mut stage, 0);
    assert!(Arc::ptr_eq(&shown, &image(&mut stage, 29)));
    let hidden = image(&mut stage, 30);
    assert!(!Arc::ptr_eq(&shown, &hidden));
    assert!(Arc::ptr_eq(&hidden, &image(&mut stage, 59)));
    assert!(!Arc::ptr_eq(&hidden, &image(&mut stage, 60)));
}
