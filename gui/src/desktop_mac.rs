//! What a Mac does in another way. `desktop.rs` says what these mean.

use gpui::{
    Action, App, Entity, KeyBinding, Keystroke, Menu, MenuItem, Modifiers, SharedString, Window,
    WindowHandle, actions,
};
use objc2::MainThreadMarker;
use objc2::rc::Retained;
use objc2_app_kit::{
    NSApplication, NSFloatingWindowLevel, NSNormalWindowLevel, NSWindow,
    NSWindowCollectionBehavior, NSWindowStyleMask,
};
use objc2_foundation::{NSPoint, NSRect};

use crate::panel::{CONTEXT, Close, LargerText, Quit, SmallerText, UsualText};
use crate::player::Player;
use crate::player::controls::{Act, Menu as Kind};
use crate::player::menu::Item;
use crate::player::settings::Settings as Choices;

pub const OPEN: &str = "open";
pub const NO_FOLDER: &str = "The music folder needs macOS 27 or later.";
pub const GET_FOLDER: &str = "The player works without it.";

pub const ABOVE: [&str; 2] = [
    "Keep above other windows",
    "Keep the player above other windows",
];
/// No other window has this look.
const FRAMELESS: NSWindowStyleMask =
    NSWindowStyleMask::Borderless.union(NSWindowStyleMask::Miniaturizable);

actions!(menu, [About, Settings, Hide, HideOthers, ShowAll]);

/// What the player does, from the menu bar.
#[derive(Clone, Debug, PartialEq, Action)]
#[action(namespace = menu, no_json)]
struct Perform(Act);

/// The menus in the menu bar, and those that they lead to.
const MENUS: [Kind; 12] = [
    Kind::Main,
    Kind::Now,
    Kind::Playback,
    Kind::Options,
    Kind::Size,
    Kind::Skins,
    Kind::Pictures,
    Kind::Milkdrop,
    Kind::Presets,
    Kind::Remove,
    Kind::Sort,
    Kind::Misc,
];

/// Command does what Ctrl does elsewhere, and so does Ctrl.
pub const fn held(mut modifiers: Modifiers) -> Modifiers {
    modifiers.control |= modifiers.platform;
    modifiers.platform = false;
    modifiers
}

/// A Mac tells that a key comes again because someone holds it. It does not tell that one goes up
/// while Command is down, so nobody can wait for that.
pub fn held_key(_: String) -> Option<String> {
    None
}

pub fn edit(key: &Keystroke) -> (&str, Modifiers) {
    let mut modifiers = held(key.modifiers);
    let is_command = key.modifiers.platform;
    let name = match key.key.as_str() {
        "left" if is_command => "home",
        "right" if is_command => "end",
        name => name,
    };
    // Option types other characters with the rest of the keys.
    if ["left", "right", "backspace", "delete"].contains(&name) {
        modifiers.control |= modifiers.alt;
    }
    (name, modifiers)
}

pub fn keys(keys: &'static str) -> SharedString {
    let keys = keys.replace("Alt+F4", "Ctrl+Q");
    let keys = keys.replace("Ctrl+", "⌘").replace("Shift+", "⇧");
    keys.replace("Alt+", "⌥").into()
}

pub const fn is_above(settings: &Choices) -> Option<bool> {
    Some(settings.is_above)
}

pub fn keep_above(settings: &mut Choices, _: &Window) {
    settings.is_above = !settings.is_above;
    raise(settings.is_above);
}

/// GPUI shows a window first and puts it in its place then. macOS would remember the first place,
/// and return the window to it whenever something fills the screen.
pub const IS_SHOWN: bool = false;

pub fn show(window: &Window) {
    window.activate_window();
}

pub fn adapt(player: WindowHandle<Player>, cx: &mut App) {
    remove_frame();
    // Someone can have closed it already.
    raise(player.read(cx).is_ok_and(|player| player.settings.is_above));
    if let Ok(player) = player.entity(cx) {
        show_menus(&player, cx);
    }
    // It can be started in a terminal.
    cx.activate(true);
}

/// The skin is the whole window, and round corners would cut those of the skin.
fn remove_frame() {
    let Some(main) = MainThreadMarker::new() else {
        return;
    };
    // The player is the first window.
    for window in NSApplication::sharedApplication(main).windows() {
        let keyboard = window.firstResponder();
        window.setStyleMask(FRAMELESS);
        // It had to give both away.
        window.makeKeyWindow();
        window.makeFirstResponder(keyboard.as_deref());
    }
}

/// Puts the player above the windows of other programs, or among them.
fn raise(is_above: bool) {
    let Some(main) = MainThreadMarker::new() else {
        return;
    };
    let level = [NSNormalWindowLevel, NSFloatingWindowLevel][usize::from(is_above)];
    for player in players(main) {
        player.setLevel(level);
    }
    follow();
}

pub fn follow() {
    let Some(main) = MainThreadMarker::new() else {
        return;
    };
    let windows = NSApplication::sharedApplication(main).windows();
    let level = players(main)
        .next()
        .map_or(NSNormalWindowLevel, |player| player.level());
    // Menus are above everything already.
    let usual = [NSNormalWindowLevel, NSFloatingWindowLevel];
    for window in windows
        .iter()
        .filter(|window| usual.contains(&window.level()))
    {
        window.setLevel(level);
        // Without this, a window above the others would cover one that fills the screen, and could
        // not fill it itself.
        let mut behavior = NSWindowCollectionBehavior::Managed;
        if window.styleMask().contains(NSWindowStyleMask::Resizable) {
            behavior.insert(NSWindowCollectionBehavior::FullScreenPrimary);
        }
        window.setCollectionBehavior(window.collectionBehavior().union(behavior));
    }
}

/// The player among the windows of this program.
fn players(main: MainThreadMarker) -> impl Iterator<Item = Retained<NSWindow>> {
    let windows = NSApplication::sharedApplication(main).windows().into_iter();
    windows.filter(|window| window.styleMask() == FRAMELESS)
}

pub fn stay_on_screen() {
    let Some(main) = MainThreadMarker::new() else {
        return;
    };
    for player in players(main) {
        let now = player.frame();
        // Without a screen, nobody sees it.
        let place = player
            .screen()
            .map(|screen| inside(now, screen.visibleFrame()));
        player.setFrameOrigin(place.unwrap_or(now.origin));
    }
}

/// The nearest place inside of the screen. What is too large loses its right side or its bottom.
fn inside(window: NSRect, screen: NSRect) -> NSPoint {
    let nearest = |start: f64, length: f64, space: f64| start.min(space - length).max(0.);
    let left = window.origin.x - screen.origin.x;
    // Coordinates go up on a Mac.
    let top = screen.max().y - window.max().y;
    let left = nearest(left, window.size.width, screen.size.width);
    let top = nearest(top, window.size.height, screen.size.height);
    NSPoint::new(
        screen.origin.x + left,
        screen.max().y - top - window.size.height,
    )
}

fn show_menus(player: &Entity<Player>, cx: &mut App) {
    let player_there = player.downgrade();
    let perform = move |act: &Act, cx: &mut App| {
        // The menu bar stays when the player is closed.
        if let Some(player) = player_there.upgrade() {
            Player::ask(&player, act.clone(), cx);
        }
    };
    let (about, settings) = (perform.clone(), perform.clone());
    cx.on_action(move |_: &About, cx| about(&Act::About, cx));
    cx.on_action(move |_: &Settings, cx| settings(&Act::Preferences, cx));
    cx.on_action(move |Perform(act): &Perform, cx| perform(act, cx));
    cx.on_action(|_: &Hide, cx| cx.hide());
    cx.on_action(|_: &HideOthers, cx| cx.hide_other_apps());
    cx.on_action(|_: &ShowAll, cx| cx.unhide_other_apps());
    cx.bind_keys([
        KeyBinding::new("cmd-,", Settings, None),
        KeyBinding::new("cmd-h", Hide, None),
        KeyBinding::new("alt-cmd-h", HideOthers, None),
        KeyBinding::new("cmd-q", Quit, None),
        KeyBinding::new("cmd-=", LargerText, CONTEXT),
        KeyBinding::new("cmd-+", LargerText, CONTEXT),
        KeyBinding::new("cmd--", SmallerText, CONTEXT),
        KeyBinding::new("cmd-0", UsualText, CONTEXT),
        KeyBinding::new("cmd-w", Close, CONTEXT),
    ]);
    player.update(cx, |player, _| player.look_for_skins());
    let mut shown = None;
    let mut show = move |player: &Entity<Player>, cx: &mut App| {
        let menus = Some(Menus::new(player.read(cx), cx));
        // The player changes all the time while it plays, and its menus almost never.
        if shown != menus {
            cx.set_menus(menus.iter().flat_map(Menus::bar));
            shown = menus;
        }
    };
    show(player, cx);
    cx.observe(player, move |player, cx| show(&player, cx))
        .detach();
}

/// What the menus of the player have now.
#[derive(PartialEq)]
struct Menus(Vec<(Kind, Vec<Item>)>);

impl Menus {
    fn new(player: &Player, cx: &App) -> Self {
        let items = |kind: Kind| (kind, player.menu_items(kind, cx));
        Self(MENUS.map(items).into())
    }

    fn items(&self, kind: Kind) -> &[Item] {
        let menu = self.0.iter().find(|menu| menu.0 == kind);
        menu.map_or(&[], |menu| &menu.1)
    }

    /// The menu bar. macOS shows the name of the program first.
    fn bar(&self) -> Vec<Menu> {
        let part = |wants: fn(&Act) -> bool| {
            let items = self.items(Kind::Main).iter();
            self.native(items.filter(move |item| wants(&item.act)))
        };
        let mut look = part(|act| matches!(act, Act::Show(_)));
        look.push(MenuItem::separator());
        look.extend(part(|act| match act {
            // These are somewhere else in the bar.
            Act::Menu(kind) => ![Kind::Now, Kind::Playback, Kind::Options].contains(kind),
            _ => false,
        }));
        look.push(MenuItem::separator());
        look.extend(self.native(self.items(Kind::Options)));
        look.push(MenuItem::action("Minimize", Perform(Act::Minimize)));
        let mut playback = self.native(self.items(Kind::Playback));
        playback.push(MenuItem::separator());
        playback.push(self.submenu(Kind::Now.name(), Kind::Now));
        let mut list = self.native(self.items(Kind::Misc));
        list.push(MenuItem::separator());
        list.extend([Kind::Sort, Kind::Remove].map(|kind| self.submenu(kind.name(), kind)));
        let program = vec![
            MenuItem::action("About YTMusicFS", About),
            MenuItem::separator(),
            MenuItem::action("Settings…", Settings),
            MenuItem::separator(),
            MenuItem::action("Hide YTMusicFS", Hide),
            MenuItem::action("Hide Others", HideOthers),
            MenuItem::action("Show All", ShowAll),
            MenuItem::separator(),
            MenuItem::action("Quit YTMusicFS", Quit),
        ];
        [
            ("YTMusicFS", program),
            (
                "Music",
                part(|act| matches!(act, Act::Find(_) | Act::Paste)),
            ),
            ("Playback", playback),
            ("Playlist", list),
            ("Equalizer", self.native(self.items(Kind::Presets))),
            ("View", look),
        ]
        .map(|(name, items)| Menu::new(name).items(items))
        .into()
    }

    fn submenu(&self, name: impl Into<SharedString>, kind: Kind) -> MenuItem {
        let items = self.native(self.items(kind));
        MenuItem::submenu(Menu::new(name).items(items))
    }

    /// The items the way macOS shows them.
    fn native<'a>(&self, items: impl IntoIterator<Item = &'a Item>) -> Vec<MenuItem> {
        let mut all = Vec::new();
        for item in items {
            if item.above.is_some() && !all.is_empty() {
                all.push(MenuItem::separator());
            }
            if let Some(title) = item.above.filter(|title| !title.is_empty()) {
                all.push(MenuItem::action(title, Perform(Act::Back)).disabled(true));
            }
            all.push(match &item.act {
                Act::Menu(kind) => self.submenu(item.name.clone(), *kind),
                act => MenuItem::action(item.name.clone(), Perform(act.clone()))
                    .checked(item.is_on == Some(true)),
            });
        }
        all
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::player::tests::{Stage, settings};
    use gpui::{TestAppContext, VisualContext as _};

    #[gpui::test]
    fn the_menu_bar_and_its_keys_work(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        let player = stage.cx.window_handle().downcast::<Player>().unwrap();
        stage.cx.cx.update(|cx| adapt(player, cx));
        let menus = stage.cx.update(|_, cx| cx.get_menus()).unwrap();
        let names = menus.iter().map(|menu| (&*menu.name, menu.items.len()));
        assert_eq!(
            names.collect::<Vec<_>>(),
            [
                ("YTMusicFS", 9),
                ("Music", 4),
                ("Playback", 23),
                ("Playlist", 8),
                ("Equalizer", 20),
                ("View", 12),
            ]
        );
        stage.cx.dispatch_action(About);
        assert!(stage.cx.opened_url().unwrap().ends_with("/ytmusicfs"));
        stage.keys("cmd-,");
        assert!(
            stage.others()[0]
                .downcast::<crate::panel::Panel>()
                .is_some()
        );
        let panel = stage.other();
        panel.simulate_keystrokes("cmd-w");
        assert_eq!(stage.others().len(), 0);

        // The menu bar stays when the player is closed.
        stage.keys("cmd-,");
        let panel = stage.other();
        stage.cx.update(|window, _| window.remove_window());
        panel.dispatch_action(About);
        // Also when nothing knows it anymore.
        panel.update(|window, _| window.remove_window());
        let Stage {
            player: there, cx, ..
        } = stage;
        let is_gone = there.downgrade();
        drop(there);
        cx.cx.run_until_parked();
        assert!(is_gone.upgrade().is_none());
        let other = cx.cx.add_empty_window();
        other.dispatch_action(About);
        // Nor does one that was closed at once get a menu bar.
        other.cx.update(|cx| adapt(player, cx));
    }

    /// The names in a menu, with `-` for a line, `*` for what is on and `>` for a menu.
    fn names(items: &[gpui::OwnedMenuItem]) -> Vec<String> {
        let names = items.iter().map(|item| match item {
            gpui::OwnedMenuItem::Action {
                name,
                checked,
                disabled,
                ..
            } => match (checked, disabled) {
                (true, _) => format!("*{name}"),
                (_, true) => format!("[{name}]"),
                _ => name.clone(),
            },
            gpui::OwnedMenuItem::Submenu(menu) => format!(">{}", menu.name),
            _ => "-".into(),
        });
        names.collect()
    }

    #[gpui::test]
    fn the_menu_bar_has_the_menus_of_the_player(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings("tone"), cx);
        let player = stage.cx.window_handle().downcast::<Player>().unwrap();
        stage.cx.cx.update(|cx| adapt(player, cx));
        let menu = |stage: &mut Stage, name: &str| {
            let menus = stage.cx.update(|_, cx| cx.get_menus()).unwrap();
            menus.into_iter().find(|menu| &*menu.name == name).unwrap()
        };
        assert_eq!(
            names(&menu(&mut stage, "View").items),
            [
                "*Equalizer",
                "*Playlist",
                "MilkDrop",
                "-",
                ">Visualization",
                ">Skins",
                ">Size",
                "-",
                "Show the time that is left",
                "Show only the title",
                "Keep above other windows",
                "Minimize",
            ]
        );
        assert_eq!(
            names(&menu(&mut stage, "Equalizer").items)[1..4],
            ["-", "[Presets]", "Classical"]
        );
        // It follows the player.
        stage.perform(Act::CountDown);
        let look = names(&menu(&mut stage, "View").items);
        assert_eq!(look[8], "*Show the time that is left");
        stage.cx.dispatch_action(Perform(Act::Shuffle));
        stage.settle();
        assert!(stage.read(|player| player.settings.shuffles));
        let playback = names(&menu(&mut stage, "Playback").items);
        assert!(playback.contains(&"*Shuffle".into()), "{playback:?}");
        // The title of the player has this menu too.
        assert_eq!(playback.last().unwrap(), ">This song");
    }

    #[gpui::test]
    fn the_player_stays_above_other_windows(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        let is_on = |stage: &Stage| stage.read(|player| Act::KeepAbove.is_on(&player.settings));
        assert_eq!(is_on(&stage), Some(false));
        for is_above in [true, false] {
            stage.perform(Act::KeepAbove);
            assert_eq!(is_on(&stage), Some(is_above));
        }
    }

    /// The desktop of a test cannot hide a program, and says so.
    fn hide(keys: &str, cx: &TestAppContext) {
        let stage = Stage::new(&settings(""), cx);
        let player = stage.cx.window_handle().downcast::<Player>().unwrap();
        stage.cx.cx.update(|cx| adapt(player, cx));
        stage.cx.simulate_keystrokes(keys);
    }

    #[gpui::test]
    #[should_panic(expected = "not implemented")]
    fn the_player_can_hide(cx: &TestAppContext) {
        hide("cmd-h", cx);
    }

    #[gpui::test]
    #[should_panic(expected = "not implemented")]
    fn other_programs_can_hide(cx: &TestAppContext) {
        hide("alt-cmd-h", cx);
    }

    #[gpui::test]
    #[should_panic(expected = "not implemented")]
    fn everything_can_be_shown_again(cx: &TestAppContext) {
        let stage = Stage::new(&settings(""), cx);
        let player = stage.cx.window_handle().downcast::<Player>().unwrap();
        stage.cx.cx.update(|cx| adapt(player, cx));
        stage.cx.dispatch_action(ShowAll);
    }

    #[test]
    fn the_player_comes_back_onto_the_screen() {
        let rect = |x, y, width, height| {
            NSRect::new(
                NSPoint::new(x, y),
                objc2_foundation::NSSize::new(width, height),
            )
        };
        // The second screen is on the left of the first one, and the Dock is below it.
        let screen = rect(-1000., 80., 1000., 700.);
        for (window, x, y) in [
            (rect(-900., 200., 300., 400.), -900., 200.),
            (rect(-200., 200., 300., 400.), -300., 200.),
            (rect(-1100., 200., 300., 400.), -1000., 200.),
            (rect(-900., 10., 300., 400.), -900., 80.),
            (rect(-900., 500., 300., 400.), -900., 380.),
            // Its title and its left side stay.
            (rect(-900., 200., 1200., 900.), -1000., -120.),
        ] {
            assert_eq!(inside(window, screen), NSPoint::new(x, y), "{window:?}");
        }
    }

    /// Nobody hears how it goes up while Command is down.
    #[gpui::test]
    fn each_press_asks_again(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings("tone"), cx);
        stage.perform(Act::Play);
        for (is_held, expected) in [(false, 1), (true, 0), (false, 1)] {
            stage.hold("cmd-shift-m", is_held);
            assert_eq!(stage.asked("mix"), expected);
        }
    }

    #[test]
    fn command_is_ctrl() {
        for (typed, name) in [
            ("cmd-q", "ctrl-q"),
            ("ctrl-tab", "ctrl-tab"),
            ("cmd-shift-1", "ctrl-shift-1"),
            ("alt-g", "alt-g"),
            ("x", "x"),
        ] {
            let key = Keystroke::parse(typed).unwrap();
            assert_eq!(crate::player::view::key_name(&key), name);
        }
    }

    #[test]
    fn texts_are_edited_as_everywhere_on_a_mac() {
        for (typed, name, is_control) in [
            ("cmd-left", "home", true),
            ("cmd-right", "end", true),
            ("alt-left", "left", true),
            ("alt-right", "right", true),
            ("alt-backspace", "backspace", true),
            ("alt-delete", "delete", true),
            ("left", "left", false),
            ("alt-a", "a", false),
            ("cmd-a", "a", true),
        ] {
            let key = Keystroke::parse(typed).unwrap();
            let (key, modifiers) = edit(&key);
            assert_eq!((key, modifiers.control), (name, is_control), "{typed}");
        }
    }

    #[test]
    fn menus_show_the_keys_of_a_mac() {
        for (usual, shown) in [
            ("Ctrl+Shift+1", "⌘⇧1"),
            ("Alt+G", "⌥G"),
            ("Alt+F4", "⌘Q"),
            ("Enter", "Enter"),
        ] {
            assert_eq!(keys(usual), shown);
        }
    }
}
