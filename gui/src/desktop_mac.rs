//! What a Mac does in another way. `desktop.rs` says what these mean.

use gpui::{
    App, KeyBinding, Keystroke, Menu, MenuItem, Modifiers, SharedString, Window, WindowHandle,
    actions,
};
use objc2::MainThreadMarker;
use objc2_app_kit::{
    NSApplication, NSFloatingWindowLevel, NSNormalWindowLevel, NSWindowCollectionBehavior,
    NSWindowStyleMask,
};

use crate::panel::{CONTEXT, Close, LargerText, Quit, SmallerText, UsualText};
use crate::player::Player;
use crate::player::controls::Act;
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

/// Command does what Ctrl does elsewhere, and so does Ctrl.
pub const fn held(mut modifiers: Modifiers) -> Modifiers {
    modifiers.control |= modifiers.platform;
    modifiers.platform = false;
    modifiers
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
    show_menu(player, cx);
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
    let windows = NSApplication::sharedApplication(main).windows().into_iter();
    for player in windows.filter(|window| window.styleMask() == FRAMELESS) {
        player.setLevel(level);
    }
    follow();
}

pub fn follow() {
    let Some(main) = MainThreadMarker::new() else {
        return;
    };
    let windows = NSApplication::sharedApplication(main).windows();
    let mut player = windows
        .iter()
        .filter(|window| window.styleMask() == FRAMELESS);
    let level = player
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

fn show_menu(window: WindowHandle<Player>, cx: &mut App) {
    let act = move |act: &Act, cx: &mut App| {
        let act = act.clone();
        // The window that is active is busy with this action, and it can be the player.
        cx.defer(move |cx| {
            // The player can be closed already.
            let _gone = window.update(cx, |player, window, cx| player.perform(act, window, cx));
        });
    };
    cx.on_action(move |_: &About, cx| act(&Act::About, cx));
    cx.on_action(move |_: &Settings, cx| act(&Act::Preferences, cx));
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
    let items = [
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
    let mut menu = Menu::new("YTMusicFS");
    menu.items = items.into();
    cx.set_menus([menu]);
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
        stage.cx.update(|_, cx| adapt(player, cx));
        let menus = stage.cx.update(|_, cx| cx.get_menus()).unwrap();
        assert_eq!((menus.len(), &*menus[0].name), (1, "YTMusicFS"));
        assert_eq!(menus[0].items.len(), 9);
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
        stage.cx.update(|_, cx| adapt(player, cx));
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
        stage.cx.update(|_, cx| adapt(player, cx));
        stage.cx.dispatch_action(ShowAll);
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
