//! Uses MilkDrop in the player, and moves it to its own window and back.

use super::*;
use crate::player::controls::Menu;
use crate::sound::deck::State;
use crate::visual::film::PAUSE;
use crate::visual::show::{self, Step, Wish};
use crate::visual::view::Visual;
use std::collections::BTreeSet;

const PANEL: Pane = Pane::Milkdrop;

fn with_panel(songs: &str) -> Settings {
    Settings {
        has_milkdrop: true,
        ..settings(songs)
    }
}

impl Stage {
    /// Lets this many pictures follow each other.
    pub(super) fn pictures(&mut self, count: u32) {
        for _ in 0..count {
            self.cx.executor().advance_clock(PAUSE);
            self.settle();
        }
    }

    /// What the player wanted for the last pictures.
    pub(super) fn wishes(&mut self) -> Vec<Wish> {
        self.easel.wishes.lock().unwrap().clear();
        self.pictures(3);
        self.easel.wishes.lock().unwrap().clone()
    }

    fn steps(&mut self) -> Vec<Step> {
        let wishes = self.wishes().into_iter();
        wishes.filter_map(|wish| wish.step).collect()
    }

    /// Whether the panel and the window with MilkDrop are open.
    fn milkdrops(&self) -> (bool, bool) {
        let windows = self.others();
        let is_open = windows
            .iter()
            .any(|window| window.downcast::<Visual>().is_some());
        (
            self.read(|player| is_shown(PANEL, &player.settings)),
            is_open,
        )
    }

    fn close_other(&mut self) {
        self.other().update(|window, _| window.remove_window());
        self.settle();
    }
}

#[gpui::test]
fn the_panel_is_beside_the_others(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let window = |stage: &mut Stage| stage.cx.update(|window, _| window.viewport_size());
    assert_eq!(stage.milkdrops(), (false, false));
    assert_eq!(stage.wishes().len(), 0);
    stage.keys("ctrl-shift-k");
    assert_eq!(stage.milkdrops(), (true, false));
    assert_eq!(window(&mut stage), size(px(675.), px(406.)));
    // A picture needs as many pixels as the screen has there.
    let wishes = stage.wishes();
    assert!(wishes.len() >= 2);
    assert_eq!(wishes[1].size, (381. * 2., 372. * 2.));
    stage.press(PANEL, Act::Show(PANEL));
    assert_eq!(stage.milkdrops(), (false, false));
    assert_eq!(window(&mut stage), size(px(275.), px(406.)));
    // Nothing is drawn for nobody.
    assert!(stage.read(|player| player.film.is_none()));
    stage.pictures(1);
    assert_eq!(stage.wishes().len(), 0);
    // It comes back with the player.
    stage.keys("ctrl-shift-k");
    stage.tick(30);
    assert!(stage.saved().has_milkdrop);
}

#[gpui::test]
fn the_panel_shows_the_newest_picture(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("tone"), cx);
    let picture = |stage: &mut Stage| {
        stage.update(|player, window, cx| {
            let film = player.film.clone().unwrap();
            let shot = player.seen.update(Some(film.read(cx)), window).unwrap();
            shot.image.as_bytes(0).unwrap()[0]
        })
    };
    stage.pictures(1);
    let first = picture(&mut stage);
    stage.pictures(1);
    assert!(picture(&mut stage) > first);
    // The place is right even when the pixels of a skin are no whole pixels.
    stage.perform(Act::Size(125));
    let wish = stage.wishes().pop().unwrap();
    assert_eq!(wish.size, (952., 930.));
    // It hears what plays.
    let is_loud = |wish: &Wish| wish.sound.iter().flatten().any(|ear| ear.abs() > 0.1);
    assert!(!stage.wishes().iter().any(is_loud));
    stage.press(Pane::Main, Act::Play);
    stage.hear(0.5);
    assert!(stage.wishes().iter().any(is_loud));
}

#[gpui::test]
fn the_panel_says_why_there_are_no_pictures(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.cx.simulate_accessibility_activation();
    *stage.easel.trouble.lock().unwrap() = Some("No graphics");
    stage.keys("ctrl-shift-k");
    let alerts = |stage: &mut Stage| {
        let nodes = stage.nodes("No graphics").into_iter();
        nodes.filter(|node| node["role"] == "Alert").count()
    };
    assert_eq!(alerts(&mut stage), 1);
    let trouble = stage.cx.debug_bounds("Trouble").unwrap();
    let hole = Bounds::new(point(px(286.), px(20.)), size(px(381.), px(372.)));
    assert_eq!(trouble, hole);
    // It can work the next time.
    *stage.easel.trouble.lock().unwrap() = None;
    stage.keys("ctrl-shift-k ctrl-shift-k");
    assert_eq!(alerts(&mut stage), 0);
    assert!(stage.wishes().len() >= 2);
}

#[gpui::test]
fn the_panel_has_its_own_keys(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("tone mono"), cx);
    // The other windows leave them to the player.
    stage.keys("space h backspace");
    assert_eq!(stage.steps(), []);
    stage.click(PANEL, (100, 100));
    assert_eq!(stage.steps(), []);
    for (key, step) in [
        ("space", Step::Next),
        ("backspace", Step::Previous),
        ("h", Step::Cut),
    ] {
        stage.keys(key);
        assert_eq!(stage.steps(), [step], "{key}");
    }
    stage.keys("x");
    assert_eq!(stage.state(), State::Playing);
}

#[gpui::test]
fn space_and_enter_press_a_button(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    let shuffles = |stage: &Stage| stage.read(|player| player.settings.shuffles);
    let is_shuffle = |player: &Player, window: &Window| {
        let key = player.focused(window);
        key.is_some_and(|key| key.control == Control::Button(Act::Shuffle))
    };
    for _ in 0..40 {
        if stage.update(|player, window, _| is_shuffle(player, window)) {
            break;
        }
        stage.keys("tab");
    }
    stage.keys("space");
    assert!(shuffles(&stage));
    stage.keys("enter");
    assert!(!shuffles(&stage));
}

#[gpui::test]
fn the_panel_can_have_other_sizes(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    let window = |stage: &mut Stage| stage.cx.update(|window, _| window.viewport_size());
    let panel = |stage: &Stage| stage.read(|player| player.settings.panel);
    let playlist =
        |stage: &Stage| stage.read(|player| (player.settings.columns, player.settings.rows));
    let corner = |stage: &Stage| stage.place(PANEL, &Control::Resize);
    let (x, y) = corner(&stage);
    stage.down(PANEL, (x, y), |_| {});
    stage.drag(PANEL, (x + 50, y + 29));
    stage.up();
    assert_eq!((panel(&stage), playlist(&stage)), (Some((7, 11)), (0, 2)));
    assert_eq!(window(&mut stage), size(px(725.), px(435.)));
    let (x, y) = corner(&stage);
    stage.down(PANEL, (x, y), |_| {});
    stage.drag(PANEL, (-900, -900));
    stage.up();
    assert_eq!(panel(&stage), Some((0, 0)));
    // The playlist is wider than the panel can be beside it, and below the panel.
    stage.update(|player, _, cx| {
        player.settings.columns = 40;
        cx.notify();
    });
    assert_eq!(stage.at(PANEL, (0, 0)).x, px(275.5));
}

#[gpui::test]
fn a_double_click_fills_the_screen(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    let is_whole = |stage: &Stage| {
        let other = stage.other();
        other.update(|window, _| window.is_fullscreen())
    };
    stage.click(PANEL, (100, 100));
    assert_eq!(stage.milkdrops(), (true, false));
    stage.down(PANEL, (100, 100), |event| event.click_count = 2);
    stage.up();
    assert_eq!(stage.milkdrops(), (false, true));
    assert!(is_whole(&stage));
    // It is not in the player after that, but goes back there.
    let is_on = |stage: &Stage| stage.read(|player| Act::Show(PANEL).is_on(&player.settings));
    assert_eq!(is_on(&stage), Some(true));
    let film = |stage: &Stage| stage.read(|player| player.film.as_ref().unwrap().entity_id());
    let before = film(&stage);
    stage.other().simulate_keystrokes("escape");
    stage.settle();
    assert_eq!(stage.milkdrops(), (true, false));
    // The same preset goes on.
    assert_eq!(film(&stage), before);
    assert!(stage.wishes().len() >= 2);
    for key in ["f11", "alt-enter"] {
        stage.click(PANEL, (100, 100));
        stage.keys(key);
        assert!(is_whole(&stage), "{key}");
        stage.other().simulate_keystrokes(key);
        stage.settle();
        assert_eq!(stage.milkdrops(), (true, false), "{key}");
    }
}

#[gpui::test]
fn milkdrop_can_have_its_own_window(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    // Twice before the desktop has opened it.
    stage.update(|player, window, cx| {
        player.perform(Act::OwnWindow, window, cx);
        player.perform(Act::OwnWindow, window, cx);
    });
    assert_eq!(stage.milkdrops(), (true, false));
    stage.update(|player, window, cx| {
        player.perform(Act::OwnWindow, window, cx);
        player.perform(Act::FillScreen, window, cx);
    });
    assert_eq!(stage.others().len(), 1);
    assert_eq!(stage.milkdrops(), (false, true));
    let is_whole = stage.other().update(|window, _| window.is_fullscreen());
    assert!(!is_whole);
    let name = "Show in the player";
    let press = |stage: &mut Stage| {
        let other = stage.other();
        other.run_until_parked();
        let button = other.debug_bounds(name).unwrap();
        other.simulate_click(button.center(), Modifiers::none());
        stage.settle();
    };
    press(&mut stage);
    assert_eq!(stage.milkdrops(), (true, false));
    // Closing it closes MilkDrop.
    stage.perform(Act::OwnWindow);
    stage.close_other();
    assert_eq!(stage.milkdrops(), (false, false));
    assert!(stage.read(|player| player.film.is_none()));
    // The keys of the player close it too.
    for has_panel in [false, true] {
        let act = if has_panel {
            Act::FillScreen
        } else {
            Act::OwnWindow
        };
        stage.update(|player, _, _| player.settings.has_milkdrop = has_panel);
        stage.perform(act);
        assert_eq!(stage.milkdrops(), (false, true));
        stage.keys("ctrl-shift-k");
        assert_eq!(stage.milkdrops(), (false, false));
    }
    // One that only fills the screen has no such button.
    stage.keys("ctrl-shift-k");
    stage.perform(Act::FillScreen);
    let other = stage.other();
    other.run_until_parked();
    assert!(other.debug_bounds(name).is_none());
    other.simulate_keystrokes("ctrl-shift-k");
    stage.settle();
    assert_eq!(stage.milkdrops(), (false, false));
}

/// The menu of the player and the menu bar of a Mac are still there.
#[gpui::test]
fn the_menu_reaches_the_window_of_milkdrop(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    let is_whole = |stage: &mut Stage| stage.other().update(|window, _| window.is_fullscreen());
    let names = |stage: &Stage| {
        let items = stage
            .cx
            .read(|cx| stage.player.read(cx).menu_items(Menu::Milkdrop, cx));
        let names = items.into_iter().map(|item| item.name);
        names.rev().take(3).collect::<Vec<_>>()
    };
    stage.perform(Act::OwnWindow);
    let there = ["Close MilkDrop", "Show in the player", "Full screen"];
    assert_eq!(names(&stage), there);
    for expected in [true, false] {
        stage.perform(Act::FillScreen);
        assert_eq!(stage.milkdrops(), (false, true));
        assert_eq!(is_whole(&mut stage), expected);
        let name = if expected {
            "Leave full screen"
        } else {
            "Full screen"
        };
        assert_eq!(names(&stage)[2], name);
    }
    stage.perform(Act::OwnWindow);
    assert_eq!(stage.milkdrops(), (true, false));
    assert!(stage.wishes().len() >= 2);
    let back = ["Close MilkDrop", "In its own window", "Full screen"];
    assert_eq!(names(&stage), back);
    // One that is only there to fill the screen goes back.
    stage.perform(Act::FillScreen);
    assert!(is_whole(&mut stage));
    // The desktop can make it smaller too, and then it fills the screen again.
    stage.other().update(|window, _| window.toggle_fullscreen());
    stage.settle();
    assert_eq!(names(&stage)[2], "Full screen");
    stage.perform(Act::FillScreen);
    assert!(is_whole(&mut stage));
    stage.perform(Act::FillScreen);
    assert_eq!(stage.milkdrops(), (true, false));
}

/// A wide playlist leaves less space than MilkDrop had before it left.
#[gpui::test]
fn milkdrop_comes_back_as_wide_as_the_screen_allows(cx: &TestAppContext) {
    let songs = Settings {
        size: Some(200),
        panel: Some((9, 5)),
        ..settings("a")
    };
    let mut stage = Stage::new(&songs, cx);
    stage.perform(Act::OwnWindow);
    stage.update(|player, window, cx| {
        player.settings.columns = 14;
        player.perform(Act::OwnWindow, window, cx);
    });
    // The playlist is 625 wide, and the screen 1920.
    let now = |stage: &Stage| {
        stage.read(|player| {
            (
                controls::steps(PANEL, &player.settings),
                player.settings.size(),
            )
        })
    };
    assert_eq!(now(&stage), ((2, 5), 200));
    stage.perform(Act::OwnWindow);
    stage.update(|player, _, _| player.settings.columns = 15);
    // The button in the window of MilkDrop does the same as the menu.
    stage.update(|player, _, _| player.settings.has_milkdrop = true);
    stage.close_other();
    assert_eq!(now(&stage), ((1, 5), 200));
    // It gets its place back from a playlist that is as wide as before.
    stage.update(|player, _, _| player.settings.columns = 0);
    assert_eq!(now(&stage), ((9, 5), 200));
}

#[gpui::test]
fn milkdrop_can_be_closed_before_its_window_is_there(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    stage.update(|player, window, cx| {
        player.perform(Act::OwnWindow, window, cx);
        player.perform(Act::Show(PANEL), window, cx);
    });
    assert_eq!(stage.milkdrops(), (false, false));
    assert!(stage.read(|player| player.film.is_none()));
    // Nobody hears that a window did not open that is not wanted anymore.
    stage.update(|player, window, cx| {
        player.visual_opened(0, Err(anyhow::anyhow!("no")), window, cx);
    });
    assert_eq!(stage.milkdrops(), (false, false));
    // Closing it twice does not open it.
    stage.perform(Act::CloseMilkdrop);
    assert_eq!(stage.milkdrops(), (false, false));
}

/// The first window can take longer than someone needs to change their mind twice.
#[gpui::test]
fn milkdrop_has_one_window(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    stage.update(|player, window, cx| {
        for act in [
            Act::FillScreen,
            Act::CloseMilkdrop,
            Act::Show(PANEL),
            Act::OwnWindow,
        ] {
            player.perform(act, window, cx);
        }
    });
    stage.settle();
    assert_eq!(stage.others().len(), 1);
    assert_eq!(stage.milkdrops(), (false, true));
    // It is the last one, which does not fill the screen.
    assert!(!stage.other().update(|window, _| window.is_fullscreen()));
    stage.perform(Act::OwnWindow);
    assert_eq!(stage.others().len(), 0);
    assert_eq!(stage.milkdrops(), (true, false));
}

/// Above the end of a wide playlist is place for a panel, but not for a high one. That goes to its
/// right side, away from the pointer.
#[gpui::test]
fn a_corner_that_goes_away_keeps_the_other_direction(cx: &TestAppContext) {
    let songs = Settings {
        columns: 10,
        panel: Some((2, 3)),
        ..with_panel("a")
    };
    let mut stage = Stage::new(&songs, cx);
    let left = |stage: &Stage| stage.at(PANEL, (0, 0)).x;
    let steps = |stage: &Stage| stage.read(|player| controls::steps(PANEL, &player.settings));
    let (before, start) = (steps(&stage), left(&stage));
    let (x, y) = stage.place(PANEL, &Control::Resize);
    let from = stage.at(PANEL, (x, y));
    stage.down(PANEL, (x, y), |_| {});
    let none = Modifiers::none();
    for more in 1..=3 {
        let step = px((more * controls::STEP.1) as f32);
        let to = from + point(px(0.), step);
        stage.cx.simulate_mouse_move(to, MouseButton::Left, none);
        assert_eq!(steps(&stage), (before.0, before.1 + more));
    }
    assert!(left(&stage) > start);
    stage.cx.simulate_mouse_move(from, MouseButton::Left, none);
    assert_eq!((steps(&stage), left(&stage)), (before, start));
}

#[gpui::test]
fn the_keys_go_where_milkdrop_goes(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    let active = |stage: &Stage| stage.read(|player| player.active);
    stage.click(PANEL, (100, 100));
    assert_eq!(active(&stage), PANEL);
    stage.keys("f11");
    assert_eq!(active(&stage), Pane::Main);
    stage.other().simulate_keystrokes("escape");
    stage.settle();
    assert_eq!(active(&stage), PANEL);
    stage.press(PANEL, Act::Show(PANEL));
    assert_eq!(active(&stage), Pane::Main);
    // It is the title of the player that gets shorter now.
    stage.keys("ctrl-w");
    assert!(stage.read(|player| player.settings.shades[0]));
}

#[gpui::test]
fn closing_the_panel_does_not_change_its_size(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    let now = |stage: &Stage| {
        stage.read(|player| {
            (
                controls::steps(PANEL, &player.settings),
                player.settings.size(),
            )
        })
    };
    // It is higher than the screen, but not wider.
    stage.update(|player, _, _| {
        player.settings.set_size(200);
        player.settings.panel = Some((20, 20));
    });
    stage.keys("ctrl-shift-k");
    assert_eq!(now(&stage), ((20, 20), 200));
    // Everything is smaller, and then it does not have to be narrower too.
    stage.keys("ctrl-shift-k");
    assert_eq!(now(&stage), ((20, 20), 150));
}

#[gpui::test]
fn the_player_shows_milkdrop_when_its_window_does_not_open(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.update(|player, window, cx| {
        player.settings.is_out = true;
        player.visual_opened(0, Err(anyhow::anyhow!("no")), window, cx);
    });
    stage.settle();
    assert_eq!(stage.words(), "Cannot open the window: no");
    assert_eq!(stage.milkdrops(), (true, false));
    assert!(stage.wishes().len() >= 2);
}

#[gpui::test]
fn milkdrop_has_no_small_form(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    let shades = |stage: &Stage| stage.read(|player| player.settings.shades);
    let before = shades(&stage);
    stage.perform(Act::Shade(PANEL));
    assert_eq!(shades(&stage), before);
}

#[gpui::test]
fn the_panel_has_a_menu(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    stage.pictures(2);
    let open = |stage: &mut Stage| {
        stage.down(PANEL, (100, 100), |event| event.button = MouseButton::Right);
        assert_eq!(
            stage.read(|player| player.menu.as_ref().map(|menu| menu.kind)),
            Some(Menu::Milkdrop)
        );
    };
    open(&mut stage);
    // The first group has a name, and nothing above it.
    assert_eq!(super::lines(&stage), [3, 8]);
    stage.keys("escape");
    let pick = |stage: &mut Stage, name| {
        open(stage);
        stage.pick(name);
    };
    pick(&mut stage, "Next preset");
    assert_eq!(stage.steps(), [Step::Next]);
    pick(&mut stage, "Previous preset");
    assert_eq!(stage.steps(), [Step::Previous]);
    pick(&mut stage, "Do not show again");
    assert_eq!(stage.steps(), [Step::Next]);
    let hidden = |stage: &Stage| {
        let hidden = stage.read(|player| player.settings.hidden_presets.clone());
        hidden.into_iter().collect::<Vec<_>>()
    };
    assert_eq!(hidden(&stage), ["Ana - Blue"]);
    assert_eq!(stage.wishes()[1].hidden.len(), 1);
    pick(&mut stage, "Show all again");
    assert_eq!(hidden(&stage), Vec::<String>::new());
    pick(&mut stage, "Each until I change it");
    assert_eq!(stage.wishes()[1].stay, None);
    pick(&mut stage, "Each for 1 minute");
    assert_eq!(stage.wishes()[1].stay, Some(Duration::from_secs(60)));
    pick(&mut stage, "Full screen");
    assert_eq!(stage.milkdrops(), (false, true));
    stage.other().simulate_keystrokes("escape");
    stage.settle();
    pick(&mut stage, "In its own window");
    assert_eq!(stage.milkdrops(), (false, true));
    stage.close_other();
    assert_eq!(stage.milkdrops(), (false, false));
    stage.keys("ctrl-shift-k");
    pick(&mut stage, "Close MilkDrop");
    assert_eq!(stage.milkdrops(), (false, false));
    // These do nothing without it.
    for act in [Act::Step(Step::Next), Act::HidePreset] {
        stage.perform(act);
    }
    assert_eq!(hidden(&stage), Vec::<String>::new());
}

#[gpui::test]
fn the_last_preset_of_the_panel_stays(cx: &TestAppContext) {
    let hidden: BTreeSet<_> = show::names().skip(1).map(String::from).collect();
    let before = Settings {
        hidden_presets: hidden.clone(),
        ..with_panel("a")
    };
    let mut stage = Stage::new(&before, cx);
    stage.pictures(2);
    stage.perform(Act::HidePreset);
    assert_eq!(
        stage.read(|player| player.settings.hidden_presets.clone()),
        hidden
    );
}

#[gpui::test]
fn screen_readers_find_the_panel(cx: &TestAppContext) {
    let mut stage = Stage::new(&with_panel("a"), cx);
    stage.cx.simulate_accessibility_activation();
    stage.pictures(2);
    let nodes = stage.nodes("MilkDrop");
    let image = nodes.iter().find(|node| node["role"] == "Image").unwrap();
    assert_eq!(image["description"], "Ana - Blue");
    assert_eq!(stage.nodes("Close MilkDrop").len(), 1);
    // The keyboard can fill the screen from there.
    let is_picture = |player: &Player, window: &Window| {
        let key = player.focused(window);
        key.is_some_and(|key| key.control == Control::Picture)
    };
    for _ in 0..80 {
        if stage.update(|player, window, _| is_picture(player, window)) {
            break;
        }
        stage.keys("tab");
    }
    for key in ["enter", "space"] {
        stage.keys(key);
        assert_eq!(stage.milkdrops(), (false, true), "{key}");
        stage.other().simulate_keystrokes("escape");
        stage.settle();
        stage.focus_on(PANEL, &Control::Picture);
        assert_eq!(stage.steps(), [], "{key}");
    }
}
